"""The engine: a :class:`Client` that listens for peers and keeps many :class:`Session` objects, one per torrent.

A session is where the decisions are made.  It holds the torrent's storage and piece picker and the list of its peers, and it runs these
jobs side by side:

* **trackers**: announce, get peers, announce again when told to (BEP 3, 12, 15);
* **connecting**: keep up to ``max_peers`` connections to the candidates it knows (from trackers, PEX, magnet links, the command line);
* **requesting**: each unchoked peer gets a pipeline of block requests from the picker; a finished piece is verified against its SHA-1,
  written to disk and announced to everyone with ``have``; a piece that fails is thrown away and its senders are blamed;
* **uploading**: every ten seconds the choking algorithm picks who may download from us;
* **housekeeping**: keep-alives, timeouts, peer exchange (BEP 11), saving the resume data;
* **metadata** (magnet links): fetch the ``info`` dictionary from the peers in 16 KiB pieces (BEP 9) and check it against the info-hash.
"""
from __future__ import annotations

import asyncio
import hashlib
import logging
import os
import random
import ssl
import string
import time
from collections import OrderedDict
from dataclasses import dataclass
from typing import Dict, Iterable, List, Optional, Set, Tuple

from . import extensions as ext
from . import tracker as trk
from . import wire
from .bitfield import Bitfield
from .dht import Dht
from .choker import ChokeCandidate, RateMeter, TokenBucket, pick_optimistic, select_unchoked
from .metainfo import Torrent, TorrentError, parse_magnet
from .peer import Peer
from .picker import Picker
from .storage import Storage, StorageError, wanted_pieces
from .wire import BLOCK_SIZE

log = logging.getLogger("kendi_bittorrent")


@dataclass
class Settings:
    peer_id: Optional[bytes] = None
    listen_host: str = "0.0.0.0"
    listen_port: int = 0                 # 0: let the system choose
    max_peers: int = 50                  # connections per torrent
    max_connections: int = 200           # in all
    upload_slots: int = 4
    max_pending_connects: int = 12
    download_limit: Optional[float] = None    # bytes per second, all torrents together
    upload_limit: Optional[float] = None
    enable_fast: bool = True             # BEP 6
    enable_extensions: bool = True       # BEP 10 (the base of magnet links and PEX)
    enable_pex: bool = True              # BEP 11
    enable_upload: bool = True           # False: never unchoke anybody (a leech-only client)
    allowed_fast: int = 4                # size of the allowed-fast set offered to each peer (0: none)
    connect_timeout: float = 10.0
    handshake_timeout: float = 10.0
    keepalive_interval: float = 90.0
    peer_timeout: float = 180.0
    request_timeout: float = 30.0
    snub_timeout: float = 60.0
    rechoke_interval: float = 10.0
    optimistic_rounds: int = 3           # the optimistic peer changes every this many rechokes
    min_pipeline: int = 8
    queue_seconds: float = 3.0           # aim to have this many seconds of data requested from a peer
    pex_interval: float = 60.0
    tick: float = 1.0                    # housekeeping granularity
    connect_interval: float = 0.5
    resume_interval: float = 30.0
    tracker_timeout: float = 15.0
    udp_base_timeout: float = 15.0
    udp_retries: int = 3
    announce_numwant: int = 50
    cache_bytes: int = 32 * 1024 * 1024  # pieces kept in memory for uploading
    user_agent: str = "kendi-bittorrent 0.1"
    ssl_context: Optional[ssl.SSLContext] = None
    use_trackers: bool = True
    enable_dht: bool = True              # look for peers in the mainline DHT (BEP 5), read-only
    dht_bootstrap: Optional[List[Tuple[str, int]]] = None   # None: the usual public routers
    dht_allow_local: bool = False        # accept private and loopback addresses from the DHT (a test network)
    dht_interval: float = 300.0          # seconds between lookups (a minute while there are no peers)
    dht_deadline: float = 30.0
    ban_after_strikes: int = 3


def make_peer_id() -> bytes:
    return b"-KB0100-" + "".join(random.choice(string.ascii_letters + string.digits) for _ in range(12)).encode()


@dataclass
class _Candidate:
    failures: int = 0
    next_try: float = 0.0
    connected: bool = False


STATES = ("starting", "metadata", "checking", "downloading", "finished", "seeding", "stopped", "error")


class Session:
    def __init__(self, client: "Client", info_hash: bytes, save_path: str, *, torrent: Optional[Torrent] = None, trackers: Iterable[Iterable[str]] = (),
                 peers: Iterable[Tuple[str, int]] = (), wanted_files: Optional[List[int]] = None, piece_range: Optional[Tuple[int, int]] = None,
                 sequential: bool = False, recheck: bool = False, name: Optional[str] = None) -> None:
        self.client = client
        self.settings = client.settings
        self.info_hash = info_hash
        self.save_path = os.path.abspath(save_path)
        self.torrent: Optional[Torrent] = None
        self.name = name or info_hash.hex()
        self.trackers: List[List[str]] = [list(t) for t in trackers if t]
        self.wanted_files = wanted_files
        self.piece_range = piece_range
        self.sequential = sequential
        self.recheck = recheck

        self.storage: Optional[Storage] = None
        self.picker: Optional[Picker] = None
        self.have: Optional[Bitfield] = None
        self.state = "starting"
        self.error: Optional[str] = None
        self.check_progress = (0, 0)

        self.peers: List[Peer] = []
        self.peer_ids: Set[bytes] = set()
        self.candidates: Dict[Tuple[str, int], _Candidate] = {}
        self._pending: Set[Tuple[str, int]] = set()
        self.banned: Set[str] = set()
        self.strikes: Dict[str, int] = {}
        for addr in peers:
            self.add_candidate(addr)

        self.down = RateMeter()
        self.up = RateMeter()
        self.downloaded = 0              # payload bytes received (counting what turned out to be wasted)
        self.uploaded = 0
        self.wasted = 0
        self.hash_failures = 0
        self.resumed_uploaded = 0
        self.resumed_downloaded = 0

        self._cache: "OrderedDict[int, bytes]" = OrderedDict()
        self._cache_bytes = 0
        self._tasks: List["asyncio.Task[None]"] = []
        self._peer_tasks: Set["asyncio.Task[None]"] = set()
        self._stopping = False
        self._complete = asyncio.Event()
        self._metadata_ready = asyncio.Event()
        self._checked = asyncio.Event()
        self._announce_waiters: List["asyncio.Future[None]"] = []
        self._completed_seq = 0
        self._connector_started = False
        self._was_downloading = False
        self._resume_dirty = False
        self._optimistic: Optional[Peer] = None
        self._rechoke_count = 0
        self._tracker_state: Dict[str, dict] = {}
        self._tracker_ids: Dict[str, bytes] = {}
        self.tracker_status: Dict[str, str] = {}

        # magnet link: the metadata comes from the peers
        self.md_size: Optional[int] = None
        self._md_pieces: Dict[int, bytes] = {}
        self._md_requested: Dict[int, Tuple[Peer, float]] = {}
        self._md_senders: Set[Peer] = set()
        self._md_failed = 0

        if torrent is not None:
            self._install_torrent(torrent)

    # -------------------------------------------------------------------------------------------------- public state
    @property
    def private(self) -> bool:
        return bool(self.torrent and self.torrent.private)

    @property
    def progress(self) -> float:
        """The fraction of the wanted pieces that are verified (0..1)."""
        if self.picker is None:
            return 0.0
        wanted = bin(self.picker._wanted_int).count("1")
        if wanted == 0:
            return 1.0
        return 1.0 - self.picker.missing() / wanted

    @property
    def is_complete(self) -> bool:
        return self.picker is not None and self.picker.is_complete()

    def status(self) -> Dict[str, object]:
        return {
            "name": self.torrent.name if self.torrent else self.name, "state": self.state, "progress": self.progress, "peers": len(self.peers),
            "seeds": sum(1 for p in self.peers if p.is_seed), "down_rate": self.down.rate(), "up_rate": self.up.rate(),
            "downloaded": self.downloaded, "uploaded": self.uploaded, "pieces": self.have.count() if self.have else 0,
            "total_pieces": self.torrent.num_pieces if self.torrent else 0, "error": self.error,
        }

    async def wait_complete(self, timeout: Optional[float] = None) -> None:
        """Return when every wanted piece is verified; raise if the session fails first."""
        waiter = asyncio.ensure_future(self._complete.wait())
        try:
            done, _ = await asyncio.wait({waiter}, timeout=timeout)
        finally:
            waiter.cancel()
        if self.state == "error":
            raise RuntimeError(self.error)
        if not done:
            raise asyncio.TimeoutError("not complete after %s s (state %s, %d%%)" % (timeout, self.state, int(self.progress * 100)))

    async def wait_metadata(self, timeout: Optional[float] = None) -> Torrent:
        await asyncio.wait_for(self._metadata_ready.wait(), timeout)
        assert self.torrent is not None
        return self.torrent

    async def wait_checked(self, timeout: Optional[float] = None) -> None:
        await asyncio.wait_for(self._checked.wait(), timeout)

    # -------------------------------------------------------------------------------------------------- lifecycle
    async def start(self) -> None:
        if self.torrent is None:
            self.state = "metadata"
            self._connector_started = True
            self._spawn(self._connector())
        else:
            self._spawn(self._prepare())
        self._spawn(self._maintenance())
        if self.settings.use_trackers:
            self._start_trackers()
        if self.settings.enable_dht and self.client.dht is not None:
            self._spawn(self._dht_loop())

    def _spawn(self, coro) -> None:
        task = asyncio.ensure_future(coro)
        self._tasks.append(task)

        def done(t: "asyncio.Task[None]") -> None:
            if not t.cancelled() and t.exception() is not None:
                log.error("task failed: %r", t.exception())
                self._fail("internal error: %r" % (t.exception(),))

        task.add_done_callback(done)

    def _fail(self, message: str) -> None:
        if self.state != "error":
            self.error = message
            self.state = "error"
            self._complete.set()
            self._metadata_ready.set()
            self._checked.set()

    async def stop(self, announce_stopped: bool = True) -> None:
        if self._stopping:
            return
        self._stopping = True
        for t in self._tasks:
            t.cancel()
        if announce_stopped and self.settings.use_trackers and self.trackers:
            await self._announce_stopped()
        for p in list(self.peers):
            await p.close("stopping")
        for t in list(self._peer_tasks):
            t.cancel()
        await asyncio.gather(*self._tasks, *self._peer_tasks, return_exceptions=True)
        if self.storage is not None:
            try:
                if self.have is not None and self.state not in ("error",):
                    self.storage.save_resume(self.have, self.uploaded, self.downloaded)
            except OSError:
                pass
            self.storage.close()
        if self.state != "error":
            self.state = "stopped"
        self.client.sessions.pop(self.info_hash, None)

    # -------------------------------------------------------------------------------------------------- the torrent becomes known
    def _install_torrent(self, torrent: Torrent) -> None:
        self.torrent = torrent
        self.name = torrent.name
        if not self.trackers:
            self.trackers = [list(t) for t in torrent.trackers]
        else:                                                # trackers of the magnet link first, then those of the torrent
            have = {u for tier in self.trackers for u in tier}
            self.trackers += [list(t) for t in torrent.trackers if not set(t) <= have]
        self.storage = Storage(torrent, self.save_path)

    async def _prepare(self) -> None:
        """Open the files, learn what is already there (resume file or a full check), create the picker."""
        assert self.torrent is not None and self.storage is not None
        t = self.torrent
        self.state = "checking"
        loop = asyncio.get_running_loop()
        try:
            await loop.run_in_executor(None, self.storage.create_empty_files)
            have: Optional[Bitfield] = None
            if not self.recheck:
                resumed = self.storage.load_resume()
                if resumed is not None:
                    have, self.resumed_uploaded, self.resumed_downloaded = resumed
            if have is None:
                def progress(done: int, total: int) -> None:
                    self.check_progress = (done, total)
                have = await loop.run_in_executor(None, self.storage.check, progress)
        except (OSError, StorageError) as e:
            self._fail("cannot read the files: %s" % e)
            return
        self.have = have
        wanted = wanted_pieces(t, self.wanted_files, self.piece_range)
        self.picker = Picker(t.num_pieces, t.piece_size, have, wanted, sequential=self.sequential)
        self.uploaded = self.resumed_uploaded
        self._metadata_ready.set()
        self._checked.set()
        for peer in list(self.peers):
            self._attach_peer_to_torrent(peer)
        if self.picker.is_complete():
            self._after_complete(first_time=False)
        else:
            self.state = "downloading"
            self._was_downloading = True
        if not self._connector_started:
            self._connector_started = True
            self._spawn(self._connector())
        self._wake_trackers()
        self._resume_dirty = True

    def _attach_peer_to_torrent(self, peer: Peer) -> None:
        """A peer that connected before the metadata was known: now that the piece count is known, make sense of what it sent."""
        assert self.torrent is not None and self.picker is not None
        n = self.torrent.num_pieces
        peer.has = Bitfield(n)
        if peer.raw_have_all or peer.raw_bitfield is not None:
            self._apply_raw(peer)
        for index in peer.pending_haves:
            if index < n and not peer.has.has(index):
                peer.has.set(index)
        peer.pending_haves.clear()
        self.picker.peer_bitfield(peer.has)
        if self.have is not None and not self.have.none():       # it was told nothing yet: say what we have, piece by piece
            for index in self.have:
                peer.send(wire.have(index))
        self._update_interest(peer)
        if peer.am_interested and not peer.peer_choking:
            self.fill_requests(peer)

    def _apply_raw(self, peer: Peer) -> None:
        assert self.torrent is not None
        n = self.torrent.num_pieces
        try:
            if peer.raw_have_all:
                new = Bitfield.full(n)
            elif peer.raw_bitfield is not None:
                new = Bitfield.from_wire(n, peer.raw_bitfield)
            else:
                new = Bitfield(n)
        except ValueError as e:
            raise wire.ProtocolError("bad bitfield: %s" % e) from None
        peer.raw_bitfield, peer.raw_have_all = None, False
        if peer.has is not None:
            for i in peer.has:
                new.set(i)
        peer.has = new

    # -------------------------------------------------------------------------------------------------- peers: arriving and leaving
    def add_candidate(self, addr: Tuple[str, int]) -> None:
        if addr not in self.candidates and not self.is_banned(addr):
            self.candidates[addr] = _Candidate()

    def is_banned(self, addr: Tuple[str, int]) -> bool:
        return addr[0] in self.banned or "%s:%d" % addr in self.banned

    @staticmethod
    def _ban_key(peer: Peer) -> str:
        """Peers are banned by IP address; on the loopback address (a test, a private swarm on one machine) by address and port, so that one
        bad peer does not take every peer of the machine with it."""
        ip, port = peer.address
        return "%s:%d" % (ip, port) if ip.startswith("127.") or ip == "::1" else ip

    def _known_addresses(self) -> Set[Tuple[str, int]]:
        out = set(self._pending)
        for p in self.peers:
            out.add(p.address)
            la = p.listen_address
            if la:
                out.add(la)
        return out

    async def accept(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter, reserved: bytes, peer_id: bytes, address: Tuple[str, int]) -> None:
        """An incoming connection whose handshake we have read and that is for this torrent."""
        if self._stopping or self.state == "error" or self.is_banned(address) or len(self.peers) >= self.settings.max_peers + 10 \
                or peer_id == self.client.peer_id or (self.torrent is not None and self.picker is None):
            writer.close()
            return
        if not await self._claim(peer_id, incoming=True):
            writer.close()
            return
        writer.write(wire.make_handshake(self.info_hash, self.client.peer_id, self.client.reserved))
        await self._run_peer(Peer(self, reader, writer, address, True, reserved, peer_id))

    async def _claim(self, peer_id: bytes, incoming: bool) -> bool:
        """May a new connection to ``peer_id`` go ahead?  If we have no connection to it, yes.  If we have one already, the two must not both
        live, and when two clients connect to each other at the same moment each sees one of each kind and must pick the same one: the
        connection started by the client with the smaller peer id wins, on both ends.  Returns True if the new one wins (the old one is
        closed here)."""
        old = next((p for p in self.peers if p.peer_id == peer_id), None)
        if old is None:
            log.debug("%s: claim %s %s: free", self.client.port, "in" if incoming else "out", peer_id[8:12])
            return True
        mine = self.client.peer_id
        started_by_new = peer_id if incoming else mine
        started_by_old = peer_id if old.incoming else mine
        keep_new = started_by_new < started_by_old
        log.debug("%s: claim %s %s: duplicate of %r, keep new: %s", self.client.port, "in" if incoming else "out", peer_id[8:12], old, keep_new)
        if keep_new:
            await old.close("duplicate connection")
            return True
        return False

    async def _run_peer(self, peer: Peer) -> None:
        if self.torrent is not None and self.picker is not None:
            peer.has = Bitfield(self.torrent.num_pieces)
        self.peers.append(peer)
        self.peer_ids.add(peer.peer_id)
        task = asyncio.ensure_future(peer.run())
        self._peer_tasks.add(task)
        task.add_done_callback(self._peer_tasks.discard)
        try:
            await asyncio.shield(task)
        except asyncio.CancelledError:
            raise
        except Exception as e:  # pragma: no cover  (a bug: log it, drop the peer)
            log.error("peer %r failed: %r", peer, e)

    def peer_closed(self, peer: Peer) -> None:
        if peer in self.peers:
            self.peers.remove(peer)
        self.peer_ids.discard(peer.peer_id)
        if self.picker is not None:
            self.picker.peer_disconnected(peer)
            if peer.has is not None:
                self.picker.peer_gone(peer.has)
        cand = self.candidates.get(peer.address)
        if cand is not None:
            cand.connected = False
            cand.next_try = time.monotonic() + 30
        if self._optimistic is peer:
            self._optimistic = None
        for index, (who, _) in list(self._md_requested.items()):
            if who is peer:
                del self._md_requested[index]
        if not self._stopping:
            self.fill_all()

    async def _connect(self, addr: Tuple[str, int]) -> None:
        cand = self.candidates.setdefault(addr, _Candidate())
        self._pending.add(addr)
        peer: Optional[Peer] = None
        try:
            reader, writer = await asyncio.wait_for(asyncio.open_connection(addr[0], addr[1]), self.settings.connect_timeout)
            try:
                writer.write(wire.make_handshake(self.info_hash, self.client.peer_id, self.client.reserved))
                data = await asyncio.wait_for(reader.readexactly(wire.HANDSHAKE_LEN), self.settings.handshake_timeout)
                reserved, ih, pid = wire.parse_handshake(data)
                if ih != self.info_hash:
                    raise wire.ProtocolError("the peer answered for another torrent")
                if pid == self.client.peer_id:
                    raise wire.ProtocolError("connected to ourselves")
                if self._stopping or not await self._claim(pid, incoming=False):
                    raise wire.ProtocolError("already connected to this peer")
            except BaseException:
                writer.close()
                raise
            cand.failures = 0
            cand.connected = True
            peer = Peer(self, reader, writer, addr, False, reserved, pid)
        except (OSError, asyncio.TimeoutError, asyncio.IncompleteReadError, wire.ProtocolError) as e:
            cand.failures += 1
            cand.next_try = time.monotonic() + min(30.0 * 2 ** cand.failures, 1800.0)
            log.debug("connect to %s:%d failed: %r", addr[0], addr[1], e)
        finally:
            self._pending.discard(addr)
        if peer is not None:
            await self._run_peer(peer)

    async def _connector(self) -> None:
        s = self.settings
        while not self._stopping:
            await asyncio.sleep(s.connect_interval)
            if self.state in ("error", "stopped") or (self.picker is not None and self.is_complete and not self.settings.enable_upload):
                continue
            room = min(s.max_peers - len(self.peers) - len(self._pending), s.max_pending_connects - len(self._pending))
            if room <= 0 or len(self.client.all_peers()) >= s.max_connections:
                continue
            now = time.monotonic()
            known = self._known_addresses()
            eligible = [a for a, c in self.candidates.items()
                        if a not in known and not c.connected and c.next_try <= now and c.failures < 6 and not self.is_banned(a)]
            random.shuffle(eligible)
            for addr in eligible[:room]:
                self._peer_tasks_add(self._connect(addr))

    def _peer_tasks_add(self, coro) -> None:
        task = asyncio.ensure_future(coro)
        self._peer_tasks.add(task)
        task.add_done_callback(self._peer_tasks.discard)

    # -------------------------------------------------------------------------------------------------- what the peers tell us
    def peer_bitfield_ready(self, peer: Peer) -> None:
        if self.torrent is None or self.picker is None:
            return                                      # kept raw on the peer until the metadata is there
        old = peer.has
        self._apply_raw(peer)
        assert peer.has is not None
        if old is not None:
            self.picker.peer_gone(old)
        self.picker.peer_bitfield(peer.has)
        self._update_interest(peer)
        if peer.am_interested and not peer.peer_choking:
            self.fill_requests(peer)
        self._maybe_drop_seed(peer)

    def peer_has_piece(self, peer: Peer, index: int) -> None:
        assert self.picker is not None
        if not peer.am_interested and self.picker.wanted.has(index) and not self.picker.have.has(index):
            peer.set_interested(True)
        if peer.am_interested and not peer.peer_choking:
            self.fill_requests(peer)
        self._maybe_drop_seed(peer)

    def _maybe_drop_seed(self, peer: Peer) -> None:
        """Two seeds have nothing to trade: when we are complete, a peer that has everything is let go to make room."""
        if self.picker is not None and self.is_complete and self.have is not None and self.have.all() and peer.is_seed:
            asyncio.ensure_future(peer.close("both seeds"))

    def _update_interest(self, peer: Peer) -> None:
        if self.picker is None or peer.has is None:
            return
        peer.set_interested(self.picker.interesting(peer.has.as_int()))

    def on_peer_interested(self, peer: Peer) -> None:
        if self.settings.enable_upload and peer.am_choking and sum(1 for p in self.peers if not p.am_choking) < self.settings.upload_slots:
            peer.send_unchoke()

    def on_dht_port(self, peer: Peer) -> None:
        self.client.on_dht_node(peer.address[0], peer.dht_port)

    # -------------------------------------------------------------------------------------------------- requesting and receiving blocks
    def _pipeline(self, peer: Peer) -> int:
        if peer.snubbed:
            return 1
        n = int(peer.down.rate() * self.settings.queue_seconds / BLOCK_SIZE) + self.settings.min_pipeline
        return max(1, min(n, peer.reqq, 250))

    def fill_requests(self, peer: Peer) -> None:
        if peer.closed or self.picker is None or peer.has is None or self.is_complete or not peer.am_interested:
            return
        want = self._pipeline(peer) - len(peer.inflight)
        if want <= 0:
            return
        allowed = None
        if peer.peer_choking:
            allowed = peer.allowed_fast_in
            if not allowed:
                return
        for block in self.picker.pick(peer, peer.has, want, allowed=allowed):
            peer.send(wire.request(*block))
            peer.inflight[block] = time.monotonic()

    def fill_all(self) -> None:
        for p in list(self.peers):
            self.fill_requests(p)

    def release_requests(self, peer: Peer) -> None:
        """The peer choked us and will ignore what we asked: give the blocks back so that others can be asked."""
        if self.picker is not None:
            for block in list(peer.inflight):
                self.picker.request_failed(peer, block)
        peer.inflight.clear()
        self.fill_all()

    def request_rejected(self, peer: Peer, block: Tuple[int, int, int]) -> None:
        if self.picker is not None:
            self.picker.request_failed(peer, block)
        self.fill_all()

    async def on_block(self, peer: Peer, index: int, begin: int, data: bytes) -> None:
        picker = self.picker
        length = len(data)
        if picker is None or peer.inflight.pop((index, begin, length), None) is None:
            self.wasted += length                       # nobody asked for it (it crossed our cancel, or the peer is confused)
            return
        now = time.monotonic()
        peer.down.add(length)
        self.down.add(length)
        self.downloaded += length
        peer.last_block = now
        peer.snubbed = False
        accepted, piece, cancel = picker.block_received(peer, index, begin, data)
        if not accepted:
            self.wasted += length
        for other in cancel:
            blk = (index, begin, length)
            if other.inflight.pop(blk, None) is not None:
                other.send(wire.cancel(*blk))
        if piece is not None:
            await self._piece_complete(index, piece)
        self.fill_requests(peer)

    async def _piece_complete(self, index: int, piece: bytes) -> None:
        assert self.torrent is not None and self.storage is not None and self.picker is not None and self.have is not None
        expected = self.torrent.piece_hash(index)
        storage = self.storage

        def verify_and_write() -> bool:
            if hashlib.sha1(piece).digest() != expected:
                return False
            storage.write_piece(index, piece)
            return True

        try:
            ok = await asyncio.get_running_loop().run_in_executor(None, verify_and_write)
        except (OSError, StorageError) as e:
            self._fail("cannot write to the disk: %s" % e)
            return
        if self.picker.have.has(index):
            return
        if not ok:
            self.hash_failures += 1
            self.wasted += len(piece)
            blamed = self.picker.piece_failed(index)
            self._blame(blamed)
            self.fill_all()
            return
        self.picker.mark_have(index)
        self.have.set(index)
        self._resume_dirty = True
        for p in list(self.peers):
            if p.has is None or not p.has.has(index):
                p.send(wire.have(index))
        for p in list(self.peers):
            if p.am_interested:
                self._update_interest(p)
        if self.picker.is_complete():
            self._after_complete(first_time=True)

    def _blame(self, peers: List[Peer]) -> None:
        """A piece failed its hash.  If one peer sent every block of it, that peer is the culprit; otherwise everybody gets a strike."""
        distinct = set(peers)
        for p in distinct:
            key = self._ban_key(p)
            self.strikes[key] = self.strikes.get(key, 0) + 1
            if len(distinct) == 1 or self.strikes[key] >= self.settings.ban_after_strikes:
                self.banned.add(key)
                asyncio.ensure_future(p.close("sent bad data"))

    def _after_complete(self, first_time: bool) -> None:
        assert self.picker is not None and self.have is not None and self.storage is not None
        self.state = "seeding" if self.have.all() else "finished"
        if self.have.all():
            try:
                self.storage.finalize()
            except OSError:
                pass
        try:
            self.storage.save_resume(self.have, self.uploaded, self.downloaded)
        except OSError:
            pass
        self._resume_dirty = False
        for p in list(self.peers):
            p.set_interested(False)
            p.inflight.clear()
        if first_time and self._was_downloading:
            self._completed_seq += 1
            self._wake_trackers()
        self._complete.set()
        for p in list(self.peers):
            self._maybe_drop_seed(p)

    # -------------------------------------------------------------------------------------------------- uploading
    async def read_block(self, index: int, begin: int, length: int) -> Optional[bytes]:
        if self.storage is None or self.have is None or not self.have.has(index):
            return None
        data = self._cache.get(index)
        if data is None:
            try:
                data = await asyncio.get_running_loop().run_in_executor(None, self.storage.read_piece, index)
            except OSError:
                return None
            self._cache[index] = data
            self._cache_bytes += len(data)
            while self._cache_bytes > self.settings.cache_bytes and len(self._cache) > 1:
                _, old = self._cache.popitem(last=False)
                self._cache_bytes -= len(old)
        else:
            self._cache.move_to_end(index)
        return data[begin : begin + length]

    def uploaded_bytes(self, n: int) -> None:
        self.uploaded += n
        self.up.add(n)

    async def down_limit(self, n: int) -> None:
        await self.client.down_bucket.consume(n)

    async def up_limit(self, n: int) -> None:
        await self.client.up_bucket.consume(n)

    def _rechoke(self) -> None:
        s = self.settings
        seeding = self.is_complete
        cands = []
        for p in self.peers:
            rate = p.up.rate() if seeding else p.down.rate()
            cands.append(ChokeCandidate(p, p.peer_interested or bool(p.upload_queue), rate, p.snubbed, time.monotonic() - p.connected_at < 60))
        chosen: Set[object] = set()
        if s.enable_upload and s.upload_slots > 0:
            self._rechoke_count += 1
            regular = select_unchoked(cands, s.upload_slots, None)
            if self._optimistic is None or self._rechoke_count % s.optimistic_rounds == 1 or not self._optimistic.peer_interested \
                    or self._optimistic.closed or self._optimistic in regular:
                self._optimistic = pick_optimistic(cands, regular, random)  # type: ignore[arg-type]
            chosen = set(regular)
            if self._optimistic is not None:
                chosen.add(self._optimistic)
            # A peer that is unchoked and has lost interest is left alone while there are free slots: choking it gains nothing, and some
            # clients (aria2) say "not interested" as soon as they have asked for everything and then wait a long while to start again.
            for p in sorted(self.peers, key=lambda q: q.up.rate() if seeding else q.down.rate(), reverse=True):
                if len(chosen) >= s.upload_slots:
                    break
                if p not in chosen and not p.am_choking and not p.peer_interested:
                    chosen.add(p)
        for p in list(self.peers):
            if p in chosen:
                p.send_unchoke()
            else:
                p.send_choke()

    # -------------------------------------------------------------------------------------------------- housekeeping
    async def _maintenance(self) -> None:
        s = self.settings
        last_rechoke = last_pex = last_resume = time.monotonic()
        while not self._stopping:
            await asyncio.sleep(s.tick)
            now = time.monotonic()
            for p in list(self.peers):
                if now - p.last_sent > s.keepalive_interval:
                    p.send(wire.KEEPALIVE_BYTES)
                if p.write_buffer_size() > 64 * 1024 * 1024:
                    asyncio.ensure_future(p.close("not reading what we send"))
                self._check_timeouts(p, now)
            if now - last_rechoke >= s.rechoke_interval:
                last_rechoke = now
                self._rechoke()
            if now - last_pex >= s.pex_interval:
                last_pex = now
                self._send_pex()
            if self._resume_dirty and self.storage is not None and self.have is not None and now - last_resume >= s.resume_interval:
                last_resume = now
                self._resume_dirty = False
                try:
                    await asyncio.get_running_loop().run_in_executor(None, self.storage.save_resume, self.have.copy(), self.uploaded, self.downloaded)
                except OSError:
                    pass

    def _check_timeouts(self, peer: Peer, now: float) -> None:
        s = self.settings
        if self.picker is None:
            return
        stale = [b for b, t in peer.inflight.items() if now - t > s.request_timeout]
        for block in stale:
            del peer.inflight[block]
            self.picker.request_failed(peer, block)
            peer.send(wire.cancel(*block))
        if stale:
            self.fill_all()
        if peer.inflight and not peer.peer_choking and now - max(peer.last_block, min(peer.inflight.values())) > s.snub_timeout:
            peer.snubbed = True

    # -------------------------------------------------------------------------------------------------- extensions: PEX and metadata
    def _send_pex(self) -> None:
        if not self.settings.enable_pex or self.private:
            return
        for target in self.peers:
            if ext.UT_PEX not in target.remote_ext:
                continue
            current: Dict[Tuple[str, int], int] = {}
            for p in self.peers:
                la = p.listen_address
                if p is not target and la:
                    current[la] = (ext.PEX_SEED if p.is_seed else 0) | (ext.PEX_OUTGOING if not p.incoming else 0)
            added = [a for a in current if a not in target.pex_sent][:50]
            dropped = [a for a in target.pex_sent if a not in current][:50]
            if not added and not dropped:
                continue
            target.send_extended(ext.UT_PEX, ext.encode_pex(added, [current[a] for a in added], dropped))
            target.pex_sent |= set(added)
            target.pex_sent -= set(dropped)

    def on_pex(self, peer: Peer, added: List[Tuple[Tuple[str, int], int]]) -> None:
        for addr, _flags in added[:200]:
            self.add_candidate(addr)

    def on_extension_handshake(self, peer: Peer, hs: dict) -> None:
        if self.torrent is None and hs["metadata_size"] and ext.UT_METADATA in hs["m"]:
            size = hs["metadata_size"]
            if 0 < size <= ext.MAX_METADATA_SIZE and (self.md_size is None or self.md_size == size):
                self.md_size = size
            self._request_metadata(peer)

    def _request_metadata(self, peer: Peer) -> None:
        if self.torrent is not None or self.md_size is None or ext.UT_METADATA not in peer.remote_ext or peer.metadata_size != self.md_size:
            return
        now = time.monotonic()
        if any(who is peer for who, _ in self._md_requested.values()):
            return                                       # one request at a time per peer
        for index in range(ext.metadata_piece_count(self.md_size)):
            if index in self._md_pieces:
                continue
            asked = self._md_requested.get(index)
            if asked is not None and now - asked[1] < 10 and not asked[0].closed:
                continue
            self._md_requested[index] = (peer, now)
            peer.send_extended(ext.UT_METADATA, ext.encode_metadata_message(ext.MD_REQUEST, index))
            return

    def on_metadata_message(self, peer: Peer, msg_type: int, index: int, total: Optional[int], data: bytes) -> None:
        if msg_type == ext.MD_REQUEST:
            t = self.torrent
            if t is None or t.private or index >= ext.metadata_piece_count(len(t.raw_info)):
                peer.send_extended(ext.UT_METADATA, ext.encode_metadata_message(ext.MD_REJECT, index))
                return
            chunk = t.raw_info[index * ext.METADATA_PIECE : (index + 1) * ext.METADATA_PIECE]
            peer.send_extended(ext.UT_METADATA, ext.encode_metadata_message(ext.MD_DATA, index, total_size=len(t.raw_info), data=chunk))
        elif msg_type == ext.MD_DATA:
            if self.torrent is not None or self.md_size is None or total != self.md_size or index >= ext.metadata_piece_count(self.md_size):
                return
            expected = min(ext.METADATA_PIECE, self.md_size - index * ext.METADATA_PIECE)
            if len(data) != expected:
                return
            self._md_requested.pop(index, None)
            self._md_pieces[index] = data
            self._md_senders.add(peer)
            if len(self._md_pieces) == ext.metadata_piece_count(self.md_size):
                self._metadata_complete()
            else:
                self._request_metadata(peer)
        elif msg_type == ext.MD_REJECT:
            self._md_requested.pop(index, None)

    def _metadata_complete(self) -> None:
        assert self.md_size is not None
        raw = b"".join(self._md_pieces[i] for i in range(ext.metadata_piece_count(self.md_size)))
        senders = list(self._md_senders)
        self._md_pieces.clear()
        self._md_requested.clear()
        self._md_senders.clear()
        torrent = None
        if hashlib.sha1(raw).digest() == self.info_hash:
            try:
                torrent = Torrent.from_info(raw, trackers=self.trackers)
            except TorrentError as e:
                log.warning("the metadata matches its hash but is not a usable torrent: %s", e)
        if torrent is None:
            self._md_failed += 1
            for p in senders:                            # somebody lied
                self.banned.add(self._ban_key(p))
                asyncio.ensure_future(p.close("bad metadata"))
            return
        self._install_torrent(torrent)
        self._spawn(self._prepare())

    # -------------------------------------------------------------------------------------------------- the DHT
    async def _dht_loop(self) -> None:
        """Ask the DHT for peers now and then (not for private torrents, BEP 27): often while we have none, rarely once we have plenty."""
        dht = self.client.dht
        assert dht is not None
        while not self._stopping:
            if not self.private and self.state not in ("error", "stopped") and not (self.is_complete and not self.settings.enable_upload):
                try:
                    await dht.get_peers(self.info_hash, deadline=self.settings.dht_deadline, on_peers=lambda peers: [self.add_candidate(p) for p in peers])
                except Exception as e:  # a lookup failing is not the session's failure
                    log.debug("dht lookup failed: %r", e)
            await asyncio.sleep(self.settings.dht_interval if len(self.peers) >= 5 else min(self.settings.dht_interval, 60.0))

    # -------------------------------------------------------------------------------------------------- trackers
    def _left(self) -> int:
        if self.torrent is None or self.picker is None:
            return 16384
        return sum(self.torrent.piece_size(i) for i in range(self.torrent.num_pieces) if self.picker.wanted.has(i) and not self.picker.have.has(i))

    def _start_trackers(self) -> None:
        for tier in self.trackers:
            self._spawn(self._tracker_loop(tier))

    def _wake_trackers(self) -> None:
        for fut in self._announce_waiters:
            if not fut.done():
                fut.set_result(None)

    async def _tracker_loop(self, tier: List[str]) -> None:
        """Announce to one working tracker of the tier, again and again.  A tier is a list of equivalent trackers (BEP 12): the first
        that answers is moved to the front and used until it fails.  ``started`` the first time, ``completed`` once the download is done."""
        s = self.settings
        urls = list(tier)
        random.shuffle(urls)
        failures = 0
        first = True
        seen_completed = self._completed_seq
        while not self._stopping:
            event = trk.EVENT_STARTED if first else (trk.EVENT_COMPLETED if self._completed_seq != seen_completed else trk.EVENT_NONE)
            result = None
            for url in list(urls):
                try:
                    result = await trk.announce(
                        url, info_hash=self.info_hash, peer_id=self.client.peer_id, port=self.client.port, uploaded=self.uploaded,
                        downloaded=self.downloaded, left=self._left(), event=event, numwant=s.announce_numwant, key=self.client.key,
                        tracker_id=self._tracker_ids.get(url), timeout=s.tracker_timeout, udp_base_timeout=s.udp_base_timeout, udp_retries=s.udp_retries,
                        ssl_context=s.ssl_context)
                except trk.TrackerError as e:
                    self.tracker_status[url] = "error: %s" % e
                    continue
                urls.remove(url)
                urls.insert(0, url)
                self.tracker_status[url] = "ok (%d peers)" % len(result.peers)
                if result.tracker_id:
                    self._tracker_ids[url] = result.tracker_id
                break
            if result is None:
                failures += 1
                wait = min(30.0 * 2 ** (failures - 1), 1800.0)
            else:
                failures = 0
                first = False
                if event == trk.EVENT_COMPLETED:
                    seen_completed = self._completed_seq
                for addr in result.peers:
                    self.add_candidate(addr)
                wait = max(result.min_interval or 0, min(result.interval, 1800))
            fut: "asyncio.Future[None]" = asyncio.get_running_loop().create_future()
            self._announce_waiters.append(fut)
            try:
                await asyncio.wait_for(fut, wait)
            except asyncio.TimeoutError:
                pass
            finally:
                self._announce_waiters.remove(fut)

    async def _announce_stopped(self) -> None:
        async def one(tier: List[str]) -> None:
            for url in tier:
                try:
                    await trk.announce(url, info_hash=self.info_hash, peer_id=self.client.peer_id, port=self.client.port, uploaded=self.uploaded,
                                       downloaded=self.downloaded, left=self._left(), event=trk.EVENT_STOPPED, numwant=0, key=self.client.key,
                                       tracker_id=self._tracker_ids.get(url), timeout=3.0, udp_base_timeout=1.0, udp_retries=1, ssl_context=self.settings.ssl_context)
                    return
                except trk.TrackerError:
                    continue

        try:
            await asyncio.wait_for(asyncio.gather(*(one(t) for t in self.trackers), return_exceptions=True), 4.0)
        except asyncio.TimeoutError:
            pass


class Client:
    """Listens for peers and owns the torrents."""

    def __init__(self, settings: Optional[Settings] = None) -> None:
        self.settings = settings or Settings()
        self.peer_id = self.settings.peer_id or make_peer_id()
        self.key = random.getrandbits(32)
        self.reserved = wire.make_reserved(extensions=self.settings.enable_extensions, fast=self.settings.enable_fast, dht=False)
        self.sessions: Dict[bytes, Session] = {}
        self.port = 0
        self.down_bucket = TokenBucket(self.settings.download_limit)
        self.up_bucket = TokenBucket(self.settings.upload_limit)
        self.dht: Optional[Dht] = None
        self._server: Optional[asyncio.AbstractServer] = None
        self._inbound: Set["asyncio.Task[None]"] = set()

    async def start(self) -> None:
        self._server = await asyncio.start_server(self._on_connect, self.settings.listen_host, self.settings.listen_port, reuse_address=True)
        self.port = self._server.sockets[0].getsockname()[1]
        if self.settings.enable_dht:
            self.dht = Dht(bootstrap=self.settings.dht_bootstrap, allow_local=self.settings.dht_allow_local)
            try:
                await self.dht.start()
            except OSError as e:
                log.warning("the DHT socket cannot be opened (%s): going on without the DHT", e)
                self.dht = None

    async def stop(self) -> None:
        for s in list(self.sessions.values()):
            await s.stop()
        if self.dht is not None:
            await self.dht.stop()
        if self._server is not None:
            self._server.close()
            await self._server.wait_closed()
        for t in list(self._inbound):
            t.cancel()
        await asyncio.gather(*self._inbound, return_exceptions=True)

    async def __aenter__(self) -> "Client":
        await self.start()
        return self

    async def __aexit__(self, *exc: object) -> None:
        await self.stop()

    def all_peers(self) -> List[Peer]:
        return [p for s in self.sessions.values() for p in s.peers]

    async def add_torrent(self, torrent: Torrent, save_path: str, **options) -> Session:
        if torrent.info_hash in self.sessions:
            raise ValueError("this torrent is already being handled")
        session = Session(self, torrent.info_hash, save_path, torrent=torrent, trackers=options.pop("trackers", None) or torrent.trackers, **options)
        self.sessions[torrent.info_hash] = session
        await session.start()
        return session

    async def add_magnet(self, uri: str, save_path: str, **options) -> Session:
        m = parse_magnet(uri)
        if m.info_hash in self.sessions:
            raise ValueError("this torrent is already being handled")
        peers = list(options.pop("peers", ())) + list(m.peers)
        session = Session(self, m.info_hash, save_path, trackers=[[t] for t in m.trackers], peers=peers, name=m.name, **options)
        self.sessions[m.info_hash] = session
        await session.start()
        return session

    def on_dht_node(self, host: str, port: Optional[int]) -> None:
        """A peer told us the port of its DHT node (BEP 5).  Nothing to do without a DHT node of our own."""

    async def _on_connect(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        task = asyncio.current_task()
        if task is not None:
            self._inbound.add(task)
        try:
            if len(self.all_peers()) >= self.settings.max_connections:
                writer.close()
                return
            data = await asyncio.wait_for(reader.readexactly(wire.HANDSHAKE_LEN), self.settings.handshake_timeout)
            reserved, ih, pid = wire.parse_handshake(data)
            session = self.sessions.get(ih)
            peername = writer.get_extra_info("peername")
            if session is None or peername is None:
                writer.close()
                return
            await session.accept(reader, writer, reserved, pid, (peername[0], peername[1]))
        except (asyncio.TimeoutError, asyncio.IncompleteReadError, wire.ProtocolError, ConnectionError, OSError):
            writer.close()
        finally:
            if task is not None:
                self._inbound.discard(task)
