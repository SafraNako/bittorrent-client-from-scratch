"""One connection to one peer: the handshake, the message loop, the state of the two directions (choked? interested?), the queue of
blocks we have asked for and the queue of blocks the peer has asked of us.

What to do is decided by the :class:`~kendi_bittorrent.session.Session` this peer belongs to (what to ask for, when to unchoke, whether
a piece is good); this class knows the protocol and keeps the connection healthy.  Each connection runs two tasks: the reader (``run``)
and the uploader, which answers requests one block at a time so that a slow peer cannot make us buffer a torrent in memory.
"""
from __future__ import annotations

import asyncio
import logging
import time
from collections import deque
from typing import TYPE_CHECKING, Deque, Dict, List, Optional, Set, Tuple

from . import extensions as ext
from . import wire
from .bitfield import Bitfield
from .choker import RateMeter

if TYPE_CHECKING:  # pragma: no cover
    from .session import Session

Block = Tuple[int, int, int]
log = logging.getLogger("kendi_bittorrent")
LOCAL_EXT_IDS = {ext.UT_METADATA: 1, ext.UT_PEX: 2}      # the numbers we ask the peer to use when it sends us extension messages
MAX_UPLOAD_QUEUE = 500
MAX_REQUESTS_OUTSTANDING = 250                           # what we advertise as ``reqq``


class Peer:
    def __init__(self, session: "Session", reader: asyncio.StreamReader, writer: asyncio.StreamWriter, address: Tuple[str, int], incoming: bool,
                 reserved: bytes, peer_id: bytes) -> None:
        self.session = session
        self.reader = reader
        self.writer = writer
        self.address = address                       # where the TCP connection goes to / comes from
        self.incoming = incoming
        self.peer_id = peer_id
        self.reserved = reserved
        self.fast = session.settings.enable_fast and wire.supports_fast(reserved)
        self.extensions = session.settings.enable_extensions and wire.supports_extensions(reserved)

        self.am_choking = True
        self.am_interested = False
        self.peer_choking = True
        self.peer_interested = False

        self.has: Optional[Bitfield] = None          # None until the piece count is known (a magnet link before its metadata)
        self.raw_bitfield: Optional[bytes] = None    # a bitfield that arrived before it could be checked
        self.raw_have_all = False
        self.got_bitfield = False
        self.bitfield_messages = 0
        self.pending_haves: List[int] = []

        self.inflight: Dict[Block, float] = {}
        self.upload_queue: Deque[Block] = deque()
        self._upload_wake = asyncio.Event()
        self.allowed_fast_out: Set[int] = set()      # pieces we let the peer request while choked
        self.allowed_fast_in: Set[int] = set()       # pieces the peer lets us request while we are choked
        self.suggested: Set[int] = set()

        self.remote_ext: Dict[bytes, int] = {}       # extension name -> the number the peer wants us to use
        self.client: Optional[str] = None
        self.listen_port: Optional[int] = None       # where the peer accepts connections (for PEX)
        self.metadata_size: Optional[int] = None
        self.reqq = MAX_REQUESTS_OUTSTANDING
        self.dht_port: Optional[int] = None

        self.down = RateMeter()
        self.up = RateMeter()
        self.connected_at = time.monotonic()
        self.last_received = self.connected_at
        self.last_sent = self.connected_at
        self.last_block = 0.0
        self.snubbed = False
        self.bad_requests = 0
        self.pex_sent: Set[Tuple[str, int]] = set()
        self.closed = False
        self.close_reason = ""
        self._upload_task: Optional["asyncio.Task[None]"] = None

    # -------------------------------------------------------------------------------------------------- identity
    @property
    def listen_address(self) -> Optional[Tuple[str, int]]:
        if not self.incoming:
            return self.address
        return (self.address[0], self.listen_port) if self.listen_port else None

    @property
    def is_seed(self) -> bool:
        return self.has is not None and self.has.all()

    def __repr__(self) -> str:
        return "<Peer %s:%d%s>" % (self.address[0], self.address[1], " in" if self.incoming else "")

    # -------------------------------------------------------------------------------------------------- sending
    def send(self, data: bytes) -> None:
        if self.closed:
            return
        try:
            self.writer.write(data)
        except (ConnectionError, OSError, RuntimeError):
            self.close("write failed")
            return
        self.last_sent = time.monotonic()

    def write_buffer_size(self) -> int:
        try:
            return self.writer.transport.get_write_buffer_size()
        except Exception:
            return 0

    def send_choke(self) -> None:
        if not self.am_choking:
            self.am_choking = True
            self.send(wire.choke())
            kept: Deque[Block] = deque()
            for blk in self.upload_queue:
                if self.fast and blk[0] in self.allowed_fast_out:
                    kept.append(blk)
                elif self.fast:
                    self.send(wire.reject_request(*blk))
            self.upload_queue = kept          # without the Fast Extension the queued requests are silently forgotten (BEP 3)

    def send_unchoke(self) -> None:
        if self.am_choking:
            self.am_choking = False
            self.send(wire.unchoke())

    def set_interested(self, value: bool) -> None:
        if value != self.am_interested:
            self.am_interested = value
            self.send(wire.interested() if value else wire.not_interested())

    # -------------------------------------------------------------------------------------------------- the first messages
    def send_initial(self) -> None:
        s = self.session
        if self.extensions:
            peer_ip = _ip_bytes(self.address[0])
            # a private torrent (BEP 27) is for the tracker's peers only: no peer exchange and no handing out of the metadata
            offered = {} if s.private else dict(LOCAL_EXT_IDS) if s.settings.enable_pex else {ext.UT_METADATA: LOCAL_EXT_IDS[ext.UT_METADATA]}
            self.send(wire.extended(0, ext.encode_ext_handshake(
                offered, metadata_size=len(s.torrent.raw_info) if s.torrent and not s.private else None, listen_port=s.client.port or None,
                client=s.settings.user_agent, request_queue=MAX_REQUESTS_OUTSTANDING, your_ip=peer_ip)))
        have = s.have
        if have is None:                                   # magnet link, no metadata yet
            if self.fast:
                self.send(wire.have_none())
            return
        if self.fast:
            if have.all():
                self.send(wire.have_all())
            elif have.none():
                self.send(wire.have_none())
            else:
                self.send(wire.bitfield(have.to_bytes()))
            if s.settings.allowed_fast and s.torrent is not None:
                for index in wire.allowed_fast_set(s.torrent.info_hash, self.address[0], s.torrent.num_pieces, s.settings.allowed_fast):
                    if have.has(index):
                        self.allowed_fast_out.add(index)
                        self.send(wire.allowed_fast(index))
        elif not have.none():
            self.send(wire.bitfield(have.to_bytes()))

    # -------------------------------------------------------------------------------------------------- the loop
    async def run(self) -> None:
        s = self.session
        try:
            self.send_initial()
            self._upload_task = asyncio.create_task(self._upload_loop())
            while not self.closed:
                header = await asyncio.wait_for(self.reader.readexactly(4), s.settings.peer_timeout)
                length = int.from_bytes(header, "big")
                self.last_received = time.monotonic()
                if length == 0:
                    continue
                if length > wire.MAX_MESSAGE_LENGTH:
                    raise wire.ProtocolError("a message of %d bytes" % length)
                body = await asyncio.wait_for(self.reader.readexactly(length), s.settings.peer_timeout)
                self.last_received = time.monotonic()
                mtype, payload = wire.decode_message(body)
                if mtype == wire.PIECE:
                    await s.down_limit(len(body))
                await self._handle(mtype, payload)
        except wire.ProtocolError as e:
            self.close_reason = "protocol error: %s" % e
        except asyncio.TimeoutError:
            self.close_reason = "timed out"
        except (asyncio.IncompleteReadError, ConnectionError, OSError):
            self.close_reason = "connection lost"
        except asyncio.CancelledError:
            self.close_reason = "cancelled"
            raise
        finally:
            await self.close(self.close_reason)

    async def close(self, reason: str = "") -> None:
        if self.closed:
            return
        self.closed = True
        self.close_reason = self.close_reason or reason
        log.debug("closed %r: %s", self, self.close_reason)
        self._upload_wake.set()
        if self._upload_task is not None and self._upload_task is not asyncio.current_task():
            self._upload_task.cancel()
        try:
            self.writer.close()
        except Exception:
            pass
        self.session.peer_closed(self)

    # -------------------------------------------------------------------------------------------------- messages
    async def _handle(self, mtype: int, payload: object) -> None:
        s = self.session
        if mtype == wire.CHOKE:
            self.peer_choking = True
            if not self.fast:                              # the requests are dropped by the peer; with Fast it rejects each one
                s.release_requests(self)
        elif mtype == wire.UNCHOKE:
            self.peer_choking = False
            s.fill_requests(self)
        elif mtype == wire.INTERESTED:
            self.peer_interested = True
            s.on_peer_interested(self)
        elif mtype == wire.NOT_INTERESTED:
            # Not interested only says that the peer wants nothing *more*: requests it already made are still owed an answer.  (aria2 sends
            # it as soon as it has asked for every piece it still needs; dropping the queue here left it waiting for blocks that never came.)
            self.peer_interested = False
        elif mtype == wire.HAVE:
            self._on_have(payload)  # type: ignore[arg-type]
        elif mtype == wire.BITFIELD:
            self._on_bitfield(payload)  # type: ignore[arg-type]
        elif mtype == wire.HAVE_ALL:
            self._require_fast("have_all")
            self._first_bitfield()
            self.raw_have_all = True
            s.peer_bitfield_ready(self)
        elif mtype == wire.HAVE_NONE:
            self._require_fast("have_none")
            self._first_bitfield()
            s.peer_bitfield_ready(self)
        elif mtype == wire.REQUEST:
            self._on_request(*payload)  # type: ignore[misc]
        elif mtype == wire.CANCEL:
            try:
                self.upload_queue.remove(payload)  # type: ignore[arg-type]
            except ValueError:
                pass
        elif mtype == wire.PIECE:
            index, begin, data = payload  # type: ignore[misc]
            await s.on_block(self, index, begin, data)
        elif mtype == wire.PORT:
            self.dht_port = payload  # type: ignore[assignment]
            s.on_dht_port(self)
        elif mtype == wire.SUGGEST:
            if self.fast and s.torrent is not None and 0 <= payload < s.torrent.num_pieces:  # type: ignore[operator]
                self.suggested.add(payload)  # type: ignore[arg-type]
        elif mtype == wire.ALLOWED_FAST:
            if self.fast and s.torrent is not None and 0 <= payload < s.torrent.num_pieces:  # type: ignore[operator]
                self.allowed_fast_in.add(payload)  # type: ignore[arg-type]
                if self.peer_choking:
                    s.fill_requests(self)
        elif mtype == wire.REJECT_REQUEST:
            self._require_fast("reject_request")
            block = tuple(payload)  # type: ignore[arg-type]
            if self.inflight.pop(block, None) is not None:     # type: ignore[arg-type]
                s.request_rejected(self, block)  # type: ignore[arg-type]
        elif mtype == wire.EXTENDED:
            ext_id, data = payload  # type: ignore[misc]
            await self._on_extended(ext_id, data)
        # anything else: unknown message types are ignored, as the protocol asks

    def _require_fast(self, name: str) -> None:
        if not self.fast:
            raise wire.ProtocolError("%s without the Fast Extension" % name)

    def _first_bitfield(self) -> None:
        """BEP 3 and BEP 6 allow one of bitfield, have_all, have_none, as the first message.  aria2 sends two (have_none and then a bitfield), so
        a later one is not an error: it is merged into what the peer has said so far (pieces never go away), up to a limit that keeps a peer
        from making us redo the sums forever."""
        self.got_bitfield = True
        self.bitfield_messages += 1
        if self.bitfield_messages > 8:
            raise wire.ProtocolError("too many bitfield messages")

    def _on_bitfield(self, data: bytes) -> None:
        self._first_bitfield()
        self.raw_bitfield = data
        self.session.peer_bitfield_ready(self)

    def _on_have(self, index: int) -> None:
        s = self.session
        if s.torrent is None or self.has is None:
            self.pending_haves.append(index)
            if len(self.pending_haves) > 1 << 20:
                raise wire.ProtocolError("too many have messages")
            return
        if index >= s.torrent.num_pieces:
            raise wire.ProtocolError("have %d of %d pieces" % (index, s.torrent.num_pieces))
        if not self.has.has(index):
            self.has.set(index)
            s.picker.peer_has(index)                      # type: ignore[union-attr]
            s.peer_has_piece(self, index)

    def _on_request(self, index: int, begin: int, length: int) -> None:
        s = self.session
        t = s.torrent
        block = (index, begin, length)
        valid = (t is not None and s.have is not None and 0 <= index < t.num_pieces and 0 < length <= wire.MAX_REQUEST_LENGTH
                 and begin + length <= t.piece_size(index) and s.have.has(index))
        if not valid:
            self.bad_requests += 1
            if self.fast:
                self.send(wire.reject_request(*block))
            if self.bad_requests > 50:
                raise wire.ProtocolError("too many requests for what we do not have")
            return
        if not s.settings.enable_upload or (self.am_choking and not (self.fast and index in self.allowed_fast_out)):
            if self.fast:
                self.send(wire.reject_request(*block))
            return                                       # a request that raced our choke: ignored (BEP 3)
        if len(self.upload_queue) >= MAX_UPLOAD_QUEUE:
            raise wire.ProtocolError("more than %d requests queued" % MAX_UPLOAD_QUEUE)
        self.upload_queue.append(block)
        self._upload_wake.set()

    async def _upload_loop(self) -> None:
        s = self.session
        try:
            while not self.closed:
                if not self.upload_queue:
                    self._upload_wake.clear()
                    await self._upload_wake.wait()
                    continue
                block = self.upload_queue.popleft()
                index, begin, length = block
                if self.am_choking and not (self.fast and index in self.allowed_fast_out):
                    continue
                data = await s.read_block(index, begin, length)
                if data is None:
                    if self.fast:
                        self.send(wire.reject_request(*block))
                    continue
                if self.closed:
                    return
                await s.up_limit(length)
                self.send(wire.piece(index, begin, data))
                self.up.add(length)
                s.uploaded_bytes(length)
                await self.writer.drain()
        except (ConnectionError, OSError):
            await self.close("connection lost")
        except asyncio.CancelledError:
            pass
        except Exception as e:  # a bug here must end the connection loudly, not leave a peer waiting for blocks that will never be sent
            log.error("the uploader of %r failed: %r", self, e)
            await self.close("internal error")

    # -------------------------------------------------------------------------------------------------- the extension protocol
    async def _on_extended(self, ext_id: int, data: bytes) -> None:
        s = self.session
        if not self.extensions:
            raise wire.ProtocolError("an extension message without having negotiated extensions")
        if ext_id == 0:
            hs = ext.decode_ext_handshake(data)
            self.remote_ext = hs["m"]
            self.client = hs["v"]
            self.listen_port = hs["p"] if hs["p"] and 0 < hs["p"] < 65536 else self.listen_port
            self.metadata_size = hs["metadata_size"]
            if hs["reqq"] and hs["reqq"] > 0:
                self.reqq = min(MAX_REQUESTS_OUTSTANDING, hs["reqq"])
            s.on_extension_handshake(self, hs)
        elif ext_id == LOCAL_EXT_IDS[ext.UT_METADATA]:
            s.on_metadata_message(self, *ext.decode_metadata_message(data))
        elif ext_id == LOCAL_EXT_IDS[ext.UT_PEX]:
            if s.settings.enable_pex and not s.private:
                added, dropped = ext.decode_pex(data)
                s.on_pex(self, added)
        # an extension we never offered is ignored

    def send_extended(self, name: bytes, payload: bytes) -> bool:
        """Send an extension message to the peer if it said it understands ``name``."""
        ext_id = self.remote_ext.get(name)
        if not ext_id:
            return False
        self.send(wire.extended(ext_id, payload))
        return True


def _ip_bytes(host: str) -> Optional[bytes]:
    import ipaddress

    try:
        return ipaddress.ip_address(host).packed
    except ValueError:
        return None
