"""A small BitTorrent tracker: HTTP (BEP 3, compact BEP 23, scrape) and UDP (BEP 15) over one in-memory registry of swarms.

It is here so that the client has something to talk to without the internet (and so that other clients can be pointed at it: libtorrent,
aria2 and Transmission announce to it in the interoperability tests), and it is a working tracker for a private swarm: ``bt tracker``.
Peers that stay silent for twice the announce interval are forgotten.
"""
from __future__ import annotations

import asyncio
import random
import socket
import struct
import time
from dataclasses import dataclass
from typing import Callable, Dict, List, Optional, Set, Tuple
from urllib.parse import parse_qsl, urlsplit

from .bencode import encode
from .tracker import UDP_ANNOUNCE, UDP_CONNECT, UDP_ERROR, UDP_MAGIC, UDP_SCRAPE
from .wire import pack_compact_peers


@dataclass
class _Peer:
    peer_id: bytes
    ip: str
    port: int
    left: int
    last_seen: float


class Swarms:
    """Who is in which swarm."""

    def __init__(self, interval: int = 60, clock: Callable[[], float] = time.monotonic, allowed: Optional[Set[bytes]] = None) -> None:
        self.interval = interval
        self.clock = clock
        self.allowed = allowed
        self.swarms: Dict[bytes, Dict[bytes, _Peer]] = {}
        self.completed: Dict[bytes, int] = {}
        self.announces = 0

    def announce(self, info_hash: bytes, peer_id: bytes, ip: str, port: int, left: int, event: str, numwant: int) -> Tuple[int, int, List[Tuple[str, int]]]:
        """Record the announce; return ``(seeds, leechers, peers to tell this peer about)``."""
        self.announces += 1
        if self.allowed is not None and info_hash not in self.allowed:
            raise KeyError("this torrent is not tracked here")
        now = self.clock()
        swarm = self.swarms.setdefault(info_hash, {})
        self._expire(swarm, now)
        if event == "stopped":
            swarm.pop(peer_id, None)
        else:
            if event == "completed" and peer_id in swarm and swarm[peer_id].left > 0:
                self.completed[info_hash] = self.completed.get(info_hash, 0) + 1
            swarm[peer_id] = _Peer(peer_id, ip, port, left, now)
        others = [p for pid, p in swarm.items() if pid != peer_id]
        random.shuffle(others)
        peers = [(p.ip, p.port) for p in others[: max(0, min(numwant, 200))]]
        seeds = sum(1 for p in swarm.values() if p.left == 0)
        return seeds, len(swarm) - seeds, peers

    def scrape(self, info_hash: bytes) -> Tuple[int, int, int]:
        swarm = self.swarms.get(info_hash, {})
        self._expire(swarm, self.clock())
        seeds = sum(1 for p in swarm.values() if p.left == 0)
        return seeds, self.completed.get(info_hash, 0), len(swarm) - seeds

    def _expire(self, swarm: Dict[bytes, _Peer], now: float) -> None:
        for pid in [pid for pid, p in swarm.items() if now - p.last_seen > 2 * self.interval]:
            del swarm[pid]


# ------------------------------------------------------------------------------------------------------------------------------ HTTP


class HttpTracker:
    def __init__(self, swarms: Swarms, host: str = "127.0.0.1", port: int = 0) -> None:
        self.swarms = swarms
        self.host = host
        self.port = port
        self._server: Optional[asyncio.AbstractServer] = None
        self.requests: List[str] = []              # the request lines seen, for tests

    async def start(self) -> None:
        self._server = await asyncio.start_server(self._handle, self.host, self.port)
        self.port = self._server.sockets[0].getsockname()[1]

    async def stop(self) -> None:
        if self._server:
            self._server.close()
            await self._server.wait_closed()

    @property
    def announce_url(self) -> str:
        return "http://%s:%d/announce" % (self.host if ":" not in self.host else "[%s]" % self.host, self.port)

    async def _handle(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            head = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), 10)
            line = head.split(b"\r\n", 1)[0].decode("latin-1")
            self.requests.append(line)
            parts = line.split(" ")
            if len(parts) < 2 or parts[0] != "GET":
                status, body = 400, encode({"failure reason": "bad request"})
            else:
                peer = writer.get_extra_info("peername")
                status, body = self.respond(parts[1], peer[0] if peer else "0.0.0.0")
            writer.write(b"HTTP/1.1 %d %s\r\nContent-Type: text/plain\r\nContent-Length: %d\r\nConnection: close\r\n\r\n" % (status, b"OK" if status == 200 else b"Error", len(body)) + body)
            await writer.drain()
        except (asyncio.TimeoutError, asyncio.IncompleteReadError, asyncio.LimitOverrunError, ConnectionError, OSError):
            pass
        finally:
            writer.close()

    def respond(self, target: str, remote_ip: str) -> Tuple[int, bytes]:
        url = urlsplit(target)
        q = [(k, v.encode("latin-1")) for k, v in parse_qsl(url.query, keep_blank_values=True, encoding="latin-1")]
        params = dict(q)
        if url.path.endswith("/scrape"):
            files = {}
            for k, v in q:
                if k == "info_hash" and len(v) == 20:
                    seeds, done, leech = self.swarms.scrape(v)
                    files[v] = {"complete": seeds, "downloaded": done, "incomplete": leech}
            return 200, encode({"files": files})
        if not url.path.endswith("/announce"):
            return 404, encode({"failure reason": "not found"})
        try:
            info_hash, peer_id = params["info_hash"], params["peer_id"]
            port = int(params["port"])
            left = int(params.get("left", b"0"))
            numwant = int(params.get("numwant", b"50"))
        except (KeyError, ValueError):
            return 200, encode({"failure reason": "missing or bad parameter"})
        if len(info_hash) != 20 or len(peer_id) != 20 or not 0 < port < 65536:
            return 200, encode({"failure reason": "bad info_hash, peer_id or port"})
        ip = params.get("ip", b"").decode("ascii", "replace") or remote_ip
        event = params.get("event", b"").decode("ascii", "replace")
        try:
            seeds, leech, peers = self.swarms.announce(info_hash, peer_id, ip, port, left, event, numwant)
        except KeyError as e:
            return 200, encode({"failure reason": str(e.args[0])})
        d: Dict[str, object] = {"interval": self.swarms.interval, "min interval": max(1, self.swarms.interval // 2), "complete": seeds, "incomplete": leech}
        if params.get("compact", b"1") == b"0":
            d["peers"] = [{"ip": h, "port": p} for h, p in peers]
        else:
            v4, v6 = pack_compact_peers(peers)
            d["peers"] = v4
            if v6:
                d["peers6"] = v6
        return 200, encode(d)


# ------------------------------------------------------------------------------------------------------------------------------ UDP


class UdpTracker(asyncio.DatagramProtocol):
    def __init__(self, swarms: Swarms, host: str = "127.0.0.1", port: int = 0, drop_first: int = 0) -> None:
        self.swarms = swarms
        self.host = host
        self.port = port
        self.drop_first = drop_first               # drop this many incoming packets first (to test the client's retransmission)
        self.received = 0
        self._ids: Dict[int, Tuple[Tuple[str, int], float]] = {}
        self._transport: Optional[asyncio.DatagramTransport] = None

    async def start(self) -> None:
        loop = asyncio.get_running_loop()
        self._transport, _ = await loop.create_datagram_endpoint(lambda: self, local_addr=(self.host, self.port))
        self.port = self._transport.get_extra_info("sockname")[1]

    async def stop(self) -> None:
        if self._transport:
            self._transport.close()

    @property
    def announce_url(self) -> str:
        return "udp://%s:%d/announce" % (self.host, self.port)

    def datagram_received(self, data: bytes, addr) -> None:
        self.received += 1
        if self.received <= self.drop_first or len(data) < 16:
            return
        assert self._transport is not None
        conn_id, action, tx = struct.unpack(">QII", data[:16])
        try:
            if action == UDP_CONNECT and conn_id == UDP_MAGIC:
                cid = random.getrandbits(63) | 1
                self._ids[cid] = (addr[:2], time.monotonic() + 120)
                self._transport.sendto(struct.pack(">IIQ", UDP_CONNECT, tx, cid), addr)
                return
            entry = self._ids.get(conn_id)
            if entry is None or entry[0] != addr[:2] or entry[1] < time.monotonic():
                self._transport.sendto(struct.pack(">II", UDP_ERROR, tx) + b"bad connection id", addr)
                return
            if action == UDP_ANNOUNCE and len(data) >= 98:
                info_hash, peer_id, downloaded, left, uploaded, event, ip, key, numwant, port = struct.unpack(">20s20sQQQIIIiH", data[16:98])
                ip_s = socket.inet_ntoa(struct.pack(">I", ip)) if ip else addr[0]
                names = {0: "", 1: "completed", 2: "started", 3: "stopped"}
                seeds, leech, peers = self.swarms.announce(info_hash, peer_id, ip_s, port, left, names.get(event, ""), 50 if numwant < 0 else numwant)
                v4, v6 = pack_compact_peers(peers)
                body = v6 if ":" in addr[0] else v4
                self._transport.sendto(struct.pack(">IIIII", UDP_ANNOUNCE, tx, self.swarms.interval, leech, seeds) + body, addr)
            elif action == UDP_SCRAPE:
                hashes = [data[i : i + 20] for i in range(16, len(data) - 19, 20)]
                out = b"".join(struct.pack(">III", *self.swarms.scrape(h)) for h in hashes)
                self._transport.sendto(struct.pack(">II", UDP_SCRAPE, tx) + out, addr)
            else:
                self._transport.sendto(struct.pack(">II", UDP_ERROR, tx) + b"bad request", addr)
        except KeyError as e:
            self._transport.sendto(struct.pack(">II", UDP_ERROR, tx) + str(e.args[0]).encode(), addr)
        except struct.error:
            self._transport.sendto(struct.pack(">II", UDP_ERROR, tx) + b"malformed", addr)


async def serve(host: str, http_port: int, udp_port: Optional[int], interval: int = 60) -> Tuple[HttpTracker, Optional[UdpTracker]]:
    swarms = Swarms(interval=interval)
    http = HttpTracker(swarms, host, http_port)
    await http.start()
    udp = None
    if udp_port is not None:
        udp = UdpTracker(swarms, host, udp_port)
        await udp.start()
    return http, udp

