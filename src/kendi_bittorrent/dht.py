"""The mainline DHT (BEP 5), as a *read-only* client (BEP 43): finding peers for an info-hash without a tracker.

The DHT is a phone book spread over millions of ordinary clients.  Every node has a random 160-bit id; the peers of a torrent are stored on
the nodes whose ids are *closest* to the torrent's info-hash, where "distance" is the two numbers XORed.  To find them you ask any node
you know ``get_peers(info_hash)``: it answers either with peers (``values``) or with the 8 nodes it knows that are closest to the hash
(``nodes``); you ask those, and so on, each step getting closer, until the closest nodes know the peers.  That is a Kademlia lookup.

This client only *asks*.  It sends ``ro=1`` (read-only, BEP 43), which tells the nodes not to add it to their routing tables, so that
it is not expected to answer questions or to store anything.  It does not announce itself (``announce_peer``): other peers will find
this client through its tracker announces and through peer exchange, as they do any client that is only passing through.
"""
from __future__ import annotations

import asyncio
import ipaddress
import logging
import os
import socket
import struct
from typing import Callable, Dict, List, Optional, Set, Tuple

from .bencode import BencodeError, decode, encode

log = logging.getLogger("kendi_bittorrent")

DEFAULT_BOOTSTRAP = [("router.bittorrent.com", 6881), ("dht.transmissionbt.com", 6881), ("router.utorrent.com", 6881)]
K = 8                 # nodes in a bucket, and the number of closest nodes a lookup converges on
ALPHA = 3             # queries in flight at once in a lookup
Addr = Tuple[str, int]


def distance(a: bytes, b: bytes) -> int:
    return int.from_bytes(a, "big") ^ int.from_bytes(b, "big")


def parse_nodes(data: bytes) -> List[Tuple[bytes, Addr]]:
    """Compact node info (BEP 5): 26 bytes each, 20 of node id, 4 of IPv4 address, 2 of port."""
    out = []
    for i in range(0, len(data) - 25, 26):
        node_id = data[i : i + 20]
        host = socket.inet_ntoa(data[i + 20 : i + 24])
        (port,) = struct.unpack(">H", data[i + 24 : i + 26])
        if port:
            out.append((node_id, (host, port)))
    return out


def pack_nodes(nodes: List[Tuple[bytes, Addr]]) -> bytes:
    return b"".join(nid + socket.inet_aton(h) + struct.pack(">H", p) for nid, (h, p) in nodes)


def _usable(addr: Addr, allow_local: bool) -> bool:
    if allow_local:
        return True
    try:
        ip = ipaddress.ip_address(addr[0])
    except ValueError:
        return True                                 # a host name (a bootstrap node)
    return ip.is_global and not ip.is_multicast


class Dht:
    def __init__(self, *, bootstrap: Optional[List[Addr]] = None, node_id: Optional[bytes] = None, timeout: float = 2.5, host: str = "0.0.0.0",
                 port: int = 0, allow_local: bool = False, max_queries: int = 250) -> None:
        self.bootstrap = list(DEFAULT_BOOTSTRAP if bootstrap is None else bootstrap)
        self.node_id = node_id or os.urandom(20)
        self.timeout = timeout
        self.host = host
        self.port = port
        self.allow_local = allow_local
        self.max_queries = max_queries
        self.queries_sent = 0
        self.responses = 0
        self._transport: Optional[asyncio.DatagramTransport] = None
        self._pending: Dict[bytes, "asyncio.Future[Tuple[dict, Addr]]"] = {}
        self._tx = 0

    # -------------------------------------------------------------------------------------------------- the socket
    async def start(self) -> None:
        loop = asyncio.get_running_loop()
        self._transport, _ = await loop.create_datagram_endpoint(lambda: _Protocol(self), local_addr=(self.host, self.port))
        self.port = self._transport.get_extra_info("sockname")[1]

    async def stop(self) -> None:
        if self._transport is not None:
            self._transport.close()
            self._transport = None
        for fut in self._pending.values():
            if not fut.done():
                fut.cancel()
        self._pending.clear()

    def _on_datagram(self, data: bytes, addr: Addr) -> None:
        try:
            msg = decode(data)
        except BencodeError:
            return
        if not isinstance(msg, dict):
            return
        tx = msg.get(b"t")
        fut = self._pending.get(tx) if isinstance(tx, bytes) else None
        if fut is None or fut.done():
            return                                   # a query from somebody (we are read-only and do not answer) or a late answer
        kind = msg.get(b"y")
        if kind == b"r" and isinstance(msg.get(b"r"), dict):
            fut.set_result((msg[b"r"], addr))
        elif kind == b"e":
            fut.set_exception(DhtError("error from %s:%d: %r" % (addr[0], addr[1], msg.get(b"e"))))

    # -------------------------------------------------------------------------------------------------- one query
    async def query(self, addr: Addr, name: bytes, args: Dict[str, object]) -> Tuple[dict, Addr]:
        """Send one KRPC query and wait for the answer: ``(the "r" dictionary, the address it came from)``."""
        if self._transport is None:
            raise DhtError("the DHT socket is not open")
        self._tx = (self._tx + 1) & 0xFFFF
        tx = struct.pack(">H", self._tx)
        fut: "asyncio.Future[Tuple[dict, Addr]]" = asyncio.get_running_loop().create_future()
        self._pending[tx] = fut
        packet = encode({"t": tx, "y": "q", "q": name, "a": {"id": self.node_id, **args}, "ro": 1})
        try:
            self._transport.sendto(packet, addr)
            self.queries_sent += 1
            result = await asyncio.wait_for(fut, self.timeout)
            self.responses += 1
            return result
        except asyncio.TimeoutError:
            raise DhtError("no answer from %s:%d" % addr) from None
        finally:
            self._pending.pop(tx, None)

    async def _resolve(self, addr: Addr) -> Optional[Addr]:
        try:
            ipaddress.ip_address(addr[0])
            return addr
        except ValueError:
            pass
        try:
            infos = await asyncio.get_running_loop().getaddrinfo(addr[0], addr[1], family=socket.AF_INET, type=socket.SOCK_DGRAM)
            return infos[0][4][:2]
        except OSError:
            return None

    # -------------------------------------------------------------------------------------------------- the lookup
    async def get_peers(self, info_hash: bytes, *, deadline: float = 30.0, on_peers: Optional[Callable[[List[Addr]], None]] = None) -> List[Addr]:
        """Find peers for ``info_hash``: an iterative lookup that converges on the nodes closest to it.  ``on_peers`` is called with each
        new batch as it arrives, so that the caller can start connecting at once.  Returns every peer found (when the 8 closest nodes
        have all answered and none is closer to find, or after ``deadline`` seconds, or after ``max_queries`` queries)."""
        loop = asyncio.get_running_loop()
        end = loop.time() + deadline
        known: Dict[Addr, Optional[bytes]] = {}          # address -> node id (None until the node has answered)
        asked: Set[Addr] = set()
        answered: Dict[Addr, bytes] = {}
        found: Dict[Addr, None] = {}
        for b in self.bootstrap:
            resolved = await self._resolve(b)
            if resolved:
                known[resolved] = None
        start_queries = self.queries_sent

        async def ask(addr: Addr) -> None:
            try:
                r, _ = await self.query(addr, b"get_peers", {"info_hash": info_hash})
            except DhtError:
                known.pop(addr, None)                        # a node that does not answer is not one of the closest that count
                return
            node_id = r.get(b"id")
            if isinstance(node_id, bytes) and len(node_id) == 20:
                answered[addr] = node_id
                known[addr] = node_id
            new_peers: List[Addr] = []
            values = r.get(b"values")
            if isinstance(values, list):
                for v in values:
                    if isinstance(v, bytes) and len(v) == 6:
                        peer = (socket.inet_ntoa(v[:4]), struct.unpack(">H", v[4:])[0])
                        if peer[1] and _usable(peer, self.allow_local) and peer not in found:
                            found[peer] = None
                            new_peers.append(peer)
            nodes = r.get(b"nodes")
            if isinstance(nodes, bytes):
                for nid, naddr in parse_nodes(nodes):
                    if naddr not in known and naddr not in asked and _usable(naddr, self.allow_local):
                        known[naddr] = nid
            if new_peers and on_peers is not None:
                on_peers(new_peers)

        while loop.time() < end and self.queries_sent - start_queries < self.max_queries:
            def dist(a: Addr) -> int:
                nid = known[a]
                return distance(nid, info_hash) if nid is not None else 1 << 160

            ranked = sorted(known, key=dist)
            closest = ranked[:K]
            todo = [a for a in closest if a not in asked]
            if not todo:
                break                                      # the K closest nodes known have all been asked: the lookup has converged
            batch = todo[:ALPHA]
            asked.update(batch)
            await asyncio.wait([asyncio.ensure_future(ask(a)) for a in batch], timeout=min(self.timeout + 0.5, max(end - loop.time(), 0.1)))
        log.debug("dht lookup: %d queries, %d answers, %d peers", self.queries_sent - start_queries, len(answered), len(found))
        return list(found)


class DhtError(Exception):
    pass


class _Protocol(asyncio.DatagramProtocol):
    def __init__(self, dht: Dht) -> None:
        self.dht = dht

    def datagram_received(self, data: bytes, addr) -> None:
        self.dht._on_datagram(data, (addr[0], addr[1]))
