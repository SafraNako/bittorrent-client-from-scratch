"""Talking to trackers: the HTTP(S) announce of BEP 3 with compact peer lists (BEP 23), the UDP protocol of BEP 15, and scrape.

A tracker is a phone book: ``announce`` says "I am downloading this torrent, I am at this port, this is how much I have done" and the
answer is a list of other peers plus how long to wait before asking again.  ``event`` marks the milestones: ``started`` the first time,
``completed`` when the download finishes, ``stopped`` on the way out.
"""
from __future__ import annotations

import asyncio
import os
import random
import socket
import ssl
import struct
import urllib.error
import urllib.request
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Tuple
from urllib.parse import quote_from_bytes, urlsplit, urlunsplit

from .bencode import BencodeError, decode
from .wire import parse_compact_peers

EVENT_NONE, EVENT_STARTED, EVENT_COMPLETED, EVENT_STOPPED = "", "started", "completed", "stopped"
_UDP_EVENTS = {EVENT_NONE: 0, EVENT_COMPLETED: 1, EVENT_STARTED: 2, EVENT_STOPPED: 3}
UDP_MAGIC = 0x41727101980
UDP_CONNECT, UDP_ANNOUNCE, UDP_SCRAPE, UDP_ERROR = 0, 1, 2, 3
MAX_RESPONSE = 8 * 1024 * 1024
USER_AGENT = "kendi-bittorrent/0.1"


class TrackerError(Exception):
    """The tracker refused, failed, timed out, or answered with something that is not an answer."""


@dataclass
class AnnounceResult:
    interval: int = 1800
    min_interval: Optional[int] = None
    tracker_id: Optional[bytes] = None
    complete: Optional[int] = None          # seeds
    incomplete: Optional[int] = None        # leechers
    peers: List[Tuple[str, int]] = field(default_factory=list)
    warning: Optional[str] = None


@dataclass
class ScrapeEntry:
    complete: int = 0        # seeds
    downloaded: int = 0      # completed downloads ever
    incomplete: int = 0      # leechers


async def announce(
    url: str, *, info_hash: bytes, peer_id: bytes, port: int, uploaded: int = 0, downloaded: int = 0, left: int = 0, event: str = EVENT_NONE,
    numwant: int = 50, key: Optional[int] = None, tracker_id: Optional[bytes] = None, timeout: float = 15.0, udp_base_timeout: float = 15.0,
    udp_retries: int = 4, ssl_context: Optional[ssl.SSLContext] = None,
) -> AnnounceResult:
    scheme = urlsplit(url).scheme
    if scheme in ("http", "https"):
        query = _query(info_hash, peer_id, port, uploaded, downloaded, left, event, numwant, key, tracker_id)
        full = url + ("&" if "?" in url else "?") + query
        body = await _http_get(full, timeout, ssl_context)
        return parse_http_announce(body)
    if scheme == "udp":
        return await udp_announce(url, info_hash=info_hash, peer_id=peer_id, port=port, uploaded=uploaded, downloaded=downloaded, left=left, event=event,
                                  numwant=numwant, key=key, base_timeout=udp_base_timeout, retries=udp_retries)
    raise TrackerError("unsupported tracker URL %r" % url)


def _query(info_hash: bytes, peer_id: bytes, port: int, uploaded: int, downloaded: int, left: int, event: str, numwant: int,
           key: Optional[int], tracker_id: Optional[bytes]) -> str:
    parts = [
        "info_hash=" + quote_from_bytes(info_hash, safe=""), "peer_id=" + quote_from_bytes(peer_id, safe=""), "port=%d" % port,
        "uploaded=%d" % uploaded, "downloaded=%d" % downloaded, "left=%d" % left, "compact=1", "numwant=%d" % numwant,
    ]
    if event:
        parts.append("event=" + event)
    if key is not None:
        parts.append("key=%x" % key)
    if tracker_id:
        parts.append("trackerid=" + quote_from_bytes(tracker_id, safe=""))
    return "&".join(parts)


async def _http_get(url: str, timeout: float, ssl_context: Optional[ssl.SSLContext]) -> bytes:
    def fetch() -> bytes:
        req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT, "Accept-Encoding": "identity"})
        try:
            with urllib.request.urlopen(req, timeout=timeout, context=ssl_context) as resp:
                body = resp.read(MAX_RESPONSE + 1)
        except urllib.error.HTTPError as e:
            # some trackers put the bencoded 'failure reason' in the body of a 4xx answer
            body = e.read(MAX_RESPONSE + 1) if hasattr(e, "read") else b""
            try:
                d = decode(body)
                if isinstance(d, dict) and b"failure reason" in d:
                    return body
            except BencodeError:
                pass
            raise TrackerError("HTTP %d from the tracker" % e.code) from None
        except (urllib.error.URLError, OSError, ValueError) as e:
            raise TrackerError("cannot reach the tracker: %s" % getattr(e, "reason", e)) from None
        if len(body) > MAX_RESPONSE:
            raise TrackerError("the tracker's answer is too big")
        return body

    return await asyncio.get_running_loop().run_in_executor(None, fetch)


def parse_http_announce(body: bytes) -> AnnounceResult:
    try:
        d = decode(body)
    except BencodeError as e:
        raise TrackerError("the tracker's answer is not bencoded: %s" % e) from None
    if not isinstance(d, dict):
        raise TrackerError("the tracker's answer is not a dictionary")
    failure = d.get(b"failure reason")
    if failure is not None:
        raise TrackerError("the tracker says: %s" % (failure.decode("utf-8", "replace") if isinstance(failure, bytes) else failure))

    def num(key: bytes) -> Optional[int]:
        v = d.get(key)
        return v if isinstance(v, int) and not isinstance(v, bool) and v >= 0 else None

    peers: List[Tuple[str, int]] = []
    raw = d.get(b"peers")
    if isinstance(raw, bytes):
        peers += parse_compact_peers(raw)
    elif isinstance(raw, list):                      # the original format: a list of {ip, port, peer id}
        for item in raw:
            if isinstance(item, dict) and isinstance(item.get(b"ip"), bytes) and isinstance(item.get(b"port"), int):
                p = item[b"port"]
                if 0 < p < 65536:
                    peers.append((item[b"ip"].decode("ascii", "replace"), p))
    raw6 = d.get(b"peers6")
    if isinstance(raw6, bytes):
        peers += parse_compact_peers(raw6, ipv6=True)
    tid = d.get(b"tracker id")
    warning = d.get(b"warning message")
    return AnnounceResult(
        interval=num(b"interval") or 1800, min_interval=num(b"min interval"), tracker_id=tid if isinstance(tid, bytes) else None,
        complete=num(b"complete"), incomplete=num(b"incomplete"), peers=peers,
        warning=warning.decode("utf-8", "replace") if isinstance(warning, bytes) else None,
    )


# ------------------------------------------------------------------------------------------------------------------------------ scrape


def scrape_url(announce_url: str) -> str:
    """The scrape URL of an announce URL (the convention of the unofficial scrape extension): the last path component, which must start
    with ``announce``, becomes ``scrape``."""
    parts = urlsplit(announce_url)
    head, _, last = parts.path.rpartition("/")
    if not last.startswith("announce"):
        raise TrackerError("this tracker URL does not support scrape")
    return urlunsplit((parts.scheme, parts.netloc, head + "/scrape" + last[len("announce"):], parts.query, ""))


async def scrape(url: str, info_hashes: List[bytes], *, timeout: float = 15.0, udp_base_timeout: float = 15.0, udp_retries: int = 4,
                 ssl_context: Optional[ssl.SSLContext] = None) -> Dict[bytes, ScrapeEntry]:
    if urlsplit(url).scheme == "udp":
        return await udp_scrape(url, info_hashes, base_timeout=udp_base_timeout, retries=udp_retries)
    surl = scrape_url(url)
    sep = "&" if "?" in surl else "?"
    body = await _http_get(surl + sep + "&".join("info_hash=" + quote_from_bytes(h, safe="") for h in info_hashes), timeout, ssl_context)
    try:
        d = decode(body)
    except BencodeError as e:
        raise TrackerError("the tracker's scrape answer is not bencoded: %s" % e) from None
    if not isinstance(d, dict):
        raise TrackerError("bad scrape answer")
    if b"failure reason" in d:
        raise TrackerError("the tracker says: %s" % d[b"failure reason"].decode("utf-8", "replace"))
    out: Dict[bytes, ScrapeEntry] = {}
    files = d.get(b"files")
    if isinstance(files, dict):
        for h, v in files.items():
            if isinstance(v, dict) and len(h) == 20:
                out[h] = ScrapeEntry(*(v.get(k, 0) if isinstance(v.get(k, 0), int) else 0 for k in (b"complete", b"downloaded", b"incomplete")))
    return out


# ------------------------------------------------------------------------------------------------------------------------------ UDP (BEP 15)


class _Udp(asyncio.DatagramProtocol):
    def __init__(self) -> None:
        self.queue: "asyncio.Queue[bytes]" = asyncio.Queue()
        self.transport: Optional[asyncio.DatagramTransport] = None
        self.error: Optional[Exception] = None

    def connection_made(self, transport) -> None:  # type: ignore[override]
        self.transport = transport

    def datagram_received(self, data: bytes, addr) -> None:
        self.queue.put_nowait(data)

    def error_received(self, exc: Exception) -> None:
        self.error = exc
        self.queue.put_nowait(b"")


async def _exchange(proto: _Udp, packet: bytes, tx: int, base_timeout: float, retries: int) -> bytes:
    """Send ``packet`` and wait for the answer to transaction ``tx``; if nothing comes, send again, waiting ``base * 2**n`` after the n-th
    try (BEP 15 says 15 * 2**n seconds, at most 8 times).  Answers to other transactions are ignored."""
    assert proto.transport is not None
    for attempt in range(retries + 1):
        proto.transport.sendto(packet)
        deadline = asyncio.get_running_loop().time() + base_timeout * (2 ** attempt)
        while True:
            left = deadline - asyncio.get_running_loop().time()
            if left <= 0:
                break
            try:
                data = await asyncio.wait_for(proto.queue.get(), left)
            except asyncio.TimeoutError:
                break
            if not data:
                raise TrackerError("the tracker is not reachable: %s" % proto.error)
            if len(data) >= 8:
                action, rtx = struct.unpack(">II", data[:8])
                if rtx == tx:
                    if action == UDP_ERROR:
                        raise TrackerError("the tracker says: %s" % data[8:].decode("utf-8", "replace"))
                    return data
    raise TrackerError("the UDP tracker did not answer")


async def _udp_open(url: str):
    parts = urlsplit(url)
    if not parts.hostname or not parts.port:
        raise TrackerError("a UDP tracker URL needs a host and a port: %r" % url)
    loop = asyncio.get_running_loop()
    try:
        infos = await loop.getaddrinfo(parts.hostname, parts.port, type=socket.SOCK_DGRAM)
        transport, proto = await loop.create_datagram_endpoint(_Udp, remote_addr=infos[0][4])
    except OSError as e:
        raise TrackerError("cannot reach %s: %s" % (parts.hostname, e)) from None
    return transport, proto, infos[0][0] == socket.AF_INET6


async def _udp_connect(proto: _Udp, base_timeout: float, retries: int) -> int:
    tx = random.getrandbits(32)
    data = await _exchange(proto, struct.pack(">QII", UDP_MAGIC, UDP_CONNECT, tx), tx, base_timeout, retries)
    if len(data) < 16 or struct.unpack(">I", data[:4])[0] != UDP_CONNECT:
        raise TrackerError("bad connect answer from the UDP tracker")
    return struct.unpack(">Q", data[8:16])[0]


async def udp_announce(url: str, *, info_hash: bytes, peer_id: bytes, port: int, uploaded: int = 0, downloaded: int = 0, left: int = 0,
                       event: str = EVENT_NONE, numwant: int = 50, key: Optional[int] = None, base_timeout: float = 15.0,
                       retries: int = 4) -> AnnounceResult:
    transport, proto, v6 = await _udp_open(url)
    try:
        conn_id = await _udp_connect(proto, base_timeout, retries)
        tx = random.getrandbits(32)
        packet = struct.pack(">QII20s20sQQQIIIiH", conn_id, UDP_ANNOUNCE, tx, info_hash, peer_id, downloaded, left, uploaded, _UDP_EVENTS[event], 0,
                             key if key is not None else random.getrandbits(32), numwant, port)
        data = await _exchange(proto, packet, tx, base_timeout, retries)
        if len(data) < 20 or struct.unpack(">I", data[:4])[0] != UDP_ANNOUNCE:
            raise TrackerError("bad announce answer from the UDP tracker")
        _, _, interval, leechers, seeders = struct.unpack(">IIIII", data[:20])
        return AnnounceResult(interval=interval or 1800, complete=seeders, incomplete=leechers, peers=parse_compact_peers(data[20:], ipv6=v6))
    finally:
        transport.close()


async def udp_scrape(url: str, info_hashes: List[bytes], *, base_timeout: float = 15.0, retries: int = 4) -> Dict[bytes, ScrapeEntry]:
    if not 1 <= len(info_hashes) <= 74:
        raise TrackerError("a UDP scrape takes 1 to 74 info-hashes")
    transport, proto, _ = await _udp_open(url)
    try:
        conn_id = await _udp_connect(proto, base_timeout, retries)
        tx = random.getrandbits(32)
        data = await _exchange(proto, struct.pack(">QII", conn_id, UDP_SCRAPE, tx) + b"".join(info_hashes), tx, base_timeout, retries)
        if len(data) < 8 + 12 * len(info_hashes) or struct.unpack(">I", data[:4])[0] != UDP_SCRAPE:
            raise TrackerError("bad scrape answer from the UDP tracker")
        out = {}
        for i, h in enumerate(info_hashes):
            seeders, completed, leechers = struct.unpack(">III", data[8 + 12 * i : 20 + 12 * i])
            out[h] = ScrapeEntry(seeders, completed, leechers)
        return out
    finally:
        transport.close()


def default_ssl_context() -> Optional[ssl.SSLContext]:
    """The usual verifying context.  Python from python.org on macOS ships without root certificates: point ``SSL_CERT_FILE`` at a CA bundle
    (``/etc/ssl/cert.pem`` on a Mac) and it is used; verification is never switched off."""
    cafile = os.environ.get("SSL_CERT_FILE")
    if cafile:
        return ssl.create_default_context(cafile=cafile)
    return None
