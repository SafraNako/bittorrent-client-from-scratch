import asyncio
import socket
import struct

import pytest

from kendi_bittorrent import tracker as T
from kendi_bittorrent.bencode import encode
from kendi_bittorrent.tracker_server import HttpTracker, Swarms, UdpTracker

IH = bytes(range(20))
IH2 = bytes(range(100, 120))


def pid(n):
    return b"-KB0100-" + b"%012d" % n


def run(coro):
    return asyncio.run(coro)


async def with_http(fn, **kw):
    sw = Swarms(**kw)
    http = HttpTracker(sw)
    await http.start()
    try:
        return await fn(http, sw)
    finally:
        await http.stop()


async def with_udp(fn, drop_first=0, **kw):
    sw = Swarms(**kw)
    udp = UdpTracker(sw, drop_first=drop_first)
    await udp.start()
    try:
        return await fn(udp, sw)
    finally:
        await udp.stop()


# ------------------------------------------------------------------------------------------------------------------ HTTP


def test_http_announce_gives_peers_and_remembers_us():
    async def body(http, sw):
        a = await T.announce(http.announce_url, info_hash=IH, peer_id=pid(1), port=6001, left=100, event="started")
        assert a.peers == [] and a.interval == 60 and (a.complete, a.incomplete) == (0, 1) and a.min_interval == 30
        b = await T.announce(http.announce_url, info_hash=IH, peer_id=pid(2), port=6002, left=0, event="started")
        assert b.peers == [("127.0.0.1", 6001)] and (b.complete, b.incomplete) == (1, 1)
        c = await T.announce(http.announce_url, info_hash=IH, peer_id=pid(1), port=6001, left=100)
        assert c.peers == [("127.0.0.1", 6002)]                              # not itself
        d = await T.announce(http.announce_url, info_hash=IH2, peer_id=pid(3), port=6003, left=1)
        assert d.peers == []                                                 # another torrent, another swarm
        await T.announce(http.announce_url, info_hash=IH, peer_id=pid(2), port=6002, event="stopped")
        e = await T.announce(http.announce_url, info_hash=IH, peer_id=pid(1), port=6001, left=100)
        assert e.peers == []

    run(with_http(body))


def test_http_request_is_exactly_what_bep_3_describes():
    async def body(http, sw):
        ih = bytes([0x00, 0xFF, 0x20, 0x25, 0x41, 0x7E, 0x2D, 0x2E, 0x5F, 0x7B] + [0x61] * 10)
        await T.announce(http.announce_url, info_hash=ih, peer_id=pid(7), port=51413, uploaded=11, downloaded=22, left=33, event="completed",
                         numwant=77, key=0xABCDEF, tracker_id=b"tid")
        line = http.requests[-1]
        assert line.startswith("GET /announce?info_hash=%00%FF%20%25A~-._%7Baaaaaaaaaa&peer_id=-KB0100-000000000007&port=51413&uploaded=11&downloaded=22&left=33&compact=1&numwant=77&event=completed&key=abcdef&trackerid=tid ")

    run(with_http(body))


def test_http_errors_become_trackererror():
    async def body(http, sw):
        sw2 = Swarms(allowed={IH2})
        http.swarms = sw2
        with pytest.raises(T.TrackerError, match="not tracked"):
            await T.announce(http.announce_url, info_hash=IH, peer_id=pid(1), port=1)
        with pytest.raises(T.TrackerError, match="not found"):                # a bencoded failure reason in a 404 body is understood
            await T.announce(http.announce_url.replace("announce", "nothing"), info_hash=IH2, peer_id=pid(1), port=1)

    run(with_http(body))
    with pytest.raises(T.TrackerError, match="cannot reach"):
        run(T.announce("http://127.0.0.1:1/announce", info_hash=IH, peer_id=pid(1), port=1, timeout=2))
    with pytest.raises(T.TrackerError, match="unsupported"):
        run(T.announce("ftp://x/announce", info_hash=IH, peer_id=pid(1), port=1))


def test_a_server_that_answers_with_html_and_an_error_status():
    async def go():
        async def handler(reader, writer):
            await reader.readuntil(b"\r\n\r\n")
            writer.write(b"HTTP/1.1 500 Internal Server Error\r\nContent-Length: 12\r\nConnection: close\r\n\r\n<html></html>")
            await writer.drain()
            writer.close()

        server = await asyncio.start_server(handler, "127.0.0.1", 0)
        port = server.sockets[0].getsockname()[1]
        try:
            with pytest.raises(T.TrackerError, match="HTTP 500"):
                await T.announce("http://127.0.0.1:%d/announce" % port, info_hash=IH, peer_id=pid(1), port=1, timeout=3)
        finally:
            server.close()
            await server.wait_closed()

    run(go())


def test_parsing_of_http_answers():
    ok = T.parse_http_announce(encode({"interval": 900, "min interval": 300, "complete": 5, "incomplete": 7, "tracker id": b"xyz", "warning message": "slow down",
                                       "peers": bytes([1, 2, 3, 4, 0x1A, 0xE1, 5, 6, 7, 8, 0, 80]), "peers6": socket.inet_pton(socket.AF_INET6, "2001:db8::1") + b"\x1a\xe1"}))
    assert ok.interval == 900 and ok.min_interval == 300 and (ok.complete, ok.incomplete) == (5, 7) and ok.tracker_id == b"xyz" and ok.warning == "slow down"
    assert ok.peers == [("1.2.3.4", 6881), ("5.6.7.8", 80), ("2001:db8::1", 6881)]
    old = T.parse_http_announce(encode({"interval": 1, "peers": [{"ip": "9.9.9.9", "port": 99, "peer id": b"x" * 20}, {"ip": "1.1.1.1", "port": 0}, {"port": 5}, 7]}))
    assert old.peers == [("9.9.9.9", 99)]
    assert T.parse_http_announce(b"de").interval == 1800 and T.parse_http_announce(encode({"interval": -5})).interval == 1800
    with pytest.raises(T.TrackerError, match="overloaded"):
        T.parse_http_announce(encode({"failure reason": "overloaded"}))
    for bad in (b"", b"<html>", b"i5e", b"d1:a"):
        with pytest.raises(T.TrackerError):
            T.parse_http_announce(bad)


def test_scrape_over_http_and_the_url_rule():
    async def body(http, sw):
        await T.announce(http.announce_url, info_hash=IH, peer_id=pid(1), port=1, left=0, event="started")
        await T.announce(http.announce_url, info_hash=IH, peer_id=pid(2), port=2, left=5, event="started")
        await T.announce(http.announce_url, info_hash=IH, peer_id=pid(2), port=2, left=0, event="completed")
        r = await T.scrape(http.announce_url, [IH, IH2])
        assert r[IH] == T.ScrapeEntry(complete=2, downloaded=1, incomplete=0) and r[IH2] == T.ScrapeEntry()

    run(with_http(body))
    assert T.scrape_url("http://t/announce") == "http://t/scrape"
    assert T.scrape_url("http://t/x/announce.php?k=1") == "http://t/x/scrape.php?k=1"
    with pytest.raises(T.TrackerError):
        T.scrape_url("http://t/tracker")


# ------------------------------------------------------------------------------------------------------------------ UDP


def test_udp_announce_and_scrape():
    async def body(udp, sw):
        a = await T.announce(udp.announce_url, info_hash=IH, peer_id=pid(1), port=7001, left=10, event="started", numwant=10)
        assert a.peers == [] and a.interval == 60 and (a.complete, a.incomplete) == (0, 1)
        b = await T.announce(udp.announce_url, info_hash=IH, peer_id=pid(2), port=7002, left=0, event="started")
        assert b.peers == [("127.0.0.1", 7001)] and (b.complete, b.incomplete) == (1, 1)
        s = await T.scrape(udp.announce_url, [IH, IH2])
        assert s[IH] == T.ScrapeEntry(1, 0, 1) and s[IH2] == T.ScrapeEntry()
        await T.announce(udp.announce_url, info_hash=IH, peer_id=pid(1), port=7001, event="stopped")
        assert (await T.scrape(udp.announce_url, [IH]))[IH].incomplete == 0

    run(with_udp(body))


class _Raw(asyncio.DatagramProtocol):
    """A bare UDP client for the tests that must see the exact bytes (loop.sock_sendto needs Python 3.11; this works on 3.9)."""

    def __init__(self):
        self.queue = asyncio.Queue()

    def datagram_received(self, data, addr):
        self.queue.put_nowait(data)

    async def ask(self, transport, packet, port):
        transport.sendto(packet, ("127.0.0.1", port))
        return await asyncio.wait_for(self.queue.get(), 2)


def test_udp_packets_have_the_exact_layout_of_bep_15():
    async def body(udp, sw):
        transport, raw = await asyncio.get_running_loop().create_datagram_endpoint(_Raw, local_addr=("127.0.0.1", 0))
        try:
            # connect: 16 bytes, magic 0x41727101980, action 0
            data = await raw.ask(transport, struct.pack(">QII", 0x41727101980, 0, 1234), udp.port)
            action, tx, cid = struct.unpack(">IIQ", data)
            assert (action, tx, len(data)) == (0, 1234, 16)
            # announce: 98 bytes
            pkt = struct.pack(">QII20s20sQQQIIIiH", cid, 1, 55, IH, pid(9), 1, 2, 3, 2, 0, 77, -1, 6881)
            assert len(pkt) == 98
            data = await raw.ask(transport, pkt, udp.port)
            action, tx, interval, leechers, seeders = struct.unpack(">IIIII", data[:20])
            assert (action, tx, interval, leechers, seeders, len(data)) == (1, 55, 60, 1, 0, 20)
            # a wrong connection id is an error packet (action 3) with the same transaction id
            data = await raw.ask(transport, struct.pack(">QII", cid ^ 1, 1, 56) + pkt[16:], udp.port)
            assert struct.unpack(">II", data[:8]) == (3, 56) and b"connection id" in data[8:]
        finally:
            transport.close()

    run(with_udp(body))


def test_udp_client_retransmits_when_packets_are_lost():
    async def body(udp, sw):
        a = await T.announce(udp.announce_url, info_hash=IH, peer_id=pid(1), port=7001, udp_base_timeout=0.15, udp_retries=5)
        assert a.interval == 60
        assert udp.received >= 3                       # 2 dropped + the connect that got through + the announce

    run(with_udp(body, drop_first=2))


def test_udp_client_gives_up_and_reports_errors():
    async def body(udp, sw):
        with pytest.raises(T.TrackerError, match="did not answer"):
            await T.announce(udp.announce_url, info_hash=IH, peer_id=pid(1), port=7001, udp_base_timeout=0.05, udp_retries=1)

    run(with_udp(body, drop_first=10 ** 6))

    async def refused(udp, sw):
        sw.allowed = {IH2}
        with pytest.raises(T.TrackerError, match="not tracked"):
            await T.announce(udp.announce_url, info_hash=IH, peer_id=pid(1), port=7001, udp_base_timeout=0.2)

    run(with_udp(refused))
    with pytest.raises(T.TrackerError):
        run(T.announce("udp://127.0.0.1/announce", info_hash=IH, peer_id=pid(1), port=1))             # no port
    with pytest.raises(T.TrackerError):
        run(T.udp_scrape("udp://127.0.0.1:1/x", []))


# ------------------------------------------------------------------------------------------------------------------ the registry


def test_swarms_count_expire_and_limit():
    t = [0.0]
    sw = Swarms(interval=10, clock=lambda: t[0])
    for i in range(1, 6):
        sw.announce(IH, pid(i), "10.0.0.%d" % i, 1000 + i, 0 if i <= 2 else 5, "started", 50)
    seeds, leech, peers = sw.announce(IH, pid(9), "10.0.0.9", 1009, 5, "started", 3)
    assert (seeds, leech) == (2, 4) and len(peers) == 3 and ("10.0.0.9", 1009) not in peers
    assert sw.announce(IH, pid(9), "10.0.0.9", 1009, 5, "", 0)[2] == []
    assert sw.scrape(IH) == (2, 0, 4)
    t[0] = 15
    sw.announce(IH, pid(1), "10.0.0.1", 1001, 0, "", 50)               # peer 1 speaks up again
    t[0] = 25                                                           # everyone else has been silent for more than 2 intervals
    assert sw.scrape(IH) == (1, 0, 0)
    sw.announce(IH, pid(1), "10.0.0.1", 1001, 0, "completed", 50)
    assert sw.completed.get(IH, 0) == 0                                  # it was a seed already: not a new completion
    sw.announce(IH, pid(5), "10.0.0.5", 1005, 7, "started", 50)
    sw.announce(IH, pid(5), "10.0.0.5", 1005, 0, "completed", 50)
    assert sw.completed[IH] == 1
