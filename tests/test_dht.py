import asyncio
import os
import random
import socket
import struct

import pytest

from kendi_bittorrent.bencode import decode, encode
from kendi_bittorrent.dht import Dht, DhtError, distance, pack_nodes, parse_nodes
from swarm import make_source, read_downloaded, run, seed, start_client, stop_all


class SimNode(asyncio.DatagramProtocol):
    """A DHT node in a test network: answers get_peers with the peers it stores, or with the 8 nodes it knows that are closest to the hash."""

    def __init__(self, node_id):
        self.id = node_id
        self.table = []                    # [(id, (host, port))] the nodes it knows
        self.store = {}                    # info_hash -> [(host, port)]
        self.mode = "ok"                   # ok | silent | garbage | error | wrongtx
        self.queries = []
        self.addr = None
        self.transport = None

    async def start(self):
        loop = asyncio.get_running_loop()
        self.transport, _ = await loop.create_datagram_endpoint(lambda: self, local_addr=("127.0.0.1", 0))
        self.addr = ("127.0.0.1", self.transport.get_extra_info("sockname")[1])

    def datagram_received(self, data, addr):
        msg = decode(data)
        self.queries.append(msg)
        if self.mode == "silent":
            return
        tx = msg[b"t"]
        if self.mode == "garbage":
            self.transport.sendto(b"\xff\x00 not bencoded", addr)
            return
        if self.mode == "error":
            self.transport.sendto(encode({"t": tx, "y": "e", "e": [201, "A Generic Error Ocurred"]}), addr)
            return
        if self.mode == "wrongtx":
            self.transport.sendto(encode({"t": b"zz", "y": "r", "r": {"id": self.id}}), addr)
            return
        a = msg[b"a"]
        r = {"id": self.id, "token": b"tok"}
        target = a.get(b"info_hash", a.get(b"target"))
        if msg[b"q"] == b"get_peers" and target in self.store:
            r["values"] = [socket.inet_aton(h) + struct.pack(">H", p) for h, p in self.store[target]]
        else:
            closest = sorted(self.table, key=lambda n: distance(n[0], target))[:8]
            r["nodes"] = pack_nodes(closest)
        self.transport.sendto(encode({"t": tx, "y": "r", "r": r}), addr)


async def network(n=60, knows=14, seed_=1):
    rng = random.Random(seed_)
    nodes = [SimNode(rng.randbytes(20)) for _ in range(n)]
    for node in nodes:
        await node.start()
    for node in nodes:
        node.table = [(o.id, o.addr) for o in rng.sample([o for o in nodes if o is not node], knows)]
    return nodes


def place(nodes, info_hash, peers):
    for node in sorted(nodes, key=lambda n: distance(n.id, info_hash))[:8]:   # as announce_peer would
        node.store[info_hash] = list(peers)


def test_compact_nodes_and_distance():
    nodes = [(bytes([i]) * 20, ("10.0.0.%d" % i, 6000 + i)) for i in range(1, 5)]
    assert parse_nodes(pack_nodes(nodes)) == nodes and len(pack_nodes(nodes)) == 26 * 4
    assert parse_nodes(pack_nodes(nodes) + b"junk") == nodes and parse_nodes(b"") == []
    assert parse_nodes(b"\x01" * 20 + bytes([1, 2, 3, 4]) + b"\x00\x00") == []             # port 0 is not a node
    assert distance(b"\x00" * 20, b"\xff" * 20) == (1 << 160) - 1 and distance(b"\x05" * 20, b"\x05" * 20) == 0


def test_a_lookup_converges_on_the_peers_stored_near_the_hash():
    async def go():
        nodes = await network()
        ih = os.urandom(20)
        peers = [("10.1.0.%d" % i, 6881 + i) for i in range(5)]
        place(nodes, ih, peers)
        dht = Dht(bootstrap=[nodes[0].addr], allow_local=True, timeout=1.0)
        await dht.start()
        try:
            batches = []
            found = await dht.get_peers(ih, deadline=10, on_peers=batches.append)
            assert sorted(found) == sorted(peers) and sorted(p for b in batches for p in b) == sorted(peers)
            assert dht.queries_sent < len(nodes) * 0.8, dht.queries_sent                    # iterative: not a flood of all nodes
            q = nodes[0].queries[0]
            assert q[b"q"] == b"get_peers" and q[b"ro"] == 1 and q[b"y"] == b"q" and len(q[b"a"][b"id"]) == 20 and q[b"a"][b"info_hash"] == ih and len(q[b"t"]) == 2
        finally:
            await dht.stop()
            for n in nodes:
                n.transport.close()

    run(go())


def test_a_lookup_works_from_any_starting_node_and_for_many_hashes():
    async def go():
        nodes = await network(n=80, knows=12, seed_=5)
        rng = random.Random(8)
        dht = None
        try:
            for trial in range(8):
                ih = rng.randbytes(20)
                peers = [("10.2.%d.%d" % (trial, i), 7000 + i) for i in range(3)]
                place(nodes, ih, peers)
                dht = Dht(bootstrap=[rng.choice(nodes).addr], allow_local=True, timeout=1.0)
                await dht.start()
                assert sorted(await dht.get_peers(ih, deadline=10)) == sorted(peers), trial
                await dht.stop()
                dht = None
        finally:
            if dht:
                await dht.stop()
            for n in nodes:
                n.transport.close()

    run(go(), 90)


def test_dead_and_lying_nodes_do_not_stop_the_lookup():
    async def go():
        nodes = await network(n=40, knows=12, seed_=3)
        ih = os.urandom(20)
        peers = [("10.3.0.1", 6881)]
        place(nodes, ih, peers)
        closest = sorted(nodes, key=lambda n: distance(n.id, ih))
        victims = [n for n in closest[8:] if n is not nodes[0]][:12]                        # nodes that are not the ones holding the peers
        for i, n in enumerate(victims):
            n.mode = ("silent", "garbage", "error", "wrongtx")[i % 4]
        dht = Dht(bootstrap=[nodes[0].addr], allow_local=True, timeout=0.4)
        await dht.start()
        try:
            assert await dht.get_peers(ih, deadline=20) == peers
        finally:
            await dht.stop()
            for n in nodes:
                n.transport.close()

    run(go())


def test_private_addresses_from_the_network_are_ignored_unless_allowed():
    async def go():
        nodes = await network(n=20, knows=10, seed_=2)
        ih = os.urandom(20)
        place(nodes, ih, [("192.168.1.9", 6881), ("8.8.4.4", 6881)])
        try:
            strict = Dht(bootstrap=[nodes[0].addr], allow_local=False, timeout=0.5)
            await strict.start()
            assert nodes[0].addr[0] == "127.0.0.1"
            res = await strict.get_peers(ih, deadline=5)
            await strict.stop()
            assert ("192.168.1.9", 6881) not in res                                           # a private peer is not a peer
            assert strict.queries_sent == 1                                                   # and 127.0.0.1 nodes were not followed
            lax = Dht(bootstrap=[nodes[0].addr], allow_local=True, timeout=0.5)
            await lax.start()
            res = await lax.get_peers(ih, deadline=10)
            await lax.stop()
            assert ("192.168.1.9", 6881) in res and ("8.8.4.4", 6881) in res
        finally:
            for n in nodes:
                n.transport.close()

    run(go())


def test_the_query_budget_and_the_deadline_are_respected():
    async def go():
        nodes = await network(n=60, knows=14, seed_=4)
        ih = os.urandom(20)
        try:
            dht = Dht(bootstrap=[nodes[0].addr], allow_local=True, timeout=0.5, max_queries=5)
            await dht.start()
            await dht.get_peers(ih, deadline=10)
            assert dht.queries_sent <= 5 + 3                                                 # a batch may finish what it started
            await dht.stop()
            for n in nodes:
                n.mode = "silent"
            dht = Dht(bootstrap=[nodes[0].addr], allow_local=True, timeout=5.0)
            await dht.start()
            loop = asyncio.get_running_loop()
            t0 = loop.time()
            assert await dht.get_peers(ih, deadline=0.6) == []
            assert loop.time() - t0 < 3
            await dht.stop()
        finally:
            for n in nodes:
                n.transport.close()

    run(go())


def test_a_query_without_a_socket_or_an_answer_is_a_dht_error():
    async def go():
        dht = Dht(bootstrap=[], timeout=0.2)
        with pytest.raises(DhtError):
            await dht.query(("127.0.0.1", 9), b"ping", {})
        await dht.start()
        with pytest.raises(DhtError, match="no answer"):
            await dht.query(("127.0.0.1", 9), b"ping", {})
        assert await dht.get_peers(os.urandom(20), deadline=1) == []                         # no bootstrap nodes: nothing to ask
        await dht.stop()

    run(go())


def test_a_client_finds_its_peers_through_the_dht_alone(tmp_path):
    torrent, files, root = make_source(tmp_path, {"f": 150_000})

    async def go():
        nodes = await network(n=30, knows=10, seed_=6)
        sc, _ = await seed(torrent, str(tmp_path))
        place(nodes, torrent.info_hash, [("127.0.0.1", sc.port)])
        lc = await start_client(enable_dht=True, dht_bootstrap=[nodes[0].addr], dht_allow_local=True)
        ls = await lc.add_torrent(torrent, str(tmp_path / "dl"))                           # no tracker, no peer hint: only the DHT
        try:
            await ls.wait_complete(30)
            assert read_downloaded(torrent, str(tmp_path / "dl")) == {"/".join(f.path): files["/".join(f.path)] for f in torrent.files}
        finally:
            await stop_all(lc, sc)
            for n in nodes:
                n.transport.close()

    run(go(), 60)


def test_a_private_torrent_never_asks_the_dht(tmp_path):
    torrent, files, root = make_source(tmp_path, {"f": 50_000}, private=True)

    async def go():
        nodes = await network(n=10, knows=5, seed_=7)
        lc = await start_client(enable_dht=True, dht_bootstrap=[nodes[0].addr], dht_allow_local=True)
        ls = await lc.add_torrent(torrent, str(tmp_path / "dl"))
        try:
            await asyncio.sleep(1.0)
            assert ls.private and all(len(n.queries) == 0 for n in nodes)
        finally:
            await lc.stop()
            for n in nodes:
                n.transport.close()

    run(go())
