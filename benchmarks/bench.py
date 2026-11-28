"""How fast is it?  Four numbers: bencode, hashing a torrent, the piece picker, and a transfer over the loopback interface (client to client,
in one process, real sockets).  ``python3 benchmarks/bench.py``; the best of a few runs; nothing is written outside a temporary folder."""
import asyncio
import hashlib
import os
import random
import sys
import tempfile
import time

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "tests"))

from kendi_bittorrent.bencode import decode, encode                    # noqa: E402
from kendi_bittorrent.bitfield import Bitfield                          # noqa: E402
from kendi_bittorrent.metainfo import Torrent, create_torrent           # noqa: E402
from kendi_bittorrent.picker import Picker                              # noqa: E402
from kendi_bittorrent.session import Client, Settings                   # noqa: E402


def best(fn, runs=5):
    out = None
    t = float("inf")
    for _ in range(runs):
        t0 = time.perf_counter()
        out = fn()
        t = min(t, time.perf_counter() - t0)
    return t, out


def bench_bencode():
    """The metadata of a big torrent: 12,000 pieces (the Ubuntu server ISO has 11,169), and a torrent of 5,000 files, which is all small structures."""
    info = {"name": "x", "piece length": 262144, "length": 12000 * 262144, "pieces": os.urandom(20 * 12000)}
    big = encode({"announce": "http://t/announce", "info": info})
    many = encode({"announce": "http://t/announce", "info": {"name": "x", "piece length": 16384, "pieces": os.urandom(20 * 50),
                                                             "files": [{"length": i, "path": ["dir%d" % (i % 50), "file-%05d.bin" % i]} for i in range(5000)]}})
    d1, _ = best(lambda: decode(big))
    d2, v = best(lambda: decode(many))
    e2, _ = best(lambda: encode(v))
    return "bencode: a %d kB torrent of 12,000 pieces decodes in %.2f ms; one of 5,000 files (%d kB) decodes in %.1f ms and encodes in %.1f ms" % (
        len(big) // 1000, d1 * 1000, len(many) // 1000, d2 * 1000, e2 * 1000)


def bench_hashing(tmp):
    path = os.path.join(tmp, "big.bin")
    with open(path, "wb") as fh:
        fh.write(os.urandom(64 * 1024 * 1024))
    t, _ = best(lambda: create_torrent(path, piece_length=1 << 20), runs=3)
    raw, _ = best(lambda: hashlib.sha1(open(path, "rb").read()).digest(), runs=3)
    return "making a .torrent of 64 MiB: %.0f MiB/s (a bare SHA-1 of the same file: %.0f MiB/s)" % (64 / t, 64 / raw)


def bench_picker():
    n = 11169                                              # the Ubuntu ISO
    rng = random.Random(1)
    peers = []
    for _ in range(50):
        b = Bitfield(n)
        for i in range(n):
            if rng.random() < 0.8:
                b.set(i)
        peers.append(b)

    def run():
        pk = Picker(n, lambda i: 262144, rng=random.Random(2))
        for b in peers:
            pk.peer_bitfield(b)
        picks = 0
        for round_ in range(2000):
            blocks = pk.pick(round_ % 50, peers[round_ % 50], 8)
            picks += len(blocks)
        return picks

    t, picks = best(run, runs=3)
    return "piece picker, %d pieces and 50 peers: %.0f block picks/s" % (n, picks / t)


async def transfer(tmp, size_mib):
    from helpers import blob
    src = os.path.join(tmp, "payload")
    os.makedirs(src, exist_ok=True)
    with open(os.path.join(src, "file.bin"), "wb") as fh:
        for i in range(size_mib):
            fh.write(blob(1 << 20, i))
    torrent = Torrent.from_bytes(create_torrent(src, piece_length=1 << 18))
    kw = dict(listen_host="127.0.0.1", use_trackers=False, enable_dht=False, rechoke_interval=1.0, connect_interval=0.05)
    seed_c, leech_c = Client(Settings(**kw)), Client(Settings(**kw))
    await seed_c.start()
    await leech_c.start()
    try:
        ss = await seed_c.add_torrent(torrent, tmp)
        await ss.wait_checked(60)
        t0 = time.perf_counter()
        ls = await leech_c.add_torrent(torrent, os.path.join(tmp, "dl"), peers=[("127.0.0.1", seed_c.port)])
        await ls.wait_complete(300)
        return size_mib / (time.perf_counter() - t0)
    finally:
        await leech_c.stop()
        await seed_c.stop()


def main():
    print("python %s on %s" % (sys.version.split()[0], sys.platform))
    print(bench_bencode())
    print(bench_picker())
    with tempfile.TemporaryDirectory() as tmp:
        print(bench_hashing(tmp))
    rates = []
    for _ in range(3):                                      # a fresh folder each time: a second run in the same one would find the files done
        with tempfile.TemporaryDirectory() as tmp:
            rates.append(asyncio.run(transfer(tmp, 48)))
    rate = max(rates)
    print("a 48 MiB torrent from one client to another over loopback: %.0f MiB/s (%.0f Mbit/s)" % (rate, rate * 8.388608))


if __name__ == "__main__":
    main()
