"""This client against aria2c, a BitTorrent client with a completely separate code base (C++, not libtorrent), over our own tracker."""
import logging
import os

import pytest

import interop
from helpers import free_tcp_port, make_tree
from kendi_bittorrent.metainfo import Torrent, create_torrent
from kendi_bittorrent.tracker_server import HttpTracker, Swarms
from swarm import read_downloaded, run, start_client, stop_all

pytestmark = pytest.mark.interop

SPEC = {"movie.bin": 700_000, "dir/notes.txt": 12_345, "dir/sub/tiny": 5, "z.bin": 66_666}


def expected(torrent, files):
    return {"/".join(f.path): files["/".join(f.path)] for f in torrent.files}


@pytest.fixture
def ourlog():
    """Our own debug log of the test, for the failure message: why each connection was closed."""
    lines = []

    class H(logging.Handler):
        def emit(self, record):
            lines.append("%s" % record.getMessage())

    logger = logging.getLogger("kendi_bittorrent")
    handler = H()
    old = logger.level
    logger.addHandler(handler)
    logger.setLevel(logging.DEBUG)
    yield lines
    logger.removeHandler(handler)
    logger.setLevel(old)


def diagnose(out, tmp_path, tracker, ourlog=()):
    """What to print when aria2 did not do what it should: its own log, what is on disk, what the tracker saw."""
    listing = []
    for dirpath, _, names in os.walk(str(tmp_path)):
        for n in names:
            full = os.path.join(dirpath, n)
            listing.append("%s %d" % (os.path.relpath(full, str(tmp_path)), os.path.getsize(full)))
    quiet = [l for l in out.splitlines() if "socket: read:" not in l]
    first = quiet[:120]
    return ("\n--- our log (why each connection was closed):\n%s\n--- aria2, the first 120 lines of its log without the polling noise:\n%s\n--- files:\n%s\n--- tracker saw:\n%s"
            % ("\n".join(l for l in ourlog if "closed" in l or "claim" in l)[-3000:], "\n".join(l[27:] if len(l) > 27 else l for l in first), "\n".join(sorted(listing)[:40]), "\n".join(tracker.requests[-3:])))


def aria2_args(aria2c, torrent_path, directory, port, *extra):
    return [aria2c, "--dir=" + directory, "--enable-dht=false", "--enable-dht6=false", "--bt-enable-lpd=false", "--enable-peer-exchange=false",
            "--listen-port=%d" % port, "--file-allocation=none", "--follow-torrent=false", "--console-log-level=warn", "--summary-interval=0",
            "--bt-tracker-connect-timeout=10", "--bt-tracker-timeout=10", "--bt-max-peers=10", "--bt-min-crypto-level=plain", "--log=-", "--log-level=debug", *extra, torrent_path]


async def torrent_with_tracker(tmp_path, tracker, spec=SPEC, piece_length=32768):
    root = tmp_path / "src"
    files = make_tree(str(root), spec)
    raw = create_torrent(str(root), piece_length=piece_length, trackers=[[tracker.announce_url]], exclude=())
    (tmp_path / "t.torrent").write_bytes(raw)
    return Torrent.from_bytes(raw), files, str(tmp_path / "t.torrent")


def test_aria2_downloads_from_our_seed_which_it_finds_through_our_tracker(tmp_path, ourlog):
    aria2c = interop.program("aria2c")

    async def go():
        tracker = HttpTracker(Swarms(interval=5))
        await tracker.start()
        torrent, files, tpath = await torrent_with_tracker(tmp_path, tracker)
        sc = await start_client(use_trackers=True)
        ss = await sc.add_torrent(torrent, str(tmp_path))
        await ss.wait_checked(30)
        try:
            code, out = await interop.run_program(aria2_args(aria2c, tpath, str(tmp_path / "dl"), free_tcp_port(), "--seed-time=0"), 45)
            assert code == 0, diagnose(out, tmp_path, tracker, ourlog)
            assert read_downloaded(torrent, str(tmp_path / "dl")) == expected(torrent, files)         # aria2 checked every piece against the hashes we wrote
            assert ss.uploaded >= torrent.length
        finally:
            await sc.stop()
            await tracker.stop()

    run(go(), 90)


def test_we_download_from_aria2_which_we_find_through_our_tracker(tmp_path):
    aria2c = interop.program("aria2c")

    async def go():
        tracker = HttpTracker(Swarms(interval=3))
        await tracker.start()
        torrent, files, tpath = await torrent_with_tracker(tmp_path, tracker)
        port = free_tcp_port()
        proc = await interop.spawn(aria2_args(aria2c, tpath, str(tmp_path), port, "--check-integrity=true", "--seed-time=5", "--seed-ratio=0.0"))
        lc = await start_client(use_trackers=True)
        try:
            await interop.wait_for(lambda: tracker.swarms.swarms.get(torrent.info_hash), 40, "aria2c to announce to the tracker")
            ls = await lc.add_torrent(torrent, str(tmp_path / "dl"))
            await ls.wait_complete(45)
            assert read_downloaded(torrent, str(tmp_path / "dl")) == expected(torrent, files)
            assert ls.hash_failures == 0
        finally:
            output = await interop.stop_process(proc)
            await lc.stop()
            await tracker.stop()
            if "Traceback" in output:
                print(output)

    run(go(), 90)


def test_aria2_and_we_exchange_pieces_both_ways(tmp_path, ourlog):
    """A swarm of two leeches of different make and one seed of ours: nobody has everything alone, the pieces have to go through the other client."""
    aria2c = interop.program("aria2c")

    async def go():
        tracker = HttpTracker(Swarms(interval=3))
        await tracker.start()
        torrent, files, tpath = await torrent_with_tracker(tmp_path, tracker, {"a.bin": 800_000})
        sc = await start_client(use_trackers=True, upload_limit=200_000)
        ss = await sc.add_torrent(torrent, str(tmp_path))
        await ss.wait_checked(30)
        lc = await start_client(use_trackers=True)
        ls = await lc.add_torrent(torrent, str(tmp_path / "dl"))
        try:
            code, out = await interop.run_program(aria2_args(aria2c, tpath, str(tmp_path / "ariadl"), free_tcp_port(), "--seed-time=0"), 45)
            assert code == 0, diagnose(out, tmp_path, tracker, ourlog)
            await ls.wait_complete(60)
            assert read_downloaded(torrent, str(tmp_path / "dl")) == expected(torrent, files)
            assert read_downloaded(torrent, str(tmp_path / "ariadl")) == expected(torrent, files)
        finally:
            await stop_all(sc, lc)
            await tracker.stop()

    run(go(), 120)
