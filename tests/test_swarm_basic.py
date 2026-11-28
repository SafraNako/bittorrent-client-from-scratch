import asyncio
import os
import time

import pytest

from helpers import blob
from kendi_bittorrent import wire
from kendi_bittorrent.metainfo import Torrent, create_torrent
from kendi_bittorrent.tracker_server import HttpTracker, Swarms, UdpTracker
from swarm import make_source, read_downloaded, run, seed, start_client, stop_all


def expected(torrent, files):
    return {"/".join(f.path): files["/".join(f.path)] for f in torrent.files}


def test_one_seed_and_one_leech_over_loopback(tmp_path):
    torrent, files, root = make_source(tmp_path)

    async def go():
        sc, ss = await seed(torrent, str(tmp_path))
        lc = await start_client()
        ls = await lc.add_torrent(torrent, str(tmp_path / "dl"), peers=[("127.0.0.1", sc.port)])
        try:
            await ls.wait_complete(30)
            assert ls.state == "seeding" and ls.progress == 1.0 and ls.hash_failures == 0
            assert ss.uploaded >= torrent.length
            assert read_downloaded(torrent, str(tmp_path / "dl")) == expected(torrent, files)
        finally:
            await stop_all(lc, sc)

    run(go())


def test_single_file_torrent(tmp_path):
    src = tmp_path / "one.bin"
    data = blob(300_001, 4)
    src.write_bytes(data)
    torrent = Torrent.from_bytes(create_torrent(str(src), piece_length=32768))

    async def go():
        sc, _ = await seed(torrent, str(tmp_path))
        lc = await start_client()
        ls = await lc.add_torrent(torrent, str(tmp_path / "dl"), peers=[("127.0.0.1", sc.port)])
        try:
            await ls.wait_complete(30)
            assert (tmp_path / "dl" / "one.bin").read_bytes() == data
        finally:
            await stop_all(lc, sc)

    run(go())


def test_leeches_trade_pieces_with_each_other_through_an_http_tracker(tmp_path):
    torrent, files, root = make_source(tmp_path, {"big.bin": 500_000, "d/small": 70_000}, piece_length=16384)

    async def go():
        tracker = HttpTracker(Swarms(interval=1))
        await tracker.start()
        sc, ss = await seed(torrent, str(tmp_path), use_trackers=True, upload_limit=250_000)
        await ss.stop()                                         # (the seed session is re-added with the tracker below)
        ss = await sc.add_torrent(torrent, str(tmp_path), trackers=[[tracker.announce_url]])
        await ss.wait_checked(10)
        clients = [await start_client(use_trackers=True) for _ in range(4)]
        sessions = [await c.add_torrent(torrent, str(tmp_path / ("dl%d" % i)), trackers=[[tracker.announce_url]]) for i, c in enumerate(clients)]
        try:
            await asyncio.gather(*(s.wait_complete(60) for s in sessions))
            for i in range(4):
                assert read_downloaded(torrent, str(tmp_path / ("dl%d" % i))) == expected(torrent, files)
            traded = sum(s.uploaded for s in sessions)
            assert traded > 0.3 * torrent.length, "the leeches did not exchange pieces (traded %d)" % traded
            assert sum(s.hash_failures for s in sessions) == 0
        finally:
            await stop_all(sc, *clients)
            await tracker.stop()

    run(go(), 90)


def test_udp_tracker_swarm(tmp_path):
    torrent, files, root = make_source(tmp_path, {"f": 200_000})

    async def go():
        swarms = Swarms(interval=1)
        tracker = UdpTracker(swarms)
        await tracker.start()
        sc = await start_client(use_trackers=True)
        ss = await sc.add_torrent(torrent, str(tmp_path), trackers=[[tracker.announce_url]])
        await ss.wait_checked(10)
        lc = await start_client(use_trackers=True)
        ls = await lc.add_torrent(torrent, str(tmp_path / "dl"), trackers=[[tracker.announce_url]])
        try:
            await ls.wait_complete(30)
            assert read_downloaded(torrent, str(tmp_path / "dl")) == expected(torrent, files)
            assert swarms.announces >= 2 and ss.tracker_status[tracker.announce_url].startswith("ok")
        finally:
            await stop_all(sc, lc)
            await tracker.stop()

    run(go())


def test_the_tracker_hears_started_completed_and_stopped(tmp_path):
    torrent, files, root = make_source(tmp_path, {"f": 100_000})

    async def go():
        tracker = HttpTracker(Swarms(interval=2))
        await tracker.start()
        sc, _ = await seed(torrent, str(tmp_path))
        lc = await start_client(use_trackers=True)
        ls = await lc.add_torrent(torrent, str(tmp_path / "dl"), trackers=[[tracker.announce_url]], peers=[("127.0.0.1", sc.port)])
        try:
            await ls.wait_complete(30)
            for _ in range(100):
                if any("event=completed" in r for r in tracker.requests):
                    break
                await asyncio.sleep(0.05)
        finally:
            await stop_all(lc, sc)
            events = [r.split("event=")[1].split("&")[0].split(" ")[0] for r in tracker.requests if "event=" in r]
            await tracker.stop()
        assert events == ["started", "completed", "stopped"], tracker.requests
        stop_line = [r for r in tracker.requests if "event=stopped" in r][0]
        assert "left=0" in stop_line and "uploaded=" in stop_line

    run(go())


def test_resume_picks_up_where_the_last_run_stopped(tmp_path):
    torrent, files, root = make_source(tmp_path, {"f": 400_000, "g": 100_000})

    async def go():
        sc, ss = await seed(torrent, str(tmp_path))
        lc = await start_client()
        ls = await lc.add_torrent(torrent, str(tmp_path / "dl"), peers=[("127.0.0.1", sc.port)], piece_range=(0, 9))
        await ls.wait_complete(30)
        assert ls.state == "finished" and ls.have.count() == 10
        await lc.stop()
        first_upload = ss.uploaded
        lc2 = await start_client()
        ls2 = await lc2.add_torrent(torrent, str(tmp_path / "dl"), peers=[("127.0.0.1", sc.port)])
        try:
            await ls2.wait_complete(30)
            assert ls2.check_progress == (0, 0)                              # no re-hash: the resume file was trusted
            assert ls2.have.all() and ls2.downloaded <= torrent.length - 10 * 16384 + 16384
            assert ss.uploaded - first_upload <= torrent.length - 10 * 16384 + 16384
            assert read_downloaded(torrent, str(tmp_path / "dl")) == expected(torrent, files)
        finally:
            await stop_all(lc2, sc)

    run(go())


def test_a_changed_file_makes_the_resume_data_stale_and_the_files_are_rechecked(tmp_path):
    torrent, files, root = make_source(tmp_path, {"f": 120_000})

    async def go():
        c1 = await start_client()
        s1 = await c1.add_torrent(torrent, str(tmp_path))                      # the source folder itself: complete
        await s1.wait_checked(10)
        assert s1.is_complete and s1.check_progress[1] > 0                     # first time: a full check
        await c1.stop()
        c2 = await start_client()
        s2 = await c2.add_torrent(torrent, str(tmp_path))
        await s2.wait_checked(10)
        assert s2.check_progress == (0, 0)                                      # second time: the resume data
        await c2.stop()
        path = os.path.join(str(tmp_path), "src", "f")
        with open(path, "r+b") as fh:                                           # damage one byte of piece 2
            fh.seek(2 * 16384 + 5)
            fh.write(b"\xff" if files["f"][2 * 16384 + 5] != 0xFF else b"\x00")
        c3 = await start_client()
        s3 = await c3.add_torrent(torrent, str(tmp_path))
        await s3.wait_checked(10)
        try:
            assert s3.check_progress[1] > 0 and not s3.have.has(2) and s3.have.count() == torrent.num_pieces - 1 and s3.state == "downloading"
        finally:
            await c3.stop()

    run(go())


def test_the_download_is_throttled_by_the_rate_limit(tmp_path):
    torrent, files, root = make_source(tmp_path, {"f": 400_000})

    async def go():
        sc, _ = await seed(torrent, str(tmp_path))
        lc = await start_client(download_limit=100_000)
        t0 = time.monotonic()
        ls = await lc.add_torrent(torrent, str(tmp_path / "dl"), peers=[("127.0.0.1", sc.port)])
        try:
            await ls.wait_complete(60)
            el = time.monotonic() - t0
            assert 2.0 < el < 12, el                    # 400 kB at 100 kB/s with a 100 kB burst: about 3 s
        finally:
            await stop_all(lc, sc)

    run(go(), 90)


def test_a_dying_seed_does_not_stop_the_download(tmp_path):
    torrent, files, root = make_source(tmp_path, {"f": 600_000})

    async def go():
        a, _ = await seed(torrent, str(tmp_path), upload_limit=150_000)
        b, _ = await seed(torrent, str(tmp_path), upload_limit=150_000)
        lc = await start_client()
        ls = await lc.add_torrent(torrent, str(tmp_path / "dl"), peers=[("127.0.0.1", a.port), ("127.0.0.1", b.port)])
        try:
            while ls.progress < 0.2:
                await asyncio.sleep(0.05)
            await a.stop()
            await ls.wait_complete(60)
            assert read_downloaded(torrent, str(tmp_path / "dl")) == expected(torrent, files)
        finally:
            await stop_all(lc, b)

    run(go(), 90)


@pytest.mark.parametrize("seed_fast, leech_fast, seed_ext, leech_ext", [(True, True, True, True), (False, True, True, True), (True, False, True, True),
                                                                         (False, False, False, False), (True, True, False, True), (True, True, True, False)])
def test_every_combination_of_fast_and_extensions_works(tmp_path, seed_fast, leech_fast, seed_ext, leech_ext):
    torrent, files, root = make_source(tmp_path, {"f": 150_000, "d/g": 33_333})

    async def go():
        sc, _ = await seed(torrent, str(tmp_path), enable_fast=seed_fast, enable_extensions=seed_ext)
        lc = await start_client(enable_fast=leech_fast, enable_extensions=leech_ext)
        ls = await lc.add_torrent(torrent, str(tmp_path / "dl"), peers=[("127.0.0.1", sc.port)])
        try:
            await ls.wait_complete(30)
            assert read_downloaded(torrent, str(tmp_path / "dl")) == expected(torrent, files)
            peer = ls.peers[0] if ls.peers else None
            if peer is not None:
                assert peer.fast == (seed_fast and leech_fast) and peer.extensions == (seed_ext and leech_ext)
        finally:
            await stop_all(lc, sc)

    run(go())


def test_a_choked_peer_can_still_fetch_its_allowed_fast_pieces_and_nothing_else(tmp_path):
    torrent, files, root = make_source(tmp_path, {"f": 400_000})

    async def go():
        sc, _ = await seed(torrent, str(tmp_path), upload_slots=0, allowed_fast=5)         # a seed that never unchokes anybody
        lc = await start_client()
        ls = await lc.add_torrent(torrent, str(tmp_path / "dl"), peers=[("127.0.0.1", sc.port)])
        try:
            allowed = set(wire.allowed_fast_set(torrent.info_hash, "127.0.0.1", torrent.num_pieces, 5))
            for _ in range(200):
                if ls.have is not None and set(ls.have) >= allowed:
                    break
                await asyncio.sleep(0.05)
            await asyncio.sleep(1.0)                      # time to (wrongly) get more
            assert set(ls.have) == allowed, (sorted(ls.have), sorted(allowed))
            assert ls.peers and ls.peers[0].peer_choking and not ls.is_complete
        finally:
            await stop_all(lc, sc)

    run(go())


def test_only_the_selected_files_and_pieces_are_downloaded(tmp_path):
    torrent, files, root = make_source(tmp_path, {"a": 100_000, "b": 100_000, "c": 100_000})
    idx = {f.path[-1]: i for i, f in enumerate(torrent.files)}

    async def go():
        sc, _ = await seed(torrent, str(tmp_path))
        lc = await start_client()
        ls = await lc.add_torrent(torrent, str(tmp_path / "dl"), peers=[("127.0.0.1", sc.port)], wanted_files=[idx["b"]])
        try:
            await ls.wait_complete(30)
            have = set(ls.have)
            assert have == set(torrent.pieces_of_file(idx["b"])) and ls.state == "finished" and not ls.have.all()
            f = torrent.files[idx["b"]]
            with open(os.path.join(str(tmp_path / "dl"), "src", "b"), "rb") as fh:
                assert fh.read() == files["b"] and len(files["b"]) == f.length
        finally:
            await stop_all(lc, sc)

    run(go())


def test_one_client_serves_two_torrents_on_one_port(tmp_path):
    t1, f1, _ = make_source(tmp_path, {"x": 90_000}, name="one")
    t2, f2, _ = make_source(tmp_path, {"y": 70_000, "z": 5}, name="two")

    async def go():
        sc = await start_client()
        s1 = await sc.add_torrent(t1, str(tmp_path))
        s2 = await sc.add_torrent(t2, str(tmp_path))
        await s1.wait_checked(10)
        await s2.wait_checked(10)
        lc = await start_client()
        l1 = await lc.add_torrent(t1, str(tmp_path / "d1"), peers=[("127.0.0.1", sc.port)])
        l2 = await lc.add_torrent(t2, str(tmp_path / "d2"), peers=[("127.0.0.1", sc.port)])
        try:
            await asyncio.gather(l1.wait_complete(30), l2.wait_complete(30))
            assert read_downloaded(t1, str(tmp_path / "d1")) == expected(t1, f1) and read_downloaded(t2, str(tmp_path / "d2")) == expected(t2, f2)
        finally:
            await stop_all(lc, sc)

    run(go())


def test_peer_exchange_introduces_peers_that_never_heard_of_each_other(tmp_path):
    torrent, files, root = make_source(tmp_path, {"f": 250_000})

    async def go():
        sc, _ = await seed(torrent, str(tmp_path), upload_limit=40_000)      # slow, so that B is still downloading when PEX has done its work
        ac = await start_client()
        a = await ac.add_torrent(torrent, str(tmp_path / "a"), peers=[("127.0.0.1", sc.port)])
        bc = await start_client()
        b = await bc.add_torrent(torrent, str(tmp_path / "b"), peers=[("127.0.0.1", ac.port)])      # B only knows A
        try:
            for _ in range(200):
                if any(p.peer_id == sc.peer_id for p in b.peers):          # (the connection may have been opened by either side)
                    break
                await asyncio.sleep(0.05)
            assert any(p.peer_id == sc.peer_id for p in b.peers), "B never found the seed through A"
            await asyncio.gather(a.wait_complete(60), b.wait_complete(60))
        finally:
            await stop_all(ac, bc, sc)

    run(go(), 90)


def test_a_leech_only_client_never_uploads(tmp_path):
    torrent, files, root = make_source(tmp_path, {"f": 120_000})

    async def go():
        sc, ss = await seed(torrent, str(tmp_path))
        lc = await start_client(enable_upload=False)
        ls = await lc.add_torrent(torrent, str(tmp_path / "dl"), peers=[("127.0.0.1", sc.port)])
        mc = await start_client()
        ms = await mc.add_torrent(torrent, str(tmp_path / "m"), peers=[("127.0.0.1", lc.port)])      # asks the leech-only client
        try:
            await ls.wait_complete(30)
            await asyncio.sleep(1.0)
            assert ls.uploaded == 0 and not ms.is_complete
        finally:
            await stop_all(lc, mc, sc)

    run(go())
