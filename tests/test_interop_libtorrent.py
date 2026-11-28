"""This client against libtorrent, the reference implementation behind qBittorrent and Deluge.  Nothing here is mocked: libtorrent is a
real BitTorrent client in this process, talking over real loopback sockets to ours, and judging our torrents, our wire protocol, our
metadata exchange and our tracker with code that was not written by the same person."""
import asyncio
import os

import pytest

import interop
from helpers import SMALL_TREE, free_tcp_port, make_tree
from kendi_bittorrent.metainfo import Torrent, build_magnet, create_torrent
from kendi_bittorrent.tracker_server import HttpTracker, Swarms, UdpTracker
from swarm import make_source, read_downloaded, run, seed, start_client, stop_all

pytestmark = pytest.mark.interop

TREES = [
    ("single", {"only.bin": 100_001}),
    ("small", SMALL_TREE),
    ("many", {"d%d/f%d" % (i % 3, i): 1000 * i + 7 for i in range(1, 12)}),
    ("unicode", {"çay/şeker ğ.txt": 5000, "日本語.bin": 33_333}),
]


def expected(torrent, files):
    return {"/".join(f.path): files["/".join(f.path)] for f in torrent.files}


def lt_files(lt, ti):
    fs = ti.files()
    out = []
    for i in range(fs.num_files()):
        pad = bool(fs.file_flags(i) & lt.file_storage.flag_pad_file)
        out.append((fs.file_path(i), fs.file_size(i), pad))
    return out


@pytest.mark.parametrize("name, spec", TREES, ids=[t[0] for t in TREES])
@pytest.mark.parametrize("piece_length", [16384, 65536])
def test_libtorrent_reads_our_torrent_and_agrees_on_everything(tmp_path, name, spec, piece_length):
    lt = interop.libtorrent()
    root = tmp_path / "t"
    make_tree(str(root), spec)
    raw = create_torrent(str(root), piece_length=piece_length, trackers=[["http://t.example/announce"], ["udp://u.example:80/announce"]], exclude=(), private=True,
                         creation_date=1700000000, comment="interop")
    ours = Torrent.from_bytes(raw)
    path = tmp_path / "ours.torrent"
    path.write_bytes(raw)
    ti = lt.torrent_info(str(path))
    assert interop.lt_info_hash(lt, ti) == ours.info_hash                              # the info-hash: libtorrent hashes what we wrote and gets our number
    assert ti.piece_length() == ours.piece_length and ti.num_pieces() == ours.num_pieces and ti.total_size() == ours.length
    assert all(interop.lt_piece_hash(ti, i) == ours.piece_hash(i) for i in range(ours.num_pieces))
    assert [(os.path.relpath(p, ti.name()) if ours.multi_file else p, s) for p, s, _ in lt_files(lt, ti)] == \
        [("/".join(f.path) if ours.multi_file else f.path[0], f.length) for f in ours.files]
    assert ti.priv() is True and ti.name() == ours.name
    assert sorted(e.url for e in ti.trackers()) == sorted(u for tier in ours.trackers for u in tier)


@pytest.mark.parametrize("name, spec", TREES, ids=[t[0] for t in TREES])
@pytest.mark.parametrize("flavour", ["v1", "hybrid"])
def test_we_read_a_libtorrent_torrent_and_agree_on_everything(tmp_path, name, spec, flavour):
    lt = interop.libtorrent()
    parent = tmp_path / "data"
    top = "lttorrent"
    make_tree(str(parent / top), spec)
    fs = lt.file_storage()
    for rel in sorted(spec):
        fs.add_file(top + "/" + rel, spec[rel])
    flags = lt.create_torrent.v1_only if flavour == "v1" else 0
    ct = lt.create_torrent(fs, 16384, flags=flags)
    ct.add_tracker("http://t.example/announce")
    lt.set_piece_hashes(ct, str(parent))
    raw = lt.bencode(ct.generate())
    ti = lt.torrent_info(lt.bdecode(raw))
    ours = Torrent.from_bytes(raw)
    assert ours.info_hash == interop.lt_info_hash(lt, ti)
    assert ours.hybrid == (flavour == "hybrid")
    assert ours.num_pieces == ti.num_pieces() and ours.piece_length == ti.piece_length() and ours.length == ti.total_size()
    assert all(ours.piece_hash(i) == interop.lt_piece_hash(ti, i) for i in range(ours.num_pieces))
    lt_f = lt_files(lt, ti)
    assert [(f.length, f.padding) for f in ours.files] == [(s, pad) for _, s, pad in lt_f]
    assert [os.path.join(ours.name, *f.path) for f in ours.files if not f.padding] == [p for p, _, pad in lt_f if not pad]
    assert ours.trackers == (("http://t.example/announce",),)


@pytest.mark.parametrize("name, spec", TREES, ids=[t[0] for t in TREES])
def test_we_download_from_a_libtorrent_seed(tmp_path, name, spec):
    lt = interop.libtorrent()
    torrent, files, root = make_source(tmp_path, spec)
    (tmp_path / "t.torrent").write_bytes(torrent.to_bytes())

    async def go():
        port = free_tcp_port()
        ses = interop.lt_session(lt, port)
        atp = lt.add_torrent_params()
        atp.ti = lt.torrent_info(str(tmp_path / "t.torrent"))
        atp.save_path = str(tmp_path)
        h = ses.add_torrent(atp)
        await interop.wait_for(lambda: h.status().is_seeding, 45, "libtorrent to check the files and seed")
        lc = await start_client()
        ls = await lc.add_torrent(torrent, str(tmp_path / "dl"), peers=[("127.0.0.1", port)])
        try:
            await ls.wait_complete(45)
            assert read_downloaded(torrent, str(tmp_path / "dl")) == expected(torrent, files)
            assert ls.hash_failures == 0
            peer = next(iter(ls.peers), None)
            if peer is not None:
                assert peer.fast and peer.extensions and "libtorrent" in (peer.client or "").lower()      # the real thing, with BEP 6 and BEP 10 negotiated
        finally:
            await lc.stop()

    run(go(), 90)


def test_we_download_a_bigger_torrent_from_libtorrent_at_a_sensible_speed(tmp_path):
    lt = interop.libtorrent()
    torrent, files, root = make_source(tmp_path, {"big.bin": 12_000_000}, piece_length=262144)
    (tmp_path / "t.torrent").write_bytes(torrent.to_bytes())

    async def go():
        port = free_tcp_port()
        ses = interop.lt_session(lt, port)
        atp = lt.add_torrent_params()
        atp.ti = lt.torrent_info(str(tmp_path / "t.torrent"))
        atp.save_path = str(tmp_path)
        h = ses.add_torrent(atp)
        await interop.wait_for(lambda: h.status().is_seeding, 45, "libtorrent to seed")
        lc = await start_client()
        t0 = asyncio.get_running_loop().time()
        ls = await lc.add_torrent(torrent, str(tmp_path / "dl"), peers=[("127.0.0.1", port)])
        try:
            await ls.wait_complete(120)
            el = asyncio.get_running_loop().time() - t0
            assert read_downloaded(torrent, str(tmp_path / "dl")) == expected(torrent, files)
            print("\n12 MB from libtorrent in %.2f s = %.1f MB/s" % (el, 12 / el))
            assert el < 60
        finally:
            await lc.stop()

    run(go(), 120)


@pytest.mark.parametrize("name, spec", TREES[:3], ids=[t[0] for t in TREES[:3]])
def test_libtorrent_downloads_from_our_seed(tmp_path, name, spec):
    lt = interop.libtorrent()
    torrent, files, root = make_source(tmp_path, spec)
    (tmp_path / "t.torrent").write_bytes(torrent.to_bytes())

    async def go():
        sc, ss = await seed(torrent, str(tmp_path))
        port = free_tcp_port()
        ses = interop.lt_session(lt, port)
        atp = lt.add_torrent_params()
        atp.ti = lt.torrent_info(str(tmp_path / "t.torrent"))
        atp.save_path = str(tmp_path / "ltdl")
        h = ses.add_torrent(atp)
        h.connect_peer(("127.0.0.1", sc.port))
        try:
            await interop.wait_for(lambda: h.status().is_seeding, 90, "libtorrent to finish downloading from us")
            assert read_downloaded(torrent, str(tmp_path / "ltdl")) == expected(torrent, files)     # libtorrent hashed every piece we sent it
            assert ss.uploaded >= torrent.length
        finally:
            await sc.stop()

    run(go(), 90)


def test_libtorrent_downloads_a_torrent_with_a_piece_aligned_hybrid_layout_from_us(tmp_path):
    """A hybrid v1+v2 torrent made by libtorrent has pad files between the files; we serve the zeros for them without storing them."""
    lt = interop.libtorrent()
    spec = {"a.bin": 20_000, "b.bin": 33_000, "c.bin": 7}
    parent = tmp_path / "data"
    top = "hyb"
    files = make_tree(str(parent / top), spec)
    fs = lt.file_storage()
    for rel in sorted(spec):
        fs.add_file(top + "/" + rel, spec[rel])
    ct = lt.create_torrent(fs, 16384)
    lt.set_piece_hashes(ct, str(parent))
    raw = lt.bencode(ct.generate())
    torrent = Torrent.from_bytes(raw)
    if not any(f.padding for f in torrent.files):
        pytest.skip("this libtorrent made a hybrid torrent without pad files")

    async def go():
        sc, ss = await seed(torrent, str(parent))
        assert ss.is_complete
        lc = await start_client()
        ls = await lc.add_torrent(torrent, str(tmp_path / "dl"), peers=[("127.0.0.1", sc.port)])
        try:
            await ls.wait_complete(45)
            got = read_downloaded(torrent, str(tmp_path / "dl"))
            assert got == {k: v for k, v in files.items()}
            assert not os.path.exists(os.path.join(str(tmp_path / "dl"), top, ".pad"))
        finally:
            await stop_all(lc, sc)

    run(go(), 90)


def test_the_metadata_of_a_magnet_link_is_fetched_from_libtorrent_and_libtorrent_fetches_ours(tmp_path):
    lt = interop.libtorrent()
    spec = {"directory-with-a-long-name/file-%04d-with-a-long-name.bin" % i: 20 + i for i in range(400)}      # a .torrent of several 16 KiB metadata pieces
    torrent, files, root = make_source(tmp_path, spec)
    assert len(torrent.raw_info) > 16384
    (tmp_path / "t.torrent").write_bytes(torrent.to_bytes())

    async def go():
        port = free_tcp_port()
        ses = interop.lt_session(lt, port)
        atp = lt.add_torrent_params()
        atp.ti = lt.torrent_info(str(tmp_path / "t.torrent"))
        atp.save_path = str(tmp_path)
        h = ses.add_torrent(atp)
        await interop.wait_for(lambda: h.status().is_seeding, 45, "libtorrent to seed")
        # 1. we get the metadata from libtorrent
        lc = await start_client()
        ls = await lc.add_magnet(build_magnet(torrent.info_hash, "x", peers=[("127.0.0.1", port)]), str(tmp_path / "dl"))
        # 2. libtorrent gets the metadata from us
        sc, _ = await seed(torrent, str(tmp_path))
        ses2 = interop.lt_session(lt, free_tcp_port())
        atp2 = lt.parse_magnet_uri("magnet:?xt=urn:btih:" + torrent.info_hash_hex)
        atp2.save_path = str(tmp_path / "ltdl")
        h2 = ses2.add_torrent(atp2)
        h2.connect_peer(("127.0.0.1", sc.port))
        try:
            got = await ls.wait_metadata(60)
            assert got.raw_info == torrent.raw_info
            await interop.wait_for(lambda: h2.status().has_metadata, 45, "libtorrent to get the metadata from us")
            assert interop.lt_info_hash(lt, h2.torrent_file()) == torrent.info_hash and h2.torrent_file().num_files() == len(spec)
            await ls.wait_complete(90)
            assert read_downloaded(torrent, str(tmp_path / "dl")) == expected(torrent, files)
        finally:
            await stop_all(lc, sc)

    run(go(), 120)


@pytest.mark.parametrize("kind", ["http", "udp"])
def test_libtorrent_announces_to_our_tracker(tmp_path, kind):
    lt = interop.libtorrent()
    torrent, files, root = make_source(tmp_path, {"f": 50_000})

    async def go():
        swarms = Swarms(interval=30)
        tracker = HttpTracker(swarms) if kind == "http" else UdpTracker(swarms)
        await tracker.start()
        port = free_tcp_port()
        ses = interop.lt_session(lt, port)
        atp = lt.add_torrent_params()
        atp.ti = lt.torrent_info(bytes_path(tmp_path, torrent))
        atp.save_path = str(tmp_path)
        atp.trackers = [tracker.announce_url]
        ses.add_torrent(atp)
        try:
            await interop.wait_for(lambda: swarms.swarms.get(torrent.info_hash), 30, "libtorrent to announce")
            (peer,) = swarms.swarms[torrent.info_hash].values()
            assert peer.port == port and peer.peer_id.startswith(b"-LT")                       # libtorrent's own peer-id prefix: it really is libtorrent
            seeds, done, leech = swarms.scrape(torrent.info_hash)
            assert seeds == 1                                                                   # and it announced that it has everything
            if kind == "http":
                assert any("compact=1" in r and "info_hash=" in r for r in tracker.requests)
        finally:
            await tracker.stop()

    run(go(), 60)


def bytes_path(tmp_path, torrent):
    p = tmp_path / "x.torrent"
    p.write_bytes(torrent.to_bytes())
    return str(p)


def test_our_client_and_libtorrent_find_each_other_through_our_tracker(tmp_path):
    lt = interop.libtorrent()
    torrent, files, root = make_source(tmp_path, {"f": 300_000})

    async def go():
        tracker = HttpTracker(Swarms(interval=2))
        await tracker.start()
        port = free_tcp_port()
        ses = interop.lt_session(lt, port)
        atp = lt.add_torrent_params()
        atp.ti = lt.torrent_info(bytes_path(tmp_path, torrent))
        atp.save_path = str(tmp_path)
        atp.trackers = [tracker.announce_url]
        h = ses.add_torrent(atp)
        await interop.wait_for(lambda: h.status().is_seeding, 45, "libtorrent to seed")
        lc = await start_client(use_trackers=True)
        ls = await lc.add_torrent(torrent, str(tmp_path / "dl"), trackers=[[tracker.announce_url]])                     # no peer given: the tracker introduces us
        try:
            await ls.wait_complete(90)
            assert read_downloaded(torrent, str(tmp_path / "dl")) == expected(torrent, files)
        finally:
            await lc.stop()
            await tracker.stop()

    run(go(), 90)
