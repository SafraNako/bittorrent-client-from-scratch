import asyncio
import struct

from fakepeer import FakePeer
from kendi_bittorrent import extensions as ext
from kendi_bittorrent import wire
from kendi_bittorrent.metainfo import build_magnet
from kendi_bittorrent.tracker_server import HttpTracker, Swarms
from swarm import make_source, read_downloaded, run, seed, start_client, stop_all


def expected(torrent, files):
    return {"/".join(f.path): files["/".join(f.path)] for f in torrent.files}


def test_a_magnet_link_with_a_peer_hint_fetches_the_metadata_and_then_the_files(tmp_path):
    torrent, files, root = make_source(tmp_path, {"a": 100_000, "d/b": 50_000})

    async def go():
        sc, _ = await seed(torrent, str(tmp_path))
        lc = await start_client()
        uri = build_magnet(torrent.info_hash, torrent.name, peers=[("127.0.0.1", sc.port)])
        ls = await lc.add_magnet(uri, str(tmp_path / "dl"))
        try:
            assert ls.state == "metadata" and ls.torrent is None
            got = await ls.wait_metadata(20)
            assert got.info_hash == torrent.info_hash and got.raw_info == torrent.raw_info and got.files == torrent.files
            await ls.wait_complete(30)
            assert read_downloaded(torrent, str(tmp_path / "dl")) == expected(torrent, files)
        finally:
            await stop_all(lc, sc)

    run(go())


def test_a_magnet_link_with_only_a_tracker(tmp_path):
    torrent, files, root = make_source(tmp_path, {"f": 120_000})

    async def go():
        tracker = HttpTracker(Swarms(interval=1))
        await tracker.start()
        sc = await start_client(use_trackers=True)
        ss = await sc.add_torrent(torrent, str(tmp_path), trackers=[[tracker.announce_url]])
        await ss.wait_checked(10)
        lc = await start_client(use_trackers=True)
        ls = await lc.add_magnet(build_magnet(torrent.info_hash, "x", [tracker.announce_url]), str(tmp_path / "dl"))
        try:
            await ls.wait_complete(30)
            assert read_downloaded(torrent, str(tmp_path / "dl")) == expected(torrent, files)
            assert ls.torrent.trackers == () or ls.trackers[0] == [tracker.announce_url]
        finally:
            await stop_all(lc, sc)
            await tracker.stop()

    run(go())


def test_metadata_bigger_than_one_16k_piece_comes_in_several_pieces(tmp_path):
    spec = {"directory-with-a-long-name/file-%04d-with-a-long-name.bin" % i: 20 for i in range(400)}
    torrent, files, root = make_source(tmp_path, spec, piece_length=16384)
    assert len(torrent.raw_info) > 2 * ext.METADATA_PIECE

    async def go():
        sc, _ = await seed(torrent, str(tmp_path))
        lc = await start_client()
        ls = await lc.add_magnet(build_magnet(torrent.info_hash, peers=[("127.0.0.1", sc.port)]), str(tmp_path / "dl"))
        try:
            got = await ls.wait_metadata(30)
            assert got.raw_info == torrent.raw_info
            await ls.wait_complete(60)
        finally:
            await stop_all(lc, sc)

    run(go(), 90)


def test_metadata_is_gathered_from_two_peers(tmp_path):
    spec = {"dir-with-a-longish-name/file-%04d-with-a-longish-name.bin" % i: 20 for i in range(400)}
    torrent, files, root = make_source(tmp_path, spec)

    async def go():
        a, _ = await seed(torrent, str(tmp_path))
        b, _ = await seed(torrent, str(tmp_path))
        lc = await start_client()
        ls = await lc.add_magnet(build_magnet(torrent.info_hash, peers=[("127.0.0.1", a.port), ("127.0.0.1", b.port)]), str(tmp_path / "dl"))
        try:
            got = await ls.wait_metadata(30)
            assert got.raw_info == torrent.raw_info
        finally:
            await stop_all(lc, a, b)

    run(go(), 60)


class LyingMetadataPeer(FakePeer):
    """Claims to have the metadata and serves garbage of the right size."""

    def __init__(self, info_hash, size, **kw):
        super().__init__(info_hash, 1, reserved=bytes([0, 0, 0, 0, 0, 0x10, 0, 0]), **kw)
        self.size = size
        self.served = 0

    async def on_connected(self, reader, writer):
        writer.write(wire.extended(0, ext.encode_ext_handshake({ext.UT_METADATA: 7}, metadata_size=self.size)))
        await writer.drain()
        while True:
            (n,) = struct.unpack(">I", await reader.readexactly(4))
            if n == 0:
                continue
            mtype, payload = wire.decode_message(await reader.readexactly(n))
            if mtype == wire.EXTENDED and payload[0] == 7:  # type: ignore[index]
                msg_type, piece, _, _ = ext.decode_metadata_message(payload[1])  # type: ignore[index]
                if msg_type == ext.MD_REQUEST:
                    chunk = min(ext.METADATA_PIECE, self.size - piece * ext.METADATA_PIECE)
                    self.served += 1
                    writer.write(wire.extended(1, ext.encode_metadata_message(ext.MD_DATA, piece, total_size=self.size, data=b"\x66" * chunk)))
                    await writer.drain()


def test_metadata_that_does_not_match_the_hash_is_refused_and_its_sender_banned(tmp_path):
    torrent, files, root = make_source(tmp_path, {"f": 60_000})

    async def go():
        liar = LyingMetadataPeer(torrent.info_hash, len(torrent.raw_info))
        await liar.start()
        sc, _ = await seed(torrent, str(tmp_path))
        lc = await start_client()
        ls = await lc.add_magnet(build_magnet(torrent.info_hash, peers=[("127.0.0.1", liar.port)]), str(tmp_path / "dl"))
        try:
            for _ in range(200):
                if ls._md_failed:
                    break
                await asyncio.sleep(0.05)
            assert ls._md_failed == 1 and ls.torrent is None and liar.served >= 1
            assert "127.0.0.1:%d" % liar.port in ls.banned
            ls.add_candidate(("127.0.0.1", sc.port))                             # an honest peer shows up
            await ls.wait_complete(30)
            assert read_downloaded(torrent, str(tmp_path / "dl")) == expected(torrent, files)
        finally:
            await stop_all(lc, sc)
            await liar.stop()

    run(go())


def test_a_peer_asking_for_metadata_gets_it_in_pieces_and_bad_requests_are_rejected(tmp_path):
    torrent, files, root = make_source(tmp_path, {"f": 60_000})

    async def go():
        from fakepeer import connect_raw, read_message

        sc, _ = await seed(torrent, str(tmp_path))
        reader, writer, (reserved, ih, pid) = await connect_raw("127.0.0.1", sc.port, torrent.info_hash, reserved=wire.make_reserved())
        try:
            assert wire.supports_extensions(reserved)
            hs = None
            while hs is None:
                mtype, payload = await read_message(reader)
                if mtype == wire.EXTENDED and payload[0] == 0:  # type: ignore[index]
                    hs = ext.decode_ext_handshake(payload[1])  # type: ignore[index]
            assert hs["metadata_size"] == len(torrent.raw_info) and ext.UT_METADATA in hs["m"] and ext.UT_PEX in hs["m"]
            uid = hs["m"][ext.UT_METADATA]
            writer.write(wire.extended(0, ext.encode_ext_handshake({ext.UT_METADATA: 1})))        # the numbers we want the answers to carry
            writer.write(wire.extended(uid, ext.encode_metadata_message(ext.MD_REQUEST, 0)))
            writer.write(wire.extended(uid, ext.encode_metadata_message(ext.MD_REQUEST, 99)))
            await writer.drain()
            seen = {}
            while len(seen) < 2:
                mtype, payload = await read_message(reader)
                if mtype == wire.EXTENDED and payload[0] == 1:  # type: ignore[index]
                    t, piece, total, data = ext.decode_metadata_message(payload[1])  # type: ignore[index]
                    seen[piece] = (t, total, data)
            assert seen[0] == (ext.MD_DATA, len(torrent.raw_info), torrent.raw_info[: ext.METADATA_PIECE])
            assert seen[99][0] == ext.MD_REJECT
        finally:
            writer.close()
            await sc.stop()

    run(go())


def test_a_private_torrent_offers_no_pex_and_no_metadata(tmp_path):
    torrent, files, root = make_source(tmp_path, {"f": 60_000}, private=True)
    assert torrent.private

    async def go():
        from fakepeer import connect_raw, read_message

        sc, _ = await seed(torrent, str(tmp_path))
        reader, writer, _ = await connect_raw("127.0.0.1", sc.port, torrent.info_hash, reserved=wire.make_reserved())
        try:
            hs = None
            while hs is None:
                mtype, payload = await read_message(reader)
                if mtype == wire.EXTENDED and payload[0] == 0:  # type: ignore[index]
                    hs = ext.decode_ext_handshake(payload[1])  # type: ignore[index]
            assert hs["m"] == {} and hs["metadata_size"] is None
        finally:
            writer.close()
            await sc.stop()

    run(go())
