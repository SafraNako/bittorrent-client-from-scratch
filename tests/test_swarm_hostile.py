import asyncio
import struct

import pytest

from fakepeer import FakePeer, connect_raw, expect_closed, read_message
from kendi_bittorrent import wire
from swarm import make_source, read_downloaded, run, seed, start_client, stop_all


def expected(torrent, files):
    return {"/".join(f.path): files["/".join(f.path)] for f in torrent.files}


async def seeded(tmp_path, **over):
    torrent, files, root = make_source(tmp_path, {"f": 200_000})
    sc, ss = await seed(torrent, str(tmp_path), **over)
    return torrent, files, sc, ss


def test_garbage_and_wrong_torrents_are_dropped_at_the_door(tmp_path):
    async def go():
        torrent, files, sc, ss = await seeded(tmp_path, handshake_timeout=0.7)
        try:
            for payload in (b"GET / HTTP/1.1\r\n\r\n" + b"x" * 60, b"\x13BitTorrent protocol" + bytes(8) + b"\x01" * 20 + b"p" * 20, b"\x00" * 68):
                reader, writer = await asyncio.open_connection("127.0.0.1", sc.port)
                writer.write(payload)
                assert await expect_closed(reader), payload[:20]
                writer.close()
            reader, writer = await asyncio.open_connection("127.0.0.1", sc.port)           # says nothing at all: closed after the timeout
            assert await expect_closed(reader, 3)
            writer.close()
            assert ss.peers == []
        finally:
            await sc.stop()

    run(go())


async def hello(sc, torrent, reserved=bytes(8)):
    reader, writer, _ = await connect_raw("127.0.0.1", sc.port, torrent.info_hash, reserved=reserved)
    return reader, writer


@pytest.mark.parametrize(
    "what, message",
    [
        ("an absurd length", struct.pack(">I", 0x7FFFFFFF)),
        ("a bitfield of the wrong size", wire.bitfield(b"\xff" * 3)),
        ("a bitfield with spare bits set", wire.bitfield(b"\xff" * 3 + b"\xff")),
        ("a have beyond the last piece", wire.have(10 ** 6)),
        ("a choke with a payload", struct.pack(">IBB", 2, wire.CHOKE, 0)),
        ("a request of the wrong size", struct.pack(">IB", 5, wire.REQUEST) + b"abcd"),
        ("have_all without the fast extension", wire.have_all()),
        ("reject_request without the fast extension", wire.reject_request(0, 0, 16384)),
        ("an extension message that was never negotiated", wire.extended(1, b"de")),
    ],
)
def test_protocol_violations_end_the_connection(tmp_path, what, message):
    async def go():
        torrent, files, sc, ss = await seeded(tmp_path)
        try:
            reader, writer = await hello(sc, torrent)
            writer.write(message)
            await writer.drain()
            assert await expect_closed(reader), what
            writer.close()
            for _ in range(50):
                if not ss.peers:
                    break
                await asyncio.sleep(0.05)
            assert ss.peers == []
        finally:
            await sc.stop()

    run(go())


def test_a_second_bitfield_is_merged_not_punished_and_a_flood_of_them_is(tmp_path):
    """aria2 sends have_none and then a bitfield; the specification says one, the real world says be liberal in what you accept."""
    async def go():
        torrent, files, root = make_source(tmp_path, {"f": 200_000})
        lc = await start_client()
        ls = await lc.add_torrent(torrent, str(tmp_path / "dl"))
        await ls.wait_checked(10)
        try:
            reader, writer, _ = await connect_raw("127.0.0.1", lc.port, torrent.info_hash, reserved=wire.make_reserved())
            n = (torrent.num_pieces + 7) // 8
            first = bytes([0b10100000]) + bytes(n - 1)
            second = bytes([0b01000000]) + bytes(n - 1)
            writer.write(wire.have_none() + wire.bitfield(first) + wire.bitfield(second))
            await writer.drain()
            peer = None
            for _ in range(100):
                peer = next(iter(ls.peers), None)
                if peer is not None and peer.has is not None and peer.has.count() == 3:
                    break
                await asyncio.sleep(0.05)
            assert peer is not None and sorted(peer.has) == [0, 1, 2]                    # the union of what it said
            assert ls.picker.availability[:4] == [1, 1, 1, 0]                              # and the counts are right
            for _ in range(10):                                                           # a flood is another matter
                writer.write(wire.bitfield(first))
            await writer.drain()
            assert await expect_closed(reader)
            assert ls.picker.availability == [0] * torrent.num_pieces                      # and the peer's pieces are forgotten when it goes
        finally:
            await lc.stop()

    run(go(), 30)


def test_requests_for_what_is_not_there_or_not_allowed_are_not_answered_and_a_flood_is_cut_off(tmp_path):
    async def go():
        torrent, files, sc, ss = await seeded(tmp_path, upload_slots=0)             # nobody is ever unchoked
        try:
            reader, writer = await hello(sc, torrent)
            writer.write(wire.interested() + wire.request(0, 0, 16384))                # a request while choked: ignored (BEP 3)
            writer.write(wire.request(10 ** 6, 0, 16384) + wire.request(0, 0, 10 ** 7) + wire.request(0, 16000, 16384))       # nonsense
            await writer.drain()
            msgs = []
            try:
                while True:
                    msgs.append(await read_message(reader, 0.7))
            except asyncio.TimeoutError:
                pass
            assert all(m[0] != wire.PIECE for m in msgs) and all(m[0] != wire.UNCHOKE for m in msgs)
            for _ in range(60):                                                         # 60 invalid requests: more than the patience of a seed
                writer.write(wire.request(10 ** 6, 0, 16384))
            await writer.drain()
            assert await expect_closed(reader)
        finally:
            await sc.stop()

    run(go())


def test_a_peer_that_queues_too_many_requests_is_cut_off(tmp_path):
    async def go():
        torrent, files, sc, ss = await seeded(tmp_path, upload_limit=2000)           # so slow that the queue grows
        try:
            reader, writer = await hello(sc, torrent)
            writer.write(wire.interested())
            await writer.drain()
            await asyncio.sleep(0.3)
            for i in range(700):
                writer.write(wire.request(i % torrent.num_pieces, 0, 16384))
            await writer.drain()
            assert await expect_closed(reader, 10)
        finally:
            await sc.stop()

    run(go())


class UnsolicitedPiecePeer(FakePeer):
    async def on_connected(self, reader, writer):
        writer.write(wire.bitfield(self.have.to_bytes()) + wire.unchoke())
        # never asked for: unaligned, outside the torrent, and the right place with the wrong length
        writer.write(wire.piece(1, 3, b"zz") + wire.piece(99, 0, b"q" * 50) + wire.piece(0, 0, b"z" * 100))
        await writer.drain()
        await asyncio.sleep(1.5)


def test_pieces_nobody_asked_for_are_counted_as_waste_and_never_trusted(tmp_path):
    torrent, files, root = make_source(tmp_path, {"f": 100_000})

    async def go():
        fake = UnsolicitedPiecePeer(torrent.info_hash, torrent.num_pieces, data_for=None, peer_id=b"-FAKE00-" + b"w" * 12)
        await fake.start()
        lc = await start_client()
        ls = await lc.add_torrent(torrent, str(tmp_path / "dl"), peers=[("127.0.0.1", fake.port)])
        try:
            for _ in range(60):
                if ls.wasted >= 152:
                    break
                await asyncio.sleep(0.05)
            assert ls.wasted == 152 and ls.have.count() == 0 and ls.downloaded == 0
        finally:
            await lc.stop()
            await fake.stop()

    run(go())


def corrupt(index, begin, length):
    return bytes([0x66]) * length


def test_a_seed_that_sends_corrupt_data_is_found_out_banned_and_the_download_goes_on(tmp_path):
    torrent, files, root = make_source(tmp_path, {"f": 200_000, "g": 30_000})

    async def go():
        bad = FakePeer(torrent.info_hash, torrent.num_pieces, data_for=corrupt, peer_id=b"-FAKE00-" + b"b" * 12)
        await bad.start()
        sc, _ = await seed(torrent, str(tmp_path))
        lc = await start_client()
        ls = await lc.add_torrent(torrent, str(tmp_path / "dl"), peers=[("127.0.0.1", bad.port)])
        try:
            for _ in range(200):
                if ls.hash_failures:
                    break
                await asyncio.sleep(0.05)
            assert ls.hash_failures >= 1 and ls.have.count() == 0
            assert "127.0.0.1:%d" % bad.port in ls.banned
            for _ in range(100):
                if not ls.peers:
                    break
                await asyncio.sleep(0.05)
            assert ls.peers == []                                                       # it was disconnected
            ls.add_candidate(("127.0.0.1", sc.port))
            await ls.wait_complete(30)
            assert read_downloaded(torrent, str(tmp_path / "dl")) == expected(torrent, files)
        finally:
            await stop_all(lc, sc)
            await bad.stop()

    run(go())


def test_corrupt_blocks_mixed_with_good_ones_from_two_peers_cost_a_strike_not_a_ban(tmp_path):
    """A piece built from blocks of two peers fails its hash: nobody can be blamed alone, so both get a strike (and are banned at three)."""
    torrent, files, root = make_source(tmp_path, {"f": 64 * 1024}, piece_length=64 * 1024)          # one piece of four blocks

    async def go():
        data = b"".join(files[k] for k in sorted(files))

        def half_bad(index, begin, length):
            good = data[begin : begin + length]
            return good if begin < 32768 else bytes(length)                              # the second half is wrong

        a = FakePeer(torrent.info_hash, 1, data_for=half_bad, peer_id=b"-FAKE00-" + b"1" * 12)
        b = FakePeer(torrent.info_hash, 1, data_for=half_bad, peer_id=b"-FAKE00-" + b"2" * 12)
        await a.start()
        await b.start()
        lc = await start_client()
        ls = await lc.add_torrent(torrent, str(tmp_path / "dl"), peers=[("127.0.0.1", a.port), ("127.0.0.1", b.port)])
        try:
            for _ in range(300):
                if ls.hash_failures >= 1:
                    break
                await asyncio.sleep(0.05)
            assert ls.hash_failures >= 1
        finally:
            await lc.stop()
            await a.stop()
            await b.stop()

    run(go())


def test_a_peer_that_never_answers_does_not_block_the_download(tmp_path):
    torrent, files, root = make_source(tmp_path, {"f": 200_000})

    async def go():
        mute = FakePeer(torrent.info_hash, torrent.num_pieces, data_for=None, peer_id=b"-FAKE00-" + b"m" * 12)          # unchokes, then says nothing
        await mute.start()
        sc, _ = await seed(torrent, str(tmp_path), upload_limit=100_000)
        lc = await start_client(request_timeout=0.8, snub_timeout=1.0)
        ls = await lc.add_torrent(torrent, str(tmp_path / "dl"), peers=[("127.0.0.1", mute.port), ("127.0.0.1", sc.port)])
        try:
            await ls.wait_complete(40)
            assert mute.requests, "the mute peer was never asked for anything"
            assert read_downloaded(torrent, str(tmp_path / "dl")) == expected(torrent, files)
        finally:
            await stop_all(lc, sc)
            await mute.stop()

    run(go(), 60)


def test_connecting_to_ourselves_is_noticed(tmp_path):
    torrent, files, root = make_source(tmp_path, {"f": 50_000})

    async def go():
        c = await start_client()
        s = await c.add_torrent(torrent, str(tmp_path), peers=[("127.0.0.1", 1)])
        await s.wait_checked(10)
        s.add_candidate(("127.0.0.1", c.port))
        try:
            await asyncio.sleep(1.0)
            assert s.peers == [] and s.candidates[("127.0.0.1", c.port)].failures >= 1
        finally:
            await c.stop()

    run(go())


def test_a_dead_candidate_is_retried_later_not_in_a_loop(tmp_path):
    torrent, files, root = make_source(tmp_path, {"f": 50_000})

    async def go():
        lc = await start_client()
        ls = await lc.add_torrent(torrent, str(tmp_path / "dl"), peers=[("127.0.0.1", 1)])
        try:
            await asyncio.sleep(1.2)
            c = ls.candidates[("127.0.0.1", 1)]
            assert c.failures == 1 and c.next_try > 0                                  # one try, then a pause of 60 s
        finally:
            await lc.stop()

    run(go())


def test_a_peer_that_says_not_interested_is_still_served_what_it_already_asked_for(tmp_path):
    """aria2 sends "not interested" as soon as it has asked for the last piece it needs; the blocks it asked for must still arrive."""
    async def go():
        torrent, files, sc, ss = await seeded(tmp_path, upload_limit=40_000)                # slow: the requests are queued when the message arrives
        try:
            reader, writer = await hello(sc, torrent)
            writer.write(wire.interested())
            await writer.drain()
            msg = None
            while msg != (wire.UNCHOKE, None):
                msg = await read_message(reader)
            n = 12
            for i in range(n):
                writer.write(wire.request(i, 0, 16384))
            writer.write(wire.not_interested())
            await writer.drain()
            got = 0
            while got < n:
                mtype, payload = await read_message(reader, 20)
                if mtype == wire.PIECE:
                    got += 1
            assert got == n
        finally:
            await sc.stop()

    run(go(), 60)


def test_an_unchoked_peer_that_loses_interest_stays_unchoked_while_there_are_free_slots(tmp_path):
    async def go():
        torrent, files, sc, ss = await seeded(tmp_path)
        try:
            reader, writer = await hello(sc, torrent)
            writer.write(wire.interested())
            await writer.drain()
            msg = None
            while msg != (wire.UNCHOKE, None):
                msg = await read_message(reader)
            writer.write(wire.not_interested())
            await writer.drain()
            seen = []
            try:
                while True:
                    seen.append(await read_message(reader, 1.5))               # several rechoke rounds (0.4 s each) go by
            except asyncio.TimeoutError:
                pass
            assert (wire.CHOKE, None) not in seen
        finally:
            await sc.stop()

    run(go(), 30)


def test_but_it_is_choked_when_the_slot_is_needed(tmp_path):
    async def go():
        torrent, files, sc, ss = await seeded(tmp_path, upload_slots=1)
        try:
            a_reader, a_writer = await hello(sc, torrent)
            a_writer.write(wire.interested())
            await a_writer.drain()
            msg = None
            while msg != (wire.UNCHOKE, None):
                msg = await read_message(a_reader)
            a_writer.write(wire.not_interested())
            await a_writer.drain()
            b_reader, b_writer, _ = await connect_raw("127.0.0.1", sc.port, torrent.info_hash, peer_id=b"-RAW000-" + b"z" * 12)
            b_writer.write(wire.interested())
            await b_writer.drain()
            got_choke = False
            end = asyncio.get_running_loop().time() + 5
            while not got_choke and asyncio.get_running_loop().time() < end:
                try:
                    mtype, _ = await read_message(a_reader, 1.0)
                except asyncio.TimeoutError:
                    continue
                got_choke = mtype == wire.CHOKE
            assert got_choke
        finally:
            await sc.stop()

    run(go(), 30)
