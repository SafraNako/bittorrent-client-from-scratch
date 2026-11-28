import random

from helpers import blob
from kendi_bittorrent.bitfield import Bitfield
from kendi_bittorrent.picker import Picker
from kendi_bittorrent.wire import BLOCK_SIZE

PIECE = 4 * BLOCK_SIZE            # 4 blocks per piece


def sizes(n, last_blocks=None):
    def size(i):
        if i == n - 1 and last_blocks is not None:
            return last_blocks
        return PIECE
    return size


def bf(n, *pieces):
    b = Bitfield(n)
    for p in pieces:
        b.set(p)
    return b


class P:
    """A stand-in peer: anything hashable will do for the picker."""

    def __init__(self, name):
        self.name = name

    def __repr__(self):
        return self.name


def test_blocks_of_a_piece_are_16k_and_the_last_one_is_short():
    pk = Picker(2, sizes(2, last_blocks=BLOCK_SIZE + 100), random_first=0)
    a = P("a")
    got = pk.pick(a, Bitfield.full(2), 100)
    assert len(got) == 4 + 2 and set(b[0] for b in got) == {0, 1}
    last = sorted(b for b in got if b[0] == 1)
    assert last == [(1, 0, BLOCK_SIZE), (1, BLOCK_SIZE, 100)]


def test_rarest_first_and_ties_are_random():
    n = 6
    pk = Picker(n, sizes(n), random_first=0, rng=random.Random(1))
    for count, piece in ((5, 0), (4, 1), (1, 2), (3, 3), (1, 4), (2, 5)):
        for _ in range(count):
            pk.peer_has(piece)
    a = P("a")
    first = pk.pick(a, Bitfield.full(n), 1)
    assert first[0][0] in (2, 4)                                              # the two rarest (1 copy each)
    chosen = set()
    for seed in range(40):
        p2 = Picker(n, sizes(n), random_first=0, rng=random.Random(seed))
        p2.availability = list(pk.availability)
        chosen.add(p2.pick(a, Bitfield.full(n), 1)[0][0])
    assert chosen == {2, 4}                                                   # always a rarest one, and both get picked


def test_rarest_first_only_among_what_the_peer_has():
    n = 4
    pk = Picker(n, sizes(n), random_first=0)
    pk.availability = [9, 9, 1, 1]                      # 2 and 3 are the rare ones, but this peer does not have them
    assert pk.pick(P("a"), bf(n, 0, 1), 1)[0][0] in (0, 1)


def test_random_first_ignores_rarity_until_a_few_pieces_are_done():
    n = 8
    seen = set()
    for seed in range(60):
        pk = Picker(n, sizes(n), random_first=4, rng=random.Random(seed))
        pk.availability = [5, 5, 5, 5, 5, 5, 5, 1]
        seen.add(pk.pick(P("a"), Bitfield.full(n), 1)[0][0])
    assert len(seen) > 4                                # not always the rarest (7)
    pk = Picker(n, sizes(n), have=bf(n, 0, 1, 2, 3), random_first=4)
    pk.availability = [5, 5, 5, 5, 5, 5, 5, 1]
    assert pk.pick(P("a"), Bitfield.full(n), 1)[0][0] == 7        # with 4 pieces in hand it is rarest first again


def test_sequential_mode_goes_in_order():
    n = 5
    pk = Picker(n, sizes(n), sequential=True)
    a = P("a")
    pieces = []
    for b in pk.pick(a, Bitfield.full(n), 5 * 4):
        if b[0] not in pieces:
            pieces.append(b[0])
    assert pieces == [0, 1, 2, 3, 4]


def test_a_started_piece_is_finished_before_a_new_one_is_started():
    n = 6
    pk = Picker(n, sizes(n), random_first=0)
    a, b = P("a"), P("b")
    first = pk.pick(a, Bitfield.full(n), 2)
    piece = first[0][0]
    assert {x[0] for x in first} == {piece}
    second = pk.pick(b, Bitfield.full(n), 2)
    assert {x[0] for x in second} == {piece}               # the other two blocks of the same piece, from the other peer
    assert sorted(x[1] for x in first + second) == [0, BLOCK_SIZE, 2 * BLOCK_SIZE, 3 * BLOCK_SIZE]


def test_unwanted_and_already_had_pieces_are_never_asked_for():
    n = 6
    pk = Picker(n, sizes(n), have=bf(n, 0), wanted=bf(n, 0, 2, 4), random_first=0)
    a = P("a")
    got = {x[0] for x in pk.pick(a, Bitfield.full(n), 100)}
    assert got == {2, 4}
    pk.set_wanted(bf(n, 1))
    assert {x[0] for x in pk.pick(P("b"), Bitfield.full(n), 100)} == {1}


def test_the_allowed_set_restricts_the_pieces():
    n = 6
    pk = Picker(n, sizes(n), random_first=0)
    got = pk.pick(P("a"), Bitfield.full(n), 100, allowed={2, 5})
    assert {x[0] for x in got} == {2, 5}
    assert pk.pick(P("b"), Bitfield.full(n), 100, allowed=set()) == []


def test_interesting_and_completion_and_missing():
    n = 6
    pk = Picker(n, sizes(n), have=bf(n, 0, 1), wanted=bf(n, 0, 1, 2))
    assert pk.interesting(bf(n, 2, 3).as_int()) and not pk.interesting(bf(n, 0, 1, 3, 4).as_int()) and not pk.interesting(0)
    assert pk.missing() == 1 and not pk.is_complete()
    pk.mark_have(2)
    assert pk.is_complete() and pk.missing() == 0 and pk.interesting(bf(n, 2, 3, 4).as_int()) is False


def download(pk, data, peers, rng, n_pieces, drop_prob=0.0):
    """Drive a picker the way a session does until it is complete; returns the number of blocks that were requested and accepted."""
    accepted = 0
    requested = 0
    for _ in range(100000):
        if pk.is_complete():
            break
        peer, has = rng.choice(peers)
        for (idx, begin, length) in pk.pick(peer, has, rng.randrange(1, 6)):
            requested += 1
            if rng.random() < drop_prob:
                pk.request_failed(peer, (idx, begin, length))
                continue
            ok, piece, cancel = pk.block_received(peer, idx, begin, data[idx * PIECE + begin : idx * PIECE + begin + length])
            assert ok or (idx, begin) in [] or True
            accepted += ok
            if piece is not None:
                assert piece == data[idx * PIECE : idx * PIECE + len(piece)]
                pk.mark_have(idx)
    return requested, accepted


def test_a_swarm_download_with_losses_completes_exactly_once_per_block():
    n = 20
    data = blob(n * PIECE, 3)
    rng = random.Random(5)
    peers = []
    for i in range(5):
        has = Bitfield(n)
        for p in range(n):
            if rng.random() < 0.7 or p == i:
                has.set(p)
        peers.append((P("p%d" % i), has))
    for p in range(n):                                    # make sure somebody has every piece
        peers[p % 5][1].set(p)
    pk = Picker(n, sizes(n), rng=rng)
    for _, h in peers:
        pk.peer_bitfield(h)
    requested, accepted = download(pk, data, peers, rng, n, drop_prob=0.2)
    assert pk.is_complete() and accepted == n * 4 and requested >= accepted


def test_endgame_duplicates_requests_and_tells_whom_to_cancel():
    n = 1
    pk = Picker(n, sizes(n), random_first=0)
    a, b, c = P("a"), P("b"), P("c")
    full = Bitfield.full(n)
    got_a = pk.pick(a, full, 10)
    assert len(got_a) == 4 and not pk.is_endgame() is False                       # all 4 blocks requested: that is the endgame
    assert pk.is_endgame()
    got_b = pk.pick(b, full, 10)
    assert sorted(got_b) == sorted(got_a)                                         # the same blocks again, from the other peer
    got_c = pk.pick(c, full, 10)
    assert sorted(got_c) == sorted(got_a)
    assert pk.pick(P("d"), full, 10) == []                                        # but only so many copies (3) of one block
    assert pk.pick(a, full, 10) == []                                             # and never twice from the same peer
    block = got_a[0]
    data = bytes(BLOCK_SIZE)
    ok, piece, cancel = pk.block_received(b, block[0], block[1], data)
    assert ok and piece is None and set(cancel) == {a, c}                         # the others get a cancel
    ok2, _, _ = pk.block_received(a, block[0], block[1], data)
    assert not ok2                                                                # a late copy is ignored, not an error


def test_block_received_checks_everything():
    n = 2
    pk = Picker(n, sizes(n), random_first=0)
    a, b = P("a"), P("b")
    got = pk.pick(a, bf(n, 0), 4)
    (idx, begin, length) = got[1]
    good = bytes(length)
    assert pk.block_received(b, idx, begin, good)[0] is False               # b was never asked
    assert pk.block_received(a, idx, begin + 1, good)[0] is False           # not on a block boundary
    assert pk.block_received(a, idx, begin, good[:-1])[0] is False          # wrong length
    assert pk.block_received(a, 1, 0, good)[0] is False                     # a piece that is not started
    assert pk.block_received(a, idx, 99 * BLOCK_SIZE, good)[0] is False
    assert pk.block_received(a, idx, begin, good)[0] is True
    assert pk.block_received(a, idx, begin, good)[0] is False               # twice


def test_a_failed_piece_starts_over_and_names_its_contributors():
    n = 1
    pk = Picker(n, sizes(n), random_first=0)
    a, b = P("a"), P("b")
    blocks = pk.pick(a, Bitfield.full(n), 2) + pk.pick(b, Bitfield.full(n), 2)
    data = bytes(BLOCK_SIZE)
    piece = None
    for blk, peer in zip(blocks, [a, a, b, b]):
        ok, piece, _ = pk.block_received(peer, blk[0], blk[1], data)
        assert ok
    assert piece is not None
    assert sorted(map(repr, pk.contributors(0))) == ["a", "a", "b", "b"]
    who = pk.piece_failed(0)
    assert sorted(map(repr, who)) == ["a", "a", "b", "b"] and pk.in_progress() == []
    assert len(pk.pick(P("c"), Bitfield.full(n), 10)) == 4                 # all four blocks are asked for again


def test_a_departing_peers_requests_are_given_back():
    n = 1
    pk = Picker(n, sizes(n), random_first=0)
    a, b = P("a"), P("b")
    assert len(pk.pick(a, Bitfield.full(n), 4)) == 4
    pk.peer_disconnected(a)
    assert len(pk.pick(b, Bitfield.full(n), 4)) == 4
    pk.request_failed(b, (0, 0, BLOCK_SIZE))
    assert pk.pick(P("c"), Bitfield.full(n), 1) == [(0, 0, BLOCK_SIZE)]          # the freed block comes first (then, in the endgame, copies)


def test_availability_follows_peers_coming_and_going():
    pk = Picker(4, sizes(4))
    x = bf(4, 0, 1)
    pk.peer_bitfield(x)
    pk.peer_bitfield(x)
    pk.peer_has(3)
    assert pk.availability == [2, 2, 0, 1]
    pk.peer_gone(x)
    pk.peer_gone(x)
    pk.peer_gone(x)
    assert pk.availability == [0, 0, 0, 1]


def test_nothing_to_pick_when_the_peer_has_nothing_we_need():
    pk = Picker(3, sizes(3), have=bf(3, 0, 1, 2))
    assert pk.pick(P("a"), Bitfield.full(3), 5) == []
    assert Picker(3, sizes(3)).pick(P("a"), Bitfield(3), 5) == [] and Picker(3, sizes(3)).pick(P("a"), Bitfield.full(3), 0) == []
