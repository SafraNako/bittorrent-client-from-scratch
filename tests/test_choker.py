import asyncio
import random
import time

from kendi_bittorrent.choker import ChokeCandidate, RateMeter, TokenBucket, pick_optimistic, select_unchoked


def cand(key, rate, interested=True, snubbed=False, new=False):
    return ChokeCandidate(key, interested, rate, snubbed, new)


def test_the_fastest_interested_peers_get_the_regular_slots_and_the_optimistic_one_is_added():
    peers = [cand("a", 10), cand("b", 50), cand("c", 30), cand("d", 40), cand("e", 5)]
    assert select_unchoked(peers, 4, None) == {"b", "d", "c"}                  # 3 regular slots by rate
    assert select_unchoked(peers, 4, "e") == {"b", "d", "c", "e"}              # plus the optimistic one
    assert select_unchoked(peers, 4, "b") == {"b", "d", "c"}                   # already in: nothing doubled
    assert select_unchoked(peers, 1, None) == {"b"}
    assert select_unchoked([], 4, None) == set()


def test_uninterested_and_snubbed_peers_get_no_regular_slot():
    peers = [cand("fast-but-not-interested", 999, interested=False), cand("snub", 100, snubbed=True), cand("ok", 1)]
    assert select_unchoked(peers, 4, None) == {"ok"}
    assert select_unchoked(peers, 4, "snub") == {"ok", "snub"}                  # a snubbed peer may still be the optimistic one
    assert select_unchoked(peers, 4, "fast-but-not-interested") == {"ok"}       # an uninterested peer never is


def test_optimistic_pick_prefers_new_peers_and_skips_those_that_already_have_a_slot():
    peers = [cand("old", 1), cand("new", 1, new=True), cand("busy", 1), cand("bored", 1, interested=False)]
    rng = random.Random(3)
    picks = [pick_optimistic(peers, {"busy"}, rng) for _ in range(4000)]
    assert set(picks) == {"old", "new"}
    assert 0.65 < picks.count("new") / len(picks) < 0.85                        # 3:1
    assert pick_optimistic([cand("x", 1, interested=False)], set(), rng) is None and pick_optimistic([], set(), rng) is None


def test_rate_meter_averages_over_its_window():
    t = [0.0]
    m = RateMeter(window=10, clock=lambda: t[0])
    m.add(1000)
    t[0] = 5
    m.add(1000)
    assert m.total == 2000 and abs(m.rate() - 2000 / 5) < 1e-9
    t[0] = 12                                   # the first sample (at t=0) is older than the window now
    assert abs(m.rate() - 1000 / 10) < 1e-9
    t[0] = 100
    assert m.rate() == 0 and m.total == 2000


def test_token_bucket_unlimited_and_limited():
    async def run():
        b = TokenBucket(None)
        t0 = time.monotonic()
        await b.consume(10 ** 9)
        assert time.monotonic() - t0 < 0.05
        b = TokenBucket(100_000)                              # 100 kB/s, a burst of one second
        t0 = time.monotonic()
        await b.consume(100_000)                              # the burst: no waiting
        assert time.monotonic() - t0 < 0.05
        await b.consume(30_000)                               # 0.3 s of debt
        el = time.monotonic() - t0
        assert 0.25 < el < 0.6, el
        b.set_rate(None)
        t0 = time.monotonic()
        await b.consume(10 ** 9)
        assert time.monotonic() - t0 < 0.05

    asyncio.run(run())


def test_token_bucket_shares_fairly_among_concurrent_users():
    async def run():
        b = TokenBucket(200_000, burst=0)
        t0 = time.monotonic()
        await asyncio.gather(*[b.consume(20_000) for _ in range(5)])      # 100 kB in all at 200 kB/s
        el = time.monotonic() - t0
        assert 0.4 < el < 0.9, el

    asyncio.run(run())
