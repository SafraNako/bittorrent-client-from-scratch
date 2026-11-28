"""Who to upload to: the choking algorithm, and the meters and limiters that feed it.

A peer we have *choked* gets nothing from us; one we have *unchoked* may request blocks.  Upload bandwidth is the scarce thing, so only a
few peers (``slots``, 4 by default) are unchoked at a time, and the choice is **tit for tat**: while downloading, the peers that sent us
the most in the last seconds; while seeding, the peers we are sending the most to (so that the data keeps flowing fastest).  One slot
is **optimistic**: a peer picked at random, rotated every 30 seconds, who gets a chance to prove itself (and is how a new peer with
nothing to trade gets its first piece).
"""
from __future__ import annotations

import asyncio
import random
import time
from collections import deque
from dataclasses import dataclass
from typing import Callable, Deque, Hashable, List, Optional, Set, Tuple


class RateMeter:
    """Bytes per second over the last ``window`` seconds, and the total."""

    def __init__(self, window: float = 20.0, clock: Callable[[], float] = time.monotonic) -> None:
        self.window = window
        self.clock = clock
        self.total = 0
        self._samples: Deque[Tuple[float, int]] = deque()
        self._sum = 0
        self._start = clock()

    def add(self, n: int) -> None:
        now = self.clock()
        self.total += n
        self._samples.append((now, n))
        self._sum += n
        self._trim(now)

    def _trim(self, now: float) -> None:
        while self._samples and now - self._samples[0][0] > self.window:
            self._sum -= self._samples.popleft()[1]

    def rate(self) -> float:
        now = self.clock()
        self._trim(now)
        span = min(self.window, max(now - self._start, 1.0))
        return self._sum / span


class TokenBucket:
    """A rate limit: ``await bucket.consume(n)`` returns when ``n`` bytes may go.  ``rate=None`` is no limit.  Debits first and sleeps for
    its own deficit afterwards, so concurrent users are served in order and a request bigger than the burst still gets through."""

    def __init__(self, rate: Optional[float], burst: Optional[float] = None, clock: Callable[[], float] = time.monotonic) -> None:
        self.rate = rate
        self.clock = clock
        self.burst = burst if burst is not None else (max(rate, 16384.0) if rate else 0.0)
        self.tokens = self.burst
        self._t = clock()

    def set_rate(self, rate: Optional[float]) -> None:
        self.rate = rate
        self.burst = max(rate, 16384.0) if rate else 0.0
        self.tokens = min(self.tokens, self.burst)

    async def consume(self, n: int) -> None:
        if not self.rate:
            return
        now = self.clock()
        self.tokens = min(self.burst, self.tokens + (now - self._t) * self.rate)
        self._t = now
        self.tokens -= n
        if self.tokens < 0:
            await asyncio.sleep(-self.tokens / self.rate)


@dataclass
class ChokeCandidate:
    key: Hashable
    interested: bool          # the peer wants something from us
    rate: float               # bytes/s that matter for the ranking (from it while we download; to it while we seed)
    snubbed: bool = False     # it has not sent us anything for a long time although we let it: not worth a slot
    new: bool = False         # connected a short while ago: three times the chance to be the optimistic peer


def select_unchoked(peers: List[ChokeCandidate], slots: int, optimistic: Optional[Hashable]) -> Set[Hashable]:
    """The peers to have unchoked: the ``slots - 1`` interested peers with the best rate, plus the optimistic peer (if interested); with
    ``slots == 1`` just the best one.  Peers that are not interested get nothing, whatever their rate; a snubbed peer (one that stopped
    sending although unchoked) gets no regular slot, only a chance as the optimistic peer."""
    if slots <= 0:
        return set()
    eligible = [p for p in peers if p.interested and not p.snubbed]
    eligible.sort(key=lambda p: p.rate, reverse=True)
    regular = max(slots - 1, 1)
    chosen: Set[Hashable] = {p.key for p in eligible[:regular]}
    if optimistic is not None and any(p.key == optimistic and p.interested for p in peers):
        chosen.add(optimistic)
    return chosen


def pick_optimistic(peers: List[ChokeCandidate], exclude: Set[Hashable], rng: random.Random) -> Optional[Hashable]:
    """A peer at random among the interested ones that are not already getting a regular slot; new peers count three times."""
    pool: List[Hashable] = []
    for p in peers:
        if p.interested and p.key not in exclude:
            pool.extend([p.key] * (3 if p.new else 1))
    return rng.choice(pool) if pool else None
