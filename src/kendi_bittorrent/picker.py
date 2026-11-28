"""Deciding what to ask whom: the piece picker.  No I/O and no time in here; it is a data structure that the session drives.

The rules, from the BitTorrent specification's "Algorithms" and from what the real clients do:

* **Finish what you started** before starting another piece: a half-downloaded piece is worth nothing, and its memory is held.
* **Rarest first**: of the pieces a peer can give us, start the one that the fewest peers have, so that the swarm as a whole keeps a copy
  of every piece for as long as possible (and we do not end up needing the one piece only the departed seed had).
* **Random first**: until we have a few pieces, pick at random among what the peer has; a rare piece comes from one peer at a time and
  is slow, and a peer with nothing complete cannot trade.
* **Endgame**: when every block we still need has been *requested* from somebody, ask other peers for the same blocks too (and cancel
  the extra requests as blocks arrive), so that the last blocks do not wait on the slowest peer.
* A block comes from the peer that was asked for it, is checked for the exact place it was asked for, and is accepted once.
"""
from __future__ import annotations

import random
from typing import Dict, Hashable, Iterator, List, Optional, Set, Tuple

from .bitfield import Bitfield
from .wire import BLOCK_SIZE

Block = Tuple[int, int, int]      # (piece, offset in piece, length)


class _Partial:
    """A piece being downloaded: its bytes so far and the state of each block."""

    __slots__ = ("index", "size", "buffer", "received", "requests", "contributors", "num_received", "nblocks")

    def __init__(self, index: int, size: int) -> None:
        self.index = index
        self.size = size
        self.nblocks = -(-size // BLOCK_SIZE)
        self.buffer = bytearray(size)
        self.received = [False] * self.nblocks
        self.requests: List[Set[Hashable]] = [set() for _ in range(self.nblocks)]
        self.contributors: List[Optional[Hashable]] = [None] * self.nblocks
        self.num_received = 0

    def block_length(self, b: int) -> int:
        return min(BLOCK_SIZE, self.size - b * BLOCK_SIZE)

    def unrequested(self) -> Iterator[int]:
        for b in range(self.nblocks):
            if not self.received[b] and not self.requests[b]:
                yield b


class Picker:
    def __init__(self, num_pieces: int, piece_size, have: Optional[Bitfield] = None, wanted: Optional[Bitfield] = None,
                 *, rng: Optional[random.Random] = None, random_first: int = 4, sequential: bool = False) -> None:
        self.n = num_pieces
        self._piece_size = piece_size
        self.have = have.copy() if have is not None else Bitfield(num_pieces)
        self.wanted = wanted.copy() if wanted is not None else Bitfield.full(num_pieces)
        self.availability = [0] * num_pieces
        self.partial: Dict[int, _Partial] = {}
        self.rng = rng or random.Random()
        self.random_first = random_first
        self.sequential = sequential
        self._have_int = self.have.as_int()
        self._wanted_int = self.wanted.as_int()
        self._started_int = 0                       # pieces that have a _Partial, as bits
        self.endgame_duplicates = 3                 # one block is requested from at most this many peers at the end

    # -------------------------------------------------------------------------------------------------- the swarm's pieces
    def peer_bitfield(self, bf: Bitfield) -> None:
        for i in bf:
            self.availability[i] += 1

    def peer_gone(self, bf: Bitfield) -> None:
        for i in bf:
            if self.availability[i] > 0:
                self.availability[i] -= 1

    def peer_has(self, index: int) -> None:
        self.availability[index] += 1

    def interesting(self, bf_int: int) -> bool:
        """Has the peer (given as :meth:`Bitfield.as_int`) any piece we want and do not have?"""
        return bool(bf_int & self._wanted_int & ~self._have_int)

    # -------------------------------------------------------------------------------------------------- what we have
    def set_wanted(self, wanted: Bitfield) -> None:
        """Change what is wanted (a file was deselected).  A piece that is half-downloaded and no longer wanted is dropped."""
        self.wanted = wanted.copy()
        self._wanted_int = wanted.as_int()
        for index in [i for i in self.partial if not wanted.has(i)]:
            self._drop_partial(index)

    def missing(self) -> int:
        return bin(self._wanted_int & ~self._have_int).count("1")

    def is_complete(self) -> bool:
        """Is every wanted piece verified?"""
        return not (self._wanted_int & ~self._have_int)

    def mark_have(self, index: int) -> None:
        """A piece that is on disk and correct (also used at start-up from a resume check)."""
        if not self.have.has(index):
            self.have.set(index)
            self._have_int |= 1 << (self.n - 1 - index)
        self._drop_partial(index)

    def _drop_partial(self, index: int) -> None:
        if self.partial.pop(index, None) is not None:
            self._started_int &= ~(1 << (self.n - 1 - index))

    def in_progress(self) -> List[int]:
        return sorted(self.partial)

    # -------------------------------------------------------------------------------------------------- choosing blocks
    def pick(self, peer: Hashable, peer_has: Bitfield, count: int, *, allowed: Optional[Set[int]] = None) -> List[Block]:
        """Up to ``count`` blocks to request from ``peer``, which has the pieces ``peer_has``.  ``allowed`` restricts to some pieces (a choked
        peer lets us ask only for its allowed-fast set).  The blocks are marked as requested from this peer."""
        out: List[Block] = []
        if count <= 0:
            return out
        peer_int = peer_has.as_int()
        # 1. blocks of pieces already started
        for index in sorted(self.partial, key=lambda i: self.partial[i].num_received, reverse=True):
            if len(out) >= count:
                return out
            if not (peer_int >> (self.n - 1 - index)) & 1 or (allowed is not None and index not in allowed):
                continue
            p = self.partial[index]
            for b in list(p.unrequested()):
                self._request(p, b, peer, out)
                if len(out) >= count:
                    return out
        # 2. start new pieces
        while len(out) < count:
            index = self._choose_new_piece(peer_int, allowed)
            if index is None:
                break
            p = _Partial(index, self._piece_size(index))
            self.partial[index] = p
            self._started_int |= 1 << (self.n - 1 - index)
            for b in range(p.nblocks):
                self._request(p, b, peer, out)
                if len(out) >= count:
                    return out
        # 3. endgame: nothing new to start and every block is already requested somewhere: duplicate the requests of the others
        if len(out) < count and self.is_endgame():
            for index in sorted(self.partial):
                if len(out) >= count:
                    break
                if not (peer_int >> (self.n - 1 - index)) & 1 or (allowed is not None and index not in allowed):
                    continue
                p = self.partial[index]
                for b in range(p.nblocks):
                    if not p.received[b] and peer not in p.requests[b] and len(p.requests[b]) < self.endgame_duplicates:
                        self._request(p, b, peer, out)
                        if len(out) >= count:
                            break
        return out

    def _request(self, p: _Partial, b: int, peer: Hashable, out: List[Block]) -> None:
        p.requests[b].add(peer)
        out.append((p.index, b * BLOCK_SIZE, p.block_length(b)))

    def _new_candidates(self, peer_int: int, allowed: Optional[Set[int]]) -> int:
        mask = peer_int & self._wanted_int & ~self._have_int & ~self._started_int
        if allowed is not None and mask:
            allowed_mask = 0
            for i in allowed:
                allowed_mask |= 1 << (self.n - 1 - i)
            mask &= allowed_mask
        return mask

    def _bits(self, mask: int) -> Iterator[int]:
        """The piece numbers set in ``mask`` (a :meth:`Bitfield.as_int`), ascending, scanning bytes rather than bits."""
        nbytes = (self.n + 7) // 8
        raw = (mask << (nbytes * 8 - self.n)).to_bytes(nbytes, "big")
        for bi, byte in enumerate(raw):
            if byte:
                for bit in range(8):
                    if byte & (0x80 >> bit):
                        yield bi * 8 + bit

    def _choose_new_piece(self, peer_int: int, allowed: Optional[Set[int]]) -> Optional[int]:
        mask = self._new_candidates(peer_int, allowed)
        if not mask:
            return None
        if self.sequential:
            return next(self._bits(mask))
        candidates = list(self._bits(mask))
        if self.have.count() < self.random_first:
            return self.rng.choice(candidates)
        rarest = min(self.availability[i] for i in candidates)
        return self.rng.choice([i for i in candidates if self.availability[i] == rarest])

    # -------------------------------------------------------------------------------------------------- what comes back
    def block_received(self, peer: Hashable, index: int, begin: int, data: bytes) -> Tuple[bool, Optional[bytes], List[Hashable]]:
        """A block arrived from ``peer``.  Returns ``(accepted, piece_bytes_if_the_piece_is_now_complete, other_peers_to_cancel)``.  A block
        that was not asked for from this peer, or was already received (endgame duplicates), is not accepted and does no harm."""
        p = self.partial.get(index)
        if p is None or begin % BLOCK_SIZE:
            return False, None, []
        b = begin // BLOCK_SIZE
        if b >= p.nblocks or len(data) != p.block_length(b) or peer not in p.requests[b]:
            return False, None, []
        p.requests[b].discard(peer)
        if p.received[b]:
            return False, None, []
        p.buffer[begin : begin + len(data)] = data
        p.received[b] = True
        p.contributors[b] = peer
        p.num_received += 1
        others = list(p.requests[b])
        p.requests[b].clear()
        done = bytes(p.buffer) if p.num_received == p.nblocks else None
        return True, done, others

    def request_failed(self, peer: Hashable, block: Block) -> None:
        """The request went nowhere (timed out, rejected, cancelled): the block can be asked from someone else."""
        p = self.partial.get(block[0])
        if p is not None:
            b = block[1] // BLOCK_SIZE
            if b < p.nblocks:
                p.requests[b].discard(peer)

    def peer_disconnected(self, peer: Hashable) -> None:
        """Forget every request that was out to this peer."""
        for p in self.partial.values():
            for b in range(p.nblocks):
                p.requests[b].discard(peer)

    def piece_failed(self, index: int) -> List[Hashable]:
        """The piece did not match its hash.  Throw its bytes away, let it be downloaded again; return the peers whose blocks were in it."""
        p = self.partial.get(index)
        if p is None:
            return []
        who = [c for c in p.contributors if c is not None]
        self._drop_partial(index)
        return who

    def contributors(self, index: int) -> List[Hashable]:
        p = self.partial.get(index)
        return [c for c in p.contributors if c is not None] if p else []

    def is_endgame(self) -> bool:
        """Is every block we need already requested from somebody (and none to start)?"""
        if self._wanted_int & ~self._have_int & ~self._started_int:
            return False
        return bool(self.partial) and all(next(p.unrequested(), None) is None for p in self.partial.values())
