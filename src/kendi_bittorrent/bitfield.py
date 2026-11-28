"""A set of piece numbers as the wire carries it: one bit per piece, the first piece in the high bit of the first byte (BEP 3)."""
from __future__ import annotations

from typing import Iterator, Optional


class Bitfield:
    __slots__ = ("size", "_bits")

    def __init__(self, size: int, data: Optional[bytes] = None) -> None:
        self.size = size
        nbytes = (size + 7) // 8
        self._bits = bytearray(nbytes) if data is None else bytearray(data)
        if len(self._bits) != nbytes:
            raise ValueError("a bitfield of %d pieces is %d bytes, not %d" % (size, nbytes, len(self._bits)))

    @classmethod
    def from_wire(cls, size: int, data: bytes) -> "Bitfield":
        """A bitfield received from a peer.  The wrong length or a spare bit set (a bit past the last piece) means the peer is broken or
        hostile: ``ValueError``, and the caller drops the connection."""
        bf = cls(size, data)
        spare = len(bf._bits) * 8 - size
        if spare and bf._bits[-1] & ((1 << spare) - 1):
            raise ValueError("spare bits set in a bitfield")
        return bf

    @classmethod
    def full(cls, size: int) -> "Bitfield":
        bf = cls(size)
        for i in range(len(bf._bits)):
            bf._bits[i] = 0xFF
        spare = len(bf._bits) * 8 - size
        if spare:
            bf._bits[-1] &= (0xFF << spare) & 0xFF
        return bf

    def has(self, index: int) -> bool:
        return bool(self._bits[index >> 3] & (0x80 >> (index & 7)))

    __getitem__ = has

    def set(self, index: int) -> None:
        if not 0 <= index < self.size:
            raise IndexError(index)
        self._bits[index >> 3] |= 0x80 >> (index & 7)

    def clear(self, index: int) -> None:
        if not 0 <= index < self.size:
            raise IndexError(index)
        self._bits[index >> 3] &= ~(0x80 >> (index & 7)) & 0xFF

    def count(self) -> int:
        return bin(int.from_bytes(self._bits, "big")).count("1") if self._bits else 0

    def all(self) -> bool:
        return self.count() == self.size

    def none(self) -> bool:
        return not any(self._bits)

    def to_bytes(self) -> bytes:
        return bytes(self._bits)

    def as_int(self) -> int:
        """The set as one Python integer with piece 0 in the highest of ``size`` bits: for fast ``&``/``|``/``~`` over thousands of pieces."""
        return int.from_bytes(self._bits, "big") >> (len(self._bits) * 8 - self.size) if self._bits else 0

    def copy(self) -> "Bitfield":
        return Bitfield(self.size, bytes(self._bits))

    def __iter__(self) -> Iterator[int]:
        """The numbers of the pieces that are set, ascending."""
        for byte_index, byte in enumerate(self._bits):
            if byte:
                for bit in range(8):
                    if byte & (0x80 >> bit):
                        yield byte_index * 8 + bit

    def __eq__(self, other: object) -> bool:
        return isinstance(other, Bitfield) and self.size == other.size and self._bits == other._bits

    def __repr__(self) -> str:
        return "Bitfield(%d/%d)" % (self.count(), self.size)


def index_of_bit(value: int, size: int, n: int) -> int:
    """The piece number of the ``n``-th (0-based) set bit of ``value`` (as made by :meth:`Bitfield.as_int`), counted from piece 0."""
    for i in range(size):
        if value >> (size - 1 - i) & 1:
            if n == 0:
                return i
            n -= 1
    raise IndexError(n)
