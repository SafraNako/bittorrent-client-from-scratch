"""Bencoding (BEP 3): the serialization of every .torrent file, tracker answer and DHT/extension message.

Four kinds of value: an integer ``i42e``, a byte string ``4:spam``, a list ``l...e`` and a dictionary ``d...e`` whose keys are byte strings
in ascending order.  Python side: ``int``, ``bytes``, ``list``, ``dict`` with ``bytes`` keys.

Two things here are easy to get wrong and both matter for the info-hash of a torrent:

* the encoder is *canonical*: the keys of a dictionary come out sorted as raw bytes, whatever order the program built them in;
* the decoder can tell the exact bytes of one value in the input (:func:`raw_value`), because the info-hash is the SHA-1 of the ``info``
  dictionary *as it was written in the file* and not of whatever re-encoding of it would look like (a few real torrents in the wild
  have unsorted keys, and a client that re-encodes them computes a different hash and finds no peers).
"""
from __future__ import annotations

from typing import Any, Dict, List, Optional, Tuple, Union

MAX_DEPTH = 100          # the same limit as libtorrent: deeper nesting is an attack, not a torrent
MAX_INT_DIGITS = 40      # an int of a million digits costs quadratic time to parse; no real value needs 40

Bencodable = Union[int, bytes, bytearray, memoryview, str, list, tuple, dict, "Raw"]

_DIGITS = b"0123456789"


class BencodeError(ValueError):
    """Not valid bencoding.  ``position`` is the offset in the input where it went wrong (when known)."""

    def __init__(self, message: str, position: Optional[int] = None) -> None:
        super().__init__(message if position is None else "%s (at byte %d)" % (message, position))
        self.position = position


class Raw:
    """Bytes that are already bencoded, to be copied into the output as they are (:meth:`Torrent.to_bytes` puts the original ``info`` there)."""

    __slots__ = ("data",)

    def __init__(self, data: bytes) -> None:
        self.data = bytes(data)


# ------------------------------------------------------------------------------------------------------------------------------ encoding


def encode(value: Bencodable) -> bytes:
    """The canonical bencoding of ``value``.  ``str`` is written as UTF-8; ``bool`` and ``float`` are errors (they would silently become
    ``i1e`` or fail later); a dictionary whose keys collide after ``str``/``bytes`` normalisation is an error."""
    out: List[bytes] = []
    _encode(value, out, 0)
    return b"".join(out)


def _encode(value: Any, out: List[bytes], depth: int) -> None:
    if depth > MAX_DEPTH:
        raise BencodeError("nested more than %d levels" % MAX_DEPTH)
    if isinstance(value, bool):
        raise BencodeError("a bool is not bencodable (use 0 or 1)")
    if isinstance(value, int):
        out.append(b"i%de" % value)
    elif isinstance(value, (bytes, bytearray, memoryview)):
        b = bytes(value)
        out.append(b"%d:" % len(b))
        out.append(b)
    elif isinstance(value, str):
        b = value.encode("utf-8")
        out.append(b"%d:" % len(b))
        out.append(b)
    elif isinstance(value, (list, tuple)):
        out.append(b"l")
        for item in value:
            _encode(item, out, depth + 1)
        out.append(b"e")
    elif isinstance(value, dict):
        items = []
        for k, v in value.items():
            if isinstance(k, str):
                k = k.encode("utf-8")
            elif isinstance(k, (bytearray, memoryview)):
                k = bytes(k)
            if not isinstance(k, bytes):
                raise BencodeError("dictionary keys must be bytes or str, not %s" % type(k).__name__)
            items.append((k, v))
        items.sort(key=lambda kv: kv[0])
        for i in range(1, len(items)):
            if items[i][0] == items[i - 1][0]:
                raise BencodeError("duplicate dictionary key %r" % items[i][0])
        out.append(b"d")
        for k, v in items:
            out.append(b"%d:" % len(k))
            out.append(k)
            _encode(v, out, depth + 1)
        out.append(b"e")
    elif isinstance(value, Raw):
        out.append(value.data)
    else:
        raise BencodeError("cannot bencode a %s" % type(value).__name__)


# ------------------------------------------------------------------------------------------------------------------------------ decoding


def decode(data: bytes, *, strict: bool = False) -> Any:
    """The value in ``data``; the whole input must be that one value.

    With ``strict=True`` the dictionary keys must also be in ascending order (what a canonical encoder writes).  Without it unsorted keys
    are accepted, because real torrents have them; duplicate keys are always an error.  Whatever the mode: no leading zeros (``i03e``),
    no ``i-0e``, no empty integer, no length with a sign or leading zeros, no truncated input, no bytes after the value."""
    value, end = decode_prefix(data, 0, strict=strict)
    if end != len(data):
        raise BencodeError("%d bytes after the end of the value" % (len(data) - end), end)
    return value


def decode_prefix(data: bytes, pos: int = 0, *, strict: bool = False) -> Tuple[Any, int]:
    """Decode one value starting at ``pos``; return it and the offset just after it.  Used where something follows the bencoded part:
    a ``ut_metadata`` data message is a bencoded dictionary immediately followed by raw bytes."""
    return _decode(bytes(data) if not isinstance(data, bytes) else data, pos, strict, 0)


def raw_value(data: bytes, key: bytes) -> Optional[bytes]:
    """The exact bytes of the value of ``key`` in the top-level dictionary ``data`` (``None`` if absent).  This is how the ``info``
    dictionary is cut out of a .torrent for hashing, without decoding and re-encoding it."""
    if not data.startswith(b"d"):
        raise BencodeError("not a dictionary", 0)
    pos = 1
    found: Optional[bytes] = None
    seen = set()
    while True:
        if pos >= len(data):
            raise BencodeError("unterminated dictionary", pos)
        if data[pos : pos + 1] == b"e":
            break
        k, pos = _parse_string(data, pos)
        if k in seen:
            raise BencodeError("duplicate dictionary key %r" % k, pos)
        seen.add(k)
        start = pos
        _, pos = _decode(data, pos, False, 1)
        if k == key:
            found = data[start:pos]
    return found


def _decode(data: bytes, pos: int, strict: bool, depth: int) -> Tuple[Any, int]:
    if depth > MAX_DEPTH:
        raise BencodeError("nested more than %d levels" % MAX_DEPTH, pos)
    if pos >= len(data):
        raise BencodeError("unexpected end of input", pos)
    c = data[pos : pos + 1]
    if c == b"i":
        return _parse_int(data, pos)
    if c in (b"0", b"1", b"2", b"3", b"4", b"5", b"6", b"7", b"8", b"9"):
        return _parse_string(data, pos)
    if c == b"l":
        pos += 1
        items: List[Any] = []
        while True:
            if pos >= len(data):
                raise BencodeError("unterminated list", pos)
            if data[pos : pos + 1] == b"e":
                return items, pos + 1
            item, pos = _decode(data, pos, strict, depth + 1)
            items.append(item)
    if c == b"d":
        pos += 1
        result: Dict[bytes, Any] = {}
        last: Optional[bytes] = None
        while True:
            if pos >= len(data):
                raise BencodeError("unterminated dictionary", pos)
            if data[pos : pos + 1] == b"e":
                return result, pos + 1
            if not data[pos : pos + 1].isdigit():
                raise BencodeError("a dictionary key must be a byte string", pos)
            key_pos = pos
            key, pos = _parse_string(data, pos)
            if key in result:
                raise BencodeError("duplicate dictionary key %r" % key, key_pos)
            if strict and last is not None and key < last:
                raise BencodeError("dictionary keys out of order (%r after %r)" % (key, last), key_pos)
            last = key
            result[key], pos = _decode(data, pos, strict, depth + 1)
    raise BencodeError("unexpected byte %r" % c, pos)


def _parse_int(data: bytes, pos: int) -> Tuple[int, int]:
    end = data.find(b"e", pos + 1)
    if end < 0:
        raise BencodeError("unterminated integer", pos)
    body = data[pos + 1 : end]
    digits = body[1:] if body[:1] == b"-" else body
    if not digits:
        raise BencodeError("empty integer", pos)
    if len(digits) > MAX_INT_DIGITS:
        raise BencodeError("integer of more than %d digits" % MAX_INT_DIGITS, pos)
    if any(ch not in _DIGITS for ch in digits):
        raise BencodeError("not an integer: %r" % body, pos)
    if digits[:1] == b"0" and (len(digits) > 1 or body[:1] == b"-"):
        raise BencodeError("leading zero or negative zero: %r" % body, pos)
    return int(body), end + 1


def _parse_string(data: bytes, pos: int) -> Tuple[bytes, int]:
    colon = data.find(b":", pos)
    if colon < 0:
        raise BencodeError("a string length without a colon", pos)
    digits = data[pos:colon]
    if not digits or len(digits) > MAX_INT_DIGITS or any(ch not in _DIGITS for ch in digits):
        raise BencodeError("bad string length %r" % digits[:20], pos)
    if digits[:1] == b"0" and len(digits) > 1:
        raise BencodeError("leading zero in a string length", pos)
    length = int(digits)
    start = colon + 1
    if start + length > len(data):
        raise BencodeError("a string of %d bytes runs past the end of the input" % length, pos)
    return data[start : start + length], start + length
