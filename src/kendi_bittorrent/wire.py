"""The peer wire protocol (BEP 3), the Fast Extension (BEP 6) and the extension protocol framing (BEP 10): bytes in, messages out.

No sockets here.  A connection starts with a 68-byte handshake, then both sides send *messages*: a 4-byte big-endian length, then (unless
the length is 0, a keep-alive) one byte for the type and the payload.  Everything is big-endian.
"""
from __future__ import annotations

import hashlib
import ipaddress
import socket
import struct
from typing import List, Optional, Tuple

PSTR = b"BitTorrent protocol"
HANDSHAKE_LEN = 1 + len(PSTR) + 8 + 20 + 20      # 68
BLOCK_SIZE = 1 << 14                              # 16 KiB: what every client requests
MAX_REQUEST_LENGTH = 1 << 17                      # a request for more than 128 KiB is refused (the usual limit of the real clients)
MAX_MESSAGE_LENGTH = 1 << 21                      # the longest message accepted: a bitfield of 16 million pieces would fit

# message types
CHOKE, UNCHOKE, INTERESTED, NOT_INTERESTED, HAVE, BITFIELD, REQUEST, PIECE, CANCEL, PORT = range(10)
SUGGEST, HAVE_ALL, HAVE_NONE, REJECT_REQUEST, ALLOWED_FAST = 13, 14, 15, 16, 17        # Fast Extension (BEP 6)
EXTENDED = 20                                                                           # BEP 10
KEEPALIVE = -1                                                                          # not on the wire as a type: a length of 0

NAMES = {
    KEEPALIVE: "keepalive", CHOKE: "choke", UNCHOKE: "unchoke", INTERESTED: "interested", NOT_INTERESTED: "not_interested", HAVE: "have",
    BITFIELD: "bitfield", REQUEST: "request", PIECE: "piece", CANCEL: "cancel", PORT: "port", SUGGEST: "suggest", HAVE_ALL: "have_all",
    HAVE_NONE: "have_none", REJECT_REQUEST: "reject_request", ALLOWED_FAST: "allowed_fast", EXTENDED: "extended",
}


class ProtocolError(Exception):
    """The peer broke the protocol: the connection is closed."""


# ------------------------------------------------------------------------------------------------------------------------------ handshake


def make_reserved(*, extensions: bool = True, fast: bool = True, dht: bool = False) -> bytes:
    """The 8 reserved bytes of the handshake, in which a client says what it can do.  Bit 0x10 of byte 5: the extension protocol (BEP 10);
    0x04 of byte 7: the Fast Extension (BEP 6); 0x01 of byte 7: the DHT (BEP 5)."""
    r = bytearray(8)
    if extensions:
        r[5] |= 0x10
    if fast:
        r[7] |= 0x04
    if dht:
        r[7] |= 0x01
    return bytes(r)


def supports_extensions(reserved: bytes) -> bool:
    return bool(reserved[5] & 0x10)


def supports_fast(reserved: bytes) -> bool:
    return bool(reserved[7] & 0x04)


def supports_dht(reserved: bytes) -> bool:
    return bool(reserved[7] & 0x01)


def make_handshake(info_hash: bytes, peer_id: bytes, reserved: bytes) -> bytes:
    if len(info_hash) != 20 or len(peer_id) != 20 or len(reserved) != 8:
        raise ValueError("an info-hash and a peer id are 20 bytes, the reserved field 8")
    return bytes([len(PSTR)]) + PSTR + reserved + info_hash + peer_id


def parse_handshake(data: bytes) -> Tuple[bytes, bytes, bytes]:
    """``(reserved, info_hash, peer_id)`` of a 68-byte handshake."""
    if len(data) != HANDSHAKE_LEN:
        raise ProtocolError("a handshake is %d bytes, not %d" % (HANDSHAKE_LEN, len(data)))
    if data[0] != len(PSTR) or data[1 : 1 + len(PSTR)] != PSTR:
        raise ProtocolError("not a BitTorrent handshake")
    return data[20:28], data[28:48], data[48:68]


# ------------------------------------------------------------------------------------------------------------------------------ messages


def _msg(mtype: int, payload: bytes = b"") -> bytes:
    return struct.pack(">IB", 1 + len(payload), mtype) + payload


KEEPALIVE_BYTES = b"\x00\x00\x00\x00"


def choke() -> bytes:
    return _msg(CHOKE)


def unchoke() -> bytes:
    return _msg(UNCHOKE)


def interested() -> bytes:
    return _msg(INTERESTED)


def not_interested() -> bytes:
    return _msg(NOT_INTERESTED)


def have(index: int) -> bytes:
    return _msg(HAVE, struct.pack(">I", index))


def bitfield(data: bytes) -> bytes:
    return _msg(BITFIELD, data)


def request(index: int, begin: int, length: int) -> bytes:
    return _msg(REQUEST, struct.pack(">III", index, begin, length))


def cancel(index: int, begin: int, length: int) -> bytes:
    return _msg(CANCEL, struct.pack(">III", index, begin, length))


def piece(index: int, begin: int, data: bytes) -> bytes:
    return struct.pack(">IBII", 9 + len(data), PIECE, index, begin) + data


def port(number: int) -> bytes:
    return _msg(PORT, struct.pack(">H", number))


def suggest(index: int) -> bytes:
    return _msg(SUGGEST, struct.pack(">I", index))


def have_all() -> bytes:
    return _msg(HAVE_ALL)


def have_none() -> bytes:
    return _msg(HAVE_NONE)


def reject_request(index: int, begin: int, length: int) -> bytes:
    return _msg(REJECT_REQUEST, struct.pack(">III", index, begin, length))


def allowed_fast(index: int) -> bytes:
    return _msg(ALLOWED_FAST, struct.pack(">I", index))


def extended(ext_id: int, payload: bytes) -> bytes:
    return _msg(EXTENDED, bytes([ext_id]) + payload)


_FIXED = {  # type -> payload length that is required
    CHOKE: 0, UNCHOKE: 0, INTERESTED: 0, NOT_INTERESTED: 0, HAVE_ALL: 0, HAVE_NONE: 0,
    HAVE: 4, SUGGEST: 4, ALLOWED_FAST: 4, REQUEST: 12, CANCEL: 12, REJECT_REQUEST: 12, PORT: 2,
}


def decode_message(body: bytes) -> Tuple[int, object]:
    """Parse one message (the bytes after the length prefix).  Returns ``(type, payload)``: an empty body is ``(KEEPALIVE, None)``; ``HAVE``,
    ``SUGGEST``, ``ALLOWED_FAST`` give the piece number; ``REQUEST``, ``CANCEL`` and ``REJECT_REQUEST`` give ``(index, begin, length)``;
    ``PIECE`` gives ``(index, begin, data)``; ``BITFIELD`` the raw bytes; ``PORT`` the port; ``EXTENDED`` ``(ext_id, payload)``; a type that
    is not known is ``(type, raw payload)`` and is to be ignored by the caller.  A wrong length for a known type is a :class:`ProtocolError`."""
    if not body:
        return KEEPALIVE, None
    mtype = body[0]
    rest = body[1:]
    want = _FIXED.get(mtype)
    if want is not None and len(rest) != want:
        raise ProtocolError("%s with a payload of %d bytes (must be %d)" % (NAMES[mtype], len(rest), want))
    if mtype in (CHOKE, UNCHOKE, INTERESTED, NOT_INTERESTED, HAVE_ALL, HAVE_NONE):
        return mtype, None
    if mtype in (HAVE, SUGGEST, ALLOWED_FAST):
        return mtype, struct.unpack(">I", rest)[0]
    if mtype in (REQUEST, CANCEL, REJECT_REQUEST):
        return mtype, struct.unpack(">III", rest)
    if mtype == PORT:
        return mtype, struct.unpack(">H", rest)[0]
    if mtype == PIECE:
        if len(rest) < 8:
            raise ProtocolError("piece message too short")
        index, begin = struct.unpack(">II", rest[:8])
        return mtype, (index, begin, rest[8:])
    if mtype == BITFIELD:
        return mtype, rest
    if mtype == EXTENDED:
        if not rest:
            raise ProtocolError("extended message without an id")
        return mtype, (rest[0], rest[1:])
    return mtype, rest


# ------------------------------------------------------------------------------------------------------------------------------ fast extension


def allowed_fast_set(info_hash: bytes, ip: str, num_pieces: int, k: int = 10) -> List[int]:
    """The pieces a peer at IPv4 address ``ip`` may request from us even while choked (BEP 6): derived from the address (its /24) and the
    info-hash, so that both sides compute the same set without talking.  IPv6 has no such set; the list is then empty."""
    try:
        addr = ipaddress.ip_address(ip)
    except ValueError:
        return []
    if addr.version != 4 or num_pieces <= 0:
        return []
    k = min(k, num_pieces)
    x = (int(addr) & 0xFFFFFF00).to_bytes(4, "big") + info_hash
    out: List[int] = []
    while len(out) < k:
        x = hashlib.sha1(x).digest()
        for i in range(0, 20, 4):
            if len(out) >= k:
                break
            index = int.from_bytes(x[i : i + 4], "big") % num_pieces
            if index not in out:
                out.append(index)
    return out


# ------------------------------------------------------------------------------------------------------------------------------ compact peers


def parse_compact_peers(data: bytes, ipv6: bool = False) -> List[Tuple[str, int]]:
    """BEP 23 / BEP 7: 6 bytes per IPv4 peer (address, port) or 18 per IPv6 peer.  A trailing partial entry is ignored."""
    size = 18 if ipv6 else 6
    out = []
    for i in range(0, len(data) - size + 1, size):
        chunk = data[i : i + size]
        host = socket.inet_ntop(socket.AF_INET6 if ipv6 else socket.AF_INET, chunk[: size - 2])
        (p,) = struct.unpack(">H", chunk[size - 2 :])
        if p:
            out.append((host, p))
    return out


def pack_compact_peers(peers: List[Tuple[str, int]]) -> Tuple[bytes, bytes]:
    """``(ipv4 bytes, ipv6 bytes)`` for a list of ``(host, port)``; hostnames that are not an IP address are skipped."""
    v4, v6 = bytearray(), bytearray()
    for host, p in peers:
        try:
            addr = ipaddress.ip_address(host)
        except ValueError:
            continue
        if not 0 < p < 65536:
            continue
        (v4 if addr.version == 4 else v6).extend(addr.packed + struct.pack(">H", p))
    return bytes(v4), bytes(v6)


def peer_id_prefix(peer_id: bytes) -> Optional[str]:
    """``-XX0000-`` style (Azureus) peer ids carry a client code and version; a hint for logs only."""
    if len(peer_id) == 20 and peer_id[0:1] == b"-" and peer_id[7:8] == b"-":
        return peer_id[1:7].decode("ascii", "replace")
    return None
