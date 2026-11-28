"""The extension protocol (BEP 10) and what rides on it: ``ut_metadata`` (BEP 9, a magnet link's way to get the torrent from the peers)
and ``ut_pex`` (BEP 11, peers telling each other about peers).

An extension message is a normal peer-wire message of type 20 whose first payload byte says which extension: 0 is the *handshake* (a
bencoded dictionary in which each side says which number it wants each extension name to have), any other number is an extension that
the *receiver* named in its own handshake.
"""
from __future__ import annotations

from typing import Dict, List, Optional, Tuple

from .bencode import BencodeError, decode, decode_prefix, encode
from .wire import ProtocolError, pack_compact_peers, parse_compact_peers

UT_METADATA = b"ut_metadata"
UT_PEX = b"ut_pex"
METADATA_PIECE = 1 << 14              # metadata travels in 16 KiB pieces
MAX_METADATA_SIZE = 16 * 1024 * 1024  # a peer that claims more is lying (libtorrent has the same limit)

# ut_metadata message types
MD_REQUEST, MD_DATA, MD_REJECT = 0, 1, 2

# ut_pex flags
PEX_ENCRYPTION, PEX_SEED, PEX_UTP, PEX_HOLEPUNCH, PEX_OUTGOING = 0x01, 0x02, 0x04, 0x08, 0x10


# ------------------------------------------------------------------------------------------------------------------------------ handshake


def encode_ext_handshake(
    extensions: Dict[bytes, int], *, metadata_size: Optional[int] = None, listen_port: Optional[int] = None,
    client: Optional[str] = None, request_queue: Optional[int] = None, your_ip: Optional[bytes] = None,
) -> bytes:
    d: Dict[str, object] = {"m": {k: v for k, v in extensions.items()}}
    if metadata_size:
        d["metadata_size"] = metadata_size
    if listen_port:
        d["p"] = listen_port
    if client:
        d["v"] = client
    if request_queue:
        d["reqq"] = request_queue
    if your_ip:
        d["yourip"] = your_ip
    return encode(d)


def decode_ext_handshake(payload: bytes) -> dict:
    """The handshake dictionary, checked just enough that the rest of the program can trust the types:
    ``{"m": {name: id}, "metadata_size": int|None, "p": int|None, "v": str|None, "reqq": int|None, "yourip": bytes|None}``."""
    try:
        d = decode(payload)
    except BencodeError as e:
        raise ProtocolError("bad extension handshake: %s" % e) from None
    if not isinstance(d, dict):
        raise ProtocolError("extension handshake is not a dictionary")
    m = d.get(b"m", {})
    if not isinstance(m, dict):
        raise ProtocolError("'m' is not a dictionary")
    ids = {k: v for k, v in m.items() if isinstance(k, bytes) and isinstance(v, int) and not isinstance(v, bool) and 0 <= v < 256}

    def num(key: bytes) -> Optional[int]:
        v = d.get(key)
        return v if isinstance(v, int) and not isinstance(v, bool) else None

    client = d.get(b"v")
    your_ip = d.get(b"yourip")
    return {
        "m": ids,
        "metadata_size": num(b"metadata_size"),
        "p": num(b"p"),
        "v": client.decode("utf-8", "replace") if isinstance(client, bytes) else None,
        "reqq": num(b"reqq"),
        "yourip": your_ip if isinstance(your_ip, bytes) and len(your_ip) in (4, 16) else None,
    }


# ------------------------------------------------------------------------------------------------------------------------------ ut_metadata


def encode_metadata_message(msg_type: int, piece: int, *, total_size: Optional[int] = None, data: bytes = b"") -> bytes:
    """A request is ``{msg_type: 0, piece: n}``; a data message ``{msg_type: 1, piece: n, total_size: size}`` immediately followed by the
    raw bytes of the piece (not bencoded); a reject ``{msg_type: 2, piece: n}``."""
    d: Dict[str, object] = {"msg_type": msg_type, "piece": piece}
    if msg_type == MD_DATA:
        d["total_size"] = total_size
    return encode(d) + data


def decode_metadata_message(payload: bytes) -> Tuple[int, int, Optional[int], bytes]:
    """``(msg_type, piece, total_size or None, trailing data)``."""
    try:
        d, end = decode_prefix(payload)
    except BencodeError as e:
        raise ProtocolError("bad ut_metadata message: %s" % e) from None
    if not isinstance(d, dict):
        raise ProtocolError("ut_metadata message is not a dictionary")
    mt, piece, total = d.get(b"msg_type"), d.get(b"piece"), d.get(b"total_size")
    if not isinstance(mt, int) or not isinstance(piece, int) or isinstance(mt, bool) or isinstance(piece, bool) or piece < 0:
        raise ProtocolError("ut_metadata message without msg_type and piece")
    return mt, piece, total if isinstance(total, int) and not isinstance(total, bool) else None, payload[end:]


def metadata_piece_count(size: int) -> int:
    return -(-size // METADATA_PIECE)


# ------------------------------------------------------------------------------------------------------------------------------ ut_pex


def encode_pex(added: List[Tuple[str, int]], flags: List[int], dropped: List[Tuple[str, int]]) -> bytes:
    """``added`` with one flags byte each (IPv4 and IPv6 are kept apart, as BEP 11 and its IPv6 follow-up define), ``dropped`` without."""
    a4, a6, f4, f6 = [], [], bytearray(), bytearray()
    for peer, fl in zip(added, flags):
        packed4, packed6 = pack_compact_peers([peer])
        if packed4:
            a4.append(peer)
            f4.append(fl)
        elif packed6:
            a6.append(peer)
            f6.append(fl)
    d4, d6 = [], []
    for peer in dropped:
        packed4, packed6 = pack_compact_peers([peer])
        (d4 if packed4 else d6 if packed6 else []).append(peer)
    return encode({
        "added": pack_compact_peers(a4)[0], "added.f": bytes(f4), "added6": pack_compact_peers(a6)[1], "added6.f": bytes(f6),
        "dropped": pack_compact_peers(d4)[0], "dropped6": pack_compact_peers(d6)[1],
    })


def decode_pex(payload: bytes) -> Tuple[List[Tuple[Tuple[str, int], int]], List[Tuple[str, int]]]:
    """``([((host, port), flags), ...] added, [(host, port), ...] dropped)``; missing flags are 0."""
    try:
        d = decode(payload)
    except BencodeError as e:
        raise ProtocolError("bad ut_pex message: %s" % e) from None
    if not isinstance(d, dict):
        raise ProtocolError("ut_pex message is not a dictionary")

    def raw(key: bytes) -> bytes:
        v = d.get(key, b"")
        return v if isinstance(v, bytes) else b""

    added: List[Tuple[Tuple[str, int], int]] = []
    for key, fkey, v6 in ((b"added", b"added.f", False), (b"added6", b"added6.f", True)):
        peers = parse_compact_peers(raw(key), v6)
        fl = raw(fkey)
        for i, p in enumerate(peers):
            added.append((p, fl[i] if i < len(fl) else 0))
    dropped = parse_compact_peers(raw(b"dropped"), False) + parse_compact_peers(raw(b"dropped6"), True)
    return added, dropped
