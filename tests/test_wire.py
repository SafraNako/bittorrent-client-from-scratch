import random
import struct

import pytest

from kendi_bittorrent import wire
from kendi_bittorrent.bitfield import Bitfield
from kendi_bittorrent.bencode import encode
from kendi_bittorrent.extensions import (
    MD_DATA, MD_REQUEST, decode_ext_handshake, decode_metadata_message, decode_pex, encode_ext_handshake, encode_metadata_message,
    encode_pex, metadata_piece_count,
)


# ------------------------------------------------------------------------------------------------------------------ handshake


def test_handshake_layout_is_exactly_the_one_of_bep_3():
    ih, pid = bytes(range(20)), bytes(range(100, 120))
    data = wire.make_handshake(ih, pid, wire.make_reserved())
    assert len(data) == 68 and data[:20] == b"\x13BitTorrent protocol"
    assert data[20:28] == b"\x00\x00\x00\x00\x00\x10\x00\x04"        # extension protocol (byte 5, 0x10) and fast (byte 7, 0x04)
    assert data[28:48] == ih and data[48:] == pid
    reserved, got_ih, got_pid = wire.parse_handshake(data)
    assert (got_ih, got_pid) == (ih, pid) and wire.supports_extensions(reserved) and wire.supports_fast(reserved) and not wire.supports_dht(reserved)
    assert wire.supports_dht(wire.make_reserved(dht=True, extensions=False, fast=False))
    assert wire.make_reserved(extensions=False, fast=False) == bytes(8)


@pytest.mark.parametrize("data", [b"", b"x" * 67, b"x" * 69, b"\x12BitTorrent protocol" + b"\0" * 48, b"\x13BitTorrent protocoX" + b"\0" * 48])
def test_bad_handshakes_are_refused(data):
    with pytest.raises(wire.ProtocolError):
        wire.parse_handshake(data)


# ------------------------------------------------------------------------------------------------------------------ messages


def unframe(data: bytes) -> bytes:
    (n,) = struct.unpack(">I", data[:4])
    assert len(data) == 4 + n
    return data[4:]


@pytest.mark.parametrize(
    "encoded, mtype, payload",
    [
        (wire.choke(), wire.CHOKE, None), (wire.unchoke(), wire.UNCHOKE, None), (wire.interested(), wire.INTERESTED, None),
        (wire.not_interested(), wire.NOT_INTERESTED, None), (wire.have(7), wire.HAVE, 7), (wire.bitfield(b"\xa0\x80"), wire.BITFIELD, b"\xa0\x80"),
        (wire.request(1, 2, 16384), wire.REQUEST, (1, 2, 16384)), (wire.cancel(1, 2, 3), wire.CANCEL, (1, 2, 3)),
        (wire.piece(4, 16384, b"abc"), wire.PIECE, (4, 16384, b"abc")), (wire.port(6881), wire.PORT, 6881),
        (wire.suggest(9), wire.SUGGEST, 9), (wire.have_all(), wire.HAVE_ALL, None), (wire.have_none(), wire.HAVE_NONE, None),
        (wire.reject_request(1, 2, 3), wire.REJECT_REQUEST, (1, 2, 3)), (wire.allowed_fast(5), wire.ALLOWED_FAST, 5),
        (wire.extended(3, b"xyz"), wire.EXTENDED, (3, b"xyz")),
    ],
)
def test_every_message_encodes_and_decodes(encoded, mtype, payload):
    assert wire.decode_message(unframe(encoded)) == (mtype, payload)


def test_exact_bytes_of_a_few_messages():
    assert wire.KEEPALIVE_BYTES == b"\0\0\0\0" and wire.decode_message(b"") == (wire.KEEPALIVE, None)
    assert wire.interested() == b"\x00\x00\x00\x01\x02"
    assert wire.have(1) == b"\x00\x00\x00\x05\x04\x00\x00\x00\x01"
    assert wire.request(0, 16384, 16384) == b"\x00\x00\x00\x0d\x06" + struct.pack(">III", 0, 16384, 16384)
    assert wire.piece(2, 3, b"ab") == b"\x00\x00\x00\x0b\x07" + struct.pack(">II", 2, 3) + b"ab"
    assert wire.extended(0, b"d1:ai1ee") == b"\x00\x00\x00\x0a\x14\x00d1:ai1ee"


@pytest.mark.parametrize("body", [b"\x00x", b"\x01x", b"\x04\x00", b"\x04" + b"\0" * 5, b"\x06" + b"\0" * 11, b"\x08" + b"\0" * 13, b"\x07" + b"\0" * 7,
                                  b"\x09\x00", b"\x14", b"\x0e\x00", b"\x10" + b"\0" * 5])
def test_wrong_lengths_are_protocol_errors(body):
    with pytest.raises(wire.ProtocolError):
        wire.decode_message(body)


def test_unknown_message_types_are_passed_through_to_be_ignored():
    assert wire.decode_message(b"\x63abc") == (0x63, b"abc")


def test_decoder_survives_random_bytes():
    rng = random.Random(7)
    for _ in range(20000):
        body = rng.randbytes(rng.randrange(0, 30))
        try:
            wire.decode_message(body)
        except wire.ProtocolError:
            pass


# ------------------------------------------------------------------------------------------------------------------ fast extension


def test_allowed_fast_set_is_the_one_of_the_specification():
    """BEP 6 gives a worked example: 1313 pieces, info-hash 0xaa * 20, peer 80.4.4.200."""
    ih = b"\xaa" * 20
    assert wire.allowed_fast_set(ih, "80.4.4.200", 1313, 7) == [1059, 431, 808, 1217, 287, 376, 1188]
    assert wire.allowed_fast_set(ih, "80.4.4.200", 1313, 9) == [1059, 431, 808, 1217, 287, 376, 1188, 353, 508]
    assert wire.allowed_fast_set(ih, "80.4.4.7", 1313, 7) == wire.allowed_fast_set(ih, "80.4.4.200", 1313, 7)      # only the /24 counts
    assert wire.allowed_fast_set(ih, "80.4.5.200", 1313, 7) != wire.allowed_fast_set(ih, "80.4.4.200", 1313, 7)


def test_allowed_fast_set_edge_cases():
    ih = b"\x01" * 20
    s = wire.allowed_fast_set(ih, "1.2.3.4", 5, 10)
    assert sorted(s) == [0, 1, 2, 3, 4]                       # never more than there are pieces, no repeats
    assert wire.allowed_fast_set(ih, "::1", 100) == [] and wire.allowed_fast_set(ih, "not an ip", 100) == [] and wire.allowed_fast_set(ih, "1.2.3.4", 0) == []
    assert len(set(wire.allowed_fast_set(ih, "9.9.9.9", 10 ** 6, 10))) == 10


# ------------------------------------------------------------------------------------------------------------------ compact peers


def test_compact_peers_roundtrip_and_the_example_of_bep_23():
    assert wire.parse_compact_peers(bytes([127, 0, 0, 1, 0x1A, 0xE1])) == [("127.0.0.1", 6881)]
    peers = [("10.0.0.1", 80), ("192.168.1.2", 65535), ("2001:db8::1", 6881)]
    v4, v6 = wire.pack_compact_peers(peers)
    assert len(v4) == 12 and len(v6) == 18
    assert wire.parse_compact_peers(v4) + wire.parse_compact_peers(v6, True) == peers
    assert wire.parse_compact_peers(v4 + b"\x01\x02") == wire.parse_compact_peers(v4)            # a trailing fragment is ignored
    assert wire.parse_compact_peers(bytes([1, 2, 3, 4, 0, 0])) == []                              # port 0 is not a peer
    assert wire.pack_compact_peers([("not-an-ip", 5), ("1.2.3.4", 0), ("1.2.3.4", 70000)]) == (b"", b"")


# ------------------------------------------------------------------------------------------------------------------ bitfield


def test_bitfield_bit_order_and_counts():
    bf = Bitfield(10)
    for i in (0, 7, 8, 9):
        bf.set(i)
    assert bf.to_bytes() == b"\x81\xc0"                          # piece 0 is the high bit of byte 0
    assert list(bf) == [0, 7, 8, 9] and bf.count() == 4 and not bf.all() and not bf.none()
    assert bf.has(7) and not bf.has(1) and bf[8]
    bf.clear(7)
    assert bf.to_bytes() == b"\x80\xc0"
    assert Bitfield.full(10).to_bytes() == b"\xff\xc0" and Bitfield.full(10).all() and Bitfield(10).none() and Bitfield.full(16).to_bytes() == b"\xff\xff"
    assert bf.as_int() == 0b1000000011 and Bitfield(0).count() == 0 and Bitfield(0).as_int() == 0
    with pytest.raises(IndexError):
        bf.set(10)
    assert bf.copy() == bf and bf.copy() is not bf


def test_bitfield_from_wire_checks_length_and_spare_bits():
    assert Bitfield.from_wire(10, b"\xff\xc0").all()
    for bad in (b"\xff", b"\xff\xc0\x00", b"\xff\xc1", b"\xff\xff"):
        with pytest.raises(ValueError):
            Bitfield.from_wire(10, bad)
    assert Bitfield.from_wire(16, b"\xff\xff").all()


# ------------------------------------------------------------------------------------------------------------------ extension messages


def test_extension_handshake_roundtrip_and_hostile_input():
    payload = encode_ext_handshake({b"ut_metadata": 2, b"ut_pex": 1}, metadata_size=31235, listen_port=6881, client="x 1.0", request_queue=250, your_ip=bytes([1, 2, 3, 4]))
    d = decode_ext_handshake(payload)
    assert d == {"m": {b"ut_metadata": 2, b"ut_pex": 1}, "metadata_size": 31235, "p": 6881, "v": "x 1.0", "reqq": 250, "yourip": bytes([1, 2, 3, 4])}
    assert decode_ext_handshake(b"de")["m"] == {} and decode_ext_handshake(encode({"m": {"a": 300, "b": -1, "c": b"x", "d": 5}}))["m"] == {b"d": 5}
    for bad in (b"i1e", b"xx", encode({"m": 5})):
        with pytest.raises(wire.ProtocolError):
            decode_ext_handshake(bad)
    assert decode_ext_handshake(encode({"yourip": b"abc"}))["yourip"] is None


def test_ut_metadata_messages():
    r = encode_metadata_message(MD_REQUEST, 3)
    assert r == b"d8:msg_typei0e5:piecei3ee" and decode_metadata_message(r) == (MD_REQUEST, 3, None, b"")
    d = encode_metadata_message(MD_DATA, 1, total_size=20000, data=b"RAW\x00BYTES")
    assert d.startswith(b"d8:msg_typei1e5:piecei1e10:total_sizei20000ee") and d.endswith(b"RAW\x00BYTES")
    assert decode_metadata_message(d) == (MD_DATA, 1, 20000, b"RAW\x00BYTES")
    for bad in (b"", b"i1e", b"d3:fooi1ee", encode({"msg_type": 1, "piece": -1})):
        with pytest.raises(wire.ProtocolError):
            decode_metadata_message(bad)
    assert [metadata_piece_count(n) for n in (1, 16384, 16385, 31235)] == [1, 1, 2, 2]


def test_ut_pex_roundtrip_with_flags_and_both_families():
    added = [("1.2.3.4", 80), ("5.6.7.8", 6881), ("2001:db8::5", 7000)]
    msg = encode_pex(added, [0x02, 0x00, 0x10], [("9.9.9.9", 1), ("::2", 2)])
    got_added, got_dropped = decode_pex(msg)
    assert sorted(got_added) == sorted(zip(added, [0x02, 0x00, 0x10]))
    assert sorted(got_dropped) == [("9.9.9.9", 1), ("::2", 2)]
    assert decode_pex(b"de") == ([], [])
    assert decode_pex(encode({"added": bytes([1, 2, 3, 4, 0, 80])})) == ([(("1.2.3.4", 80), 0)], [])      # flags may be missing
    with pytest.raises(wire.ProtocolError):
        decode_pex(b"i1e")
