import random

import pytest

from kendi_bittorrent.bencode import BencodeError, Raw, decode, decode_prefix, encode, raw_value


# the examples of BEP 3
@pytest.mark.parametrize(
    "value, wire",
    [
        (b"spam", b"4:spam"),
        (b"", b"0:"),
        (3, b"i3e"),
        (-3, b"i-3e"),
        (0, b"i0e"),
        ([b"spam", b"eggs"], b"l4:spam4:eggse"),
        ([], b"le"),
        ({b"cow": b"moo", b"spam": b"eggs"}, b"d3:cow3:moo4:spam4:eggse"),
        ({b"spam": [b"a", b"b"]}, b"d4:spaml1:a1:bee"),
        ({}, b"de"),
        (2 ** 63 + 5, b"i9223372036854775813e"),
    ],
)
def test_the_examples_of_the_specification(value, wire):
    assert encode(value) == wire
    assert decode(wire) == value


def test_encoder_sorts_keys_as_raw_bytes_and_accepts_str():
    # 'B' (0x42) sorts before 'a' (0x61); and a longer key sorts after its own prefix
    assert encode({"a": 1, "B": 2, "ab": 3}) == b"d1:Bi2e1:ai1e2:abi3ee"
    assert encode({"é": 1}) == b"d2:\xc3\xa9i1ee"
    assert encode("é") == b"2:\xc3\xa9"


def test_encoder_refuses_what_it_cannot_say():
    for bad in (True, 1.5, None, {1: 2}, {"a": 1, b"a": 2}, object()):
        with pytest.raises(BencodeError):
            encode(bad)
    deep = []
    for _ in range(150):
        deep = [deep]
    with pytest.raises(BencodeError):
        encode(deep)


@pytest.mark.parametrize(
    "bad",
    [
        b"", b"i", b"ie", b"i-e", b"i-0e", b"i03e", b"i-03e", b"i1.5e", b"i 1e", b"i+1e", b"i1", "i١e".encode(),   # integers (and an Arabic-Indic digit)
        b"4:spa", b"4spam", b":x", b"04:spam", b"-1:", b"+1:x", b"1 :x", b"99999999999999999999999999999999999999999:x",
        b"l", b"l4:spam", b"d", b"d3:cow", b"d3:cow3:moo", b"di1e3:mooe", b"d3:cowe", b"x", b"e",
        b"i1ei2e", b"4:spamx", b"le" + b"e",
        b"d1:ai1e1:ai2ee",                 # duplicate key
        b"i" + b"9" * 41 + b"e",           # absurdly long integer
    ],
)
def test_the_decoder_refuses_malformed_input(bad):
    with pytest.raises(BencodeError):
        decode(bad)


def test_unsorted_keys_are_fine_by_default_and_refused_when_strict():
    wire = b"d1:bi1e1:ai2ee"
    assert decode(wire) == {b"a": 2, b"b": 1}
    with pytest.raises(BencodeError):
        decode(wire, strict=True)
    assert decode(b"d1:ai1e1:bi2ee", strict=True) == {b"a": 1, b"b": 2}


def test_depth_limit_stops_a_nesting_bomb():
    with pytest.raises(BencodeError):
        decode(b"l" * 200 + b"e" * 200)
    assert decode(b"l" * 50 + b"e" * 50)  # a real nesting is fine


def test_decode_prefix_leaves_what_follows():
    value, end = decode_prefix(b"d8:msg_typei1ee" + b"RAWDATA")
    assert value == {b"msg_type": 1} and b"d8:msg_typei1ee"[:end] == b"d8:msg_typei1ee" and end == 15
    with pytest.raises(BencodeError):
        decode(b"d8:msg_typei1eeRAWDATA")


def test_raw_value_is_the_exact_bytes_even_when_a_reencoding_would_differ():
    info = b"d1:bi1e1:ai2ee"                   # unsorted: encode(decode(info)) would not give this back
    assert encode(decode(info)) != info
    torrent = b"d4:infod1:bi1e1:ai2ee3:zzzi5ee"
    assert raw_value(torrent, b"info") == info
    assert raw_value(torrent, b"zzz") == b"i5e"
    assert raw_value(torrent, b"nothing") is None
    with pytest.raises(BencodeError):
        raw_value(b"i5e", b"info")
    with pytest.raises(BencodeError):
        raw_value(b"d4:infoi1e4:infoi2ee", b"info")


def test_raw_passes_bencoded_bytes_through():
    assert encode({"info": Raw(b"d1:bi1e1:ai2ee"), "a": 1}) == b"d1:ai1e4:infod1:bi1e1:ai2eee"


def _random_value(rng, depth=0):
    kind = rng.randrange(4 if depth < 4 else 2)
    if kind == 0:
        return rng.choice([0, 1, -1, rng.randrange(-10 ** 6, 10 ** 6), rng.randrange(2 ** 62, 2 ** 64)])
    if kind == 1:
        return rng.randbytes(rng.randrange(0, 30))
    if kind == 2:
        return [_random_value(rng, depth + 1) for _ in range(rng.randrange(0, 5))]
    return {bytes([rng.randrange(256) for _ in range(rng.randrange(0, 6))]): _random_value(rng, depth + 1) for _ in range(rng.randrange(0, 5))}


def test_roundtrip_of_thousands_of_random_structures():
    rng = random.Random(1234)
    for _ in range(3000):
        v = _random_value(rng)
        wire = encode(v)
        assert decode(wire, strict=True) == v
        assert encode(decode(wire)) == wire        # canonical: encoding what was decoded gives the same bytes


def test_the_decoder_never_crashes_on_garbage():
    rng = random.Random(99)
    alphabet = b"ildei0123456789:-"
    for _ in range(20000):
        data = bytes(rng.choice(alphabet) for _ in range(rng.randrange(0, 40)))
        try:
            decode(data)
        except BencodeError:
            pass          # the only exception allowed
