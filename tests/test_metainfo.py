import hashlib

import pytest

from helpers import SMALL_TREE, blob, make_tree, piece_hashes
from kendi_bittorrent.bencode import decode, encode
from kendi_bittorrent.metainfo import Torrent, TorrentError, auto_piece_length, build_magnet, create_torrent, parse_magnet

PL = 16384


def info_dict(**over):
    d = {"name": "x", "piece length": PL, "length": 5, "pieces": hashlib.sha1(b"hello").digest()}
    d.update(over)
    return {k: v for k, v in d.items() if v is not None}


def wrap(info, **top):
    return encode({"info": info, **top})


# ------------------------------------------------------------------------------------------------------------------ reading what is written by hand


def test_a_single_file_torrent_written_by_hand():
    raw = b"d4:infod6:lengthi5e4:name5:hello12:piece lengthi16384e6:pieces20:" + hashlib.sha1(b"hello").digest() + b"ee"
    t = Torrent.from_bytes(raw)
    assert (t.name, t.length, t.piece_length, t.num_pieces, t.multi_file) == ("hello", 5, 16384, 1, False)
    info_bytes = raw[len(b"d4:info"):-1]
    assert t.raw_info == info_bytes
    assert t.info_hash == hashlib.sha1(info_bytes).digest()        # the hash of the bytes as they stand in the file
    assert t.piece_hash(0) == hashlib.sha1(b"hello").digest()
    assert t.files[0].path == ("hello",) and t.piece_size(0) == 5
    assert t.trackers == ()


def test_info_hash_is_of_the_bytes_in_the_file_not_of_a_reencoding():
    pieces = hashlib.sha1(b"hello").digest()
    info = b"d6:lengthi5e4:name5:hello6:pieces20:" + pieces + b"12:piece lengthi16384ee"       # keys NOT in sorted order
    raw = b"d4:info" + info + b"e"
    t = Torrent.from_bytes(raw)
    assert t.info_hash == hashlib.sha1(info).digest()
    assert t.info_hash != hashlib.sha1(encode(decode(info))).digest()
    assert Torrent.from_bytes(t.to_bytes()).info_hash == t.info_hash        # and writing it out again keeps it


def test_trackers_announce_list_wins_over_announce_and_bad_urls_are_dropped():
    t = Torrent.from_bytes(wrap(info_dict(), announce="http://a/announce", **{"announce-list": [["udp://b:1/x", "ftp://no", "http://c/a"], [], ["https://d/a"]]}))
    assert t.trackers == (("udp://b:1/x", "http://c/a"), ("https://d/a",))
    assert Torrent.from_bytes(wrap(info_dict(), announce="http://a/announce")).trackers == (("http://a/announce",),)
    assert Torrent.from_bytes(wrap(info_dict(), announce="gopher://x")).trackers == ()
    t = Torrent.from_bytes(wrap(info_dict(), **{"url-list": ["http://w/f", "ftp://w", b"https://v/"], "comment": "hi", "created by": "me", "creation date": 7}))
    assert t.web_seeds == ("http://w/f", "https://v/") and (t.comment, t.created_by, t.creation_date) == ("hi", "me", 7)


def test_private_flag_and_utf8_name_keys():
    assert Torrent.from_bytes(wrap(info_dict(private=1))).private is True
    assert Torrent.from_bytes(wrap(info_dict(private=0))).private is False
    t = Torrent.from_bytes(wrap(info_dict(**{"name": b"\xff\xfe", "name.utf-8": "çay"})))
    assert t.name == "çay"
    t = Torrent.from_bytes(wrap(info_dict(name="café".encode("latin-1"))))
    assert "caf" in t.name                        # not valid UTF-8: replaced, not a crash


def test_multi_file_layout_and_spans():
    p = hashlib.sha1(b"x").digest() * 3
    info = {"name": "d", "piece length": 10, "pieces": p, "files": [
        {"length": 4, "path": ["a"]}, {"length": 0, "path": ["e"]}, {"length": 8, "path": ["s", "b"]}, {"length": 15, "path": ["c"]}]}
    t = Torrent.from_bytes(wrap(info))
    assert [(f.path, f.offset, f.length) for f in t.files] == [(("a",), 0, 4), (("e",), 4, 0), (("s", "b"), 4, 8), (("c",), 12, 15)]
    assert t.length == 27 and t.num_pieces == 3 and t.piece_size(2) == 7
    assert t.spans(0, 10) == [(0, 0, 4), (2, 0, 6)]                           # piece 0: all of a, then 6 bytes of s/b; e (empty) is skipped
    assert t.spans(10, 10) == [(2, 6, 2), (3, 0, 8)]
    assert t.piece_spans(2) == [(3, 8, 7)]
    assert t.spans(3, 0) == [] and t.spans(27, 0) == []
    assert list(t.pieces_of_file(0)) == [0] and list(t.pieces_of_file(1)) == [] and list(t.pieces_of_file(2)) == [0, 1] and list(t.pieces_of_file(3)) == [1, 2]
    with pytest.raises(ValueError):
        t.spans(20, 10)


def test_padding_files_are_kept_in_the_layout_and_flagged():
    p = hashlib.sha1(b"x").digest() * 2
    info = {"name": "d", "piece length": 16, "pieces": p, "files": [
        {"length": 10, "path": ["a"]}, {"length": 6, "path": [".pad", "6"], "attr": "p"}, {"length": 10, "path": ["b"]}, {"length": 0, "path": [".pad", "0"], "attr": "p"}]}
    t = Torrent.from_bytes(wrap(info))
    assert [f.padding for f in t.files] == [False, True, False, True]
    assert t.files[2].offset == 16 and t.length == 26


def test_hybrid_v1_v2_torrents_are_read_by_their_v1_half_and_v2_only_is_refused():
    t = Torrent.from_bytes(wrap(info_dict(**{"meta version": 2, "file tree": {"x": {"": {"length": 5, "pieces root": b"\0" * 32}}}})))
    assert t.hybrid is True
    with pytest.raises(TorrentError, match="v2"):
        Torrent.from_bytes(wrap({"name": "x", "piece length": PL, "meta version": 2, "file tree": {}}))


# ------------------------------------------------------------------------------------------------------------------ hostile torrents


@pytest.mark.parametrize("name", ["..", ".", "", "a/b", "../x", "x\0y"])
def test_a_bad_name_is_refused(name):
    with pytest.raises(TorrentError):
        Torrent.from_bytes(wrap(info_dict(name=name)))


@pytest.mark.parametrize("path", [["..", "x"], ["a", ".."], [""], ["."], ["a/b"], ["a\0"], [], "str", [1]])
def test_a_bad_path_in_a_file_list_is_refused(path):
    info = {"name": "d", "piece length": PL, "pieces": hashlib.sha1(b"x").digest(), "files": [{"length": 1, "path": path}]}
    with pytest.raises(TorrentError):
        Torrent.from_bytes(wrap(info))


def test_the_same_path_twice_or_a_file_that_is_also_a_folder_is_refused():
    base = {"name": "d", "piece length": PL, "pieces": hashlib.sha1(b"x").digest()}
    for files in (
        [{"length": 1, "path": ["a"]}, {"length": 1, "path": ["a"]}],
        [{"length": 1, "path": ["a"]}, {"length": 1, "path": ["a", "b"]}],
        [{"length": 1, "path": ["a", "b"]}, {"length": 1, "path": ["a"]}],
    ):
        with pytest.raises(TorrentError):
            Torrent.from_bytes(wrap({**base, "files": files}))


@pytest.mark.parametrize(
    "info",
    [
        info_dict(**{"piece length": 0}), info_dict(**{"piece length": -5}), info_dict(**{"piece length": 1 << 31}), info_dict(**{"piece length": b"x"}),
        info_dict(pieces=b"x" * 19), info_dict(pieces=b"x" * 40),            # not a multiple of 20 / wrong piece count
        info_dict(length=-1), info_dict(length=0), info_dict(length=b"5"), info_dict(length=None),
        info_dict(pieces=None), info_dict(name=None), info_dict(name=5),
        info_dict(length=None, files=[]), info_dict(length=None, files=5), info_dict(length=None, files=[5]),
        info_dict(length=None, files=[{"length": -1, "path": ["a"]}]),
    ],
)
def test_malformed_info_dictionaries_are_refused(info):
    with pytest.raises(TorrentError):
        Torrent.from_bytes(wrap(info))


@pytest.mark.parametrize("data", [b"", b"i5e", b"le", b"de", b"d4:infoi1ee", b"d4:infoleee", b"d4:info", b"\x00\x01\x02", b"d4:infod4:name1:xee"])
def test_things_that_are_not_torrents_are_refused_with_torrenterror(data):
    with pytest.raises(TorrentError):
        Torrent.from_bytes(data)


def test_a_torrent_file_that_is_too_big_is_refused(tmp_path):
    p = tmp_path / "big.torrent"
    with open(p, "wb") as fh:
        fh.truncate(65 * 1024 * 1024)
    with pytest.raises(TorrentError, match="too big"):
        Torrent.from_file(str(p))


# ------------------------------------------------------------------------------------------------------------------ making torrents


def test_create_single_file_matches_an_independent_hash(tmp_path):
    data = blob(100_000, seed=5)
    f = tmp_path / "one.bin"
    f.write_bytes(data)
    raw = create_torrent(str(f), piece_length=PL, trackers=["http://t.example/announce"], comment="c", creation_date=1)
    t = Torrent.from_bytes(raw)
    assert t.piece_hashes == piece_hashes(data, PL)                       # SHA-1 computed here with hashlib
    assert (t.name, t.length, t.num_pieces, t.multi_file) == ("one.bin", 100_000, 7, False)
    assert t.piece_size(6) == 100_000 - 6 * PL
    assert t.trackers == (("http://t.example/announce",)) or t.trackers == (("http://t.example/announce",),)
    assert t.info_hash == hashlib.sha1(encode({"name": "one.bin", "length": 100_000, "piece length": PL, "pieces": piece_hashes(data, PL)})).digest()


def test_create_directory_sorts_files_and_hashes_across_file_boundaries(tmp_path):
    root = tmp_path / "tree"
    files = make_tree(str(root), SMALL_TREE)
    raw = create_torrent(str(root), piece_length=PL, exclude=())
    t = Torrent.from_bytes(raw)
    order = [f.path for f in t.files]
    assert order == [("a.bin",), ("dir", "b.bin"), ("dir", "empty"), ("dir", "sub", "c.txt"), ("z.bin",)]
    stream = b"".join(files["/".join(p)] for p in order)
    assert t.length == len(stream) and t.piece_hashes == piece_hashes(stream, PL)
    assert [f.length for f in t.files] == [40000, 70001, 0, 1, 33333]
    assert create_torrent(str(root), piece_length=PL, exclude=()) == raw   # reproducible: same input, same bytes, same info-hash


def test_create_options_private_web_seeds_name_exclude_and_progress(tmp_path):
    root = tmp_path / "t"
    make_tree(str(root), {"a": 100, ".DS_Store": 10, "keep.txt": 20})
    seen = []
    raw = create_torrent(str(root), piece_length=64, private=True, web_seeds=["http://w/"], name="renamed", trackers=[["udp://a:1", "http://b/"], ["http://c/"]],
                         progress=lambda done, total: seen.append((done, total)))
    t = Torrent.from_bytes(raw)
    assert t.private and t.name == "renamed" and t.web_seeds == ("http://w/",)
    assert [f.path for f in t.files] == [("a",), ("keep.txt",)]
    assert t.trackers == (("udp://a:1", "http://b/"), ("http://c/",))
    assert seen[-1] == (120, 120) and seen == sorted(seen)


def test_create_errors(tmp_path):
    with pytest.raises(TorrentError):
        create_torrent(str(tmp_path / "missing"))
    (tmp_path / "empty_dir").mkdir()
    with pytest.raises(TorrentError):
        create_torrent(str(tmp_path / "empty_dir"))
    (tmp_path / "zero").write_bytes(b"")
    with pytest.raises(TorrentError):
        create_torrent(str(tmp_path / "zero"))


def test_auto_piece_length_keeps_the_piece_count_reasonable():
    assert auto_piece_length(1) == 16384
    for total in (10 ** 6, 10 ** 8, 10 ** 10, 10 ** 12):
        pl = auto_piece_length(total)
        assert pl & (pl - 1) == 0 and 16384 <= pl <= 16 << 20
        assert total // pl <= 2000 or pl == 16 << 20


def test_to_bytes_roundtrip_keeps_everything(tmp_path):
    f = tmp_path / "x"
    f.write_bytes(blob(50000, 2))
    raw = create_torrent(str(f), piece_length=PL, trackers=[["http://a/", "http://b/"], ["udp://c:9"]], web_seeds=["http://w/"], comment="note", creation_date=123)
    t = Torrent.from_bytes(raw)
    t2 = Torrent.from_bytes(t.to_bytes())
    assert t2 == t and t2.to_bytes() == t.to_bytes()


# ------------------------------------------------------------------------------------------------------------------ magnet links


H = bytes(range(20))


def test_magnet_roundtrip_and_both_hash_encodings():
    uri = build_magnet(H, "My File (1).iso", ["http://t/announce?x=1", "udp://u:80"], [("1.2.3.4", 5), ("::1", 6)])
    m = parse_magnet(uri)
    assert (m.info_hash, m.name, m.trackers, m.peers) == (H, "My File (1).iso", ("http://t/announce?x=1", "udp://u:80"), (("1.2.3.4", 5), ("::1", 6)))
    import base64
    b32 = base64.b32encode(H).decode()
    assert parse_magnet("magnet:?xt=urn:btih:" + b32.lower()).info_hash == H
    assert parse_magnet("MAGNET:?XT=urn:BTIH:" + H.hex().upper()).info_hash == H
    assert parse_magnet("magnet:?xt=urn:btih:%s&dn=a+b&tr=http%%3A%%2F%%2Fx%%2F&tr=http%%3A%%2F%%2Fx%%2F&ws=http://w/" % H.hex()) == \
        parse_magnet("magnet:?xt=urn:btih:%s&dn=a%%20b&tr=http://x/&ws=http://w/" % H.hex())


@pytest.mark.parametrize("uri", ["http://x", "magnet:?dn=x", "magnet:?xt=urn:btih:zz", "magnet:?xt=urn:btih:" + "g" * 40, "magnet:?xt=urn:btih:abc", "magnet:?xt=urn:btmh:1220" + "ab" * 32, ""])
def test_unusable_magnet_links_are_refused(uri):
    with pytest.raises(TorrentError):
        parse_magnet(uri)


def test_hybrid_magnet_with_both_hashes_uses_the_v1_one():
    uri = "magnet:?xt=urn:btmh:1220" + "ab" * 32 + "&xt=urn:btih:" + H.hex()
    assert parse_magnet(uri).info_hash == H


def test_torrent_magnet_has_the_hash_and_the_trackers(tmp_path):
    f = tmp_path / "f"
    f.write_bytes(blob(100))
    t = Torrent.from_bytes(create_torrent(str(f), trackers=["http://t/a"]))
    m = parse_magnet(t.magnet())
    assert m.info_hash == t.info_hash and m.trackers == ("http://t/a",) and m.name == "f"
    assert parse_magnet(t.magnet(trackers=False)).trackers == ()
