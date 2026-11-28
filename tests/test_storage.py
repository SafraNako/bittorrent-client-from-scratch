import hashlib
import os

import pytest

from helpers import SMALL_TREE, blob, make_tree, piece_hashes
from kendi_bittorrent.bencode import encode
from kendi_bittorrent.bitfield import Bitfield
from kendi_bittorrent.metainfo import Torrent, create_torrent
from kendi_bittorrent.storage import Storage, StorageError, wanted_pieces

PL = 16384


def make_torrent(tmp_path, spec=SMALL_TREE, piece_length=PL):
    src = tmp_path / "src"
    files = make_tree(str(src), spec)
    t = Torrent.from_bytes(create_torrent(str(src), piece_length=piece_length, exclude=()))
    stream = b"".join(files["/".join(f.path)] for f in t.files)
    return t, files, stream


def fill(storage, torrent, stream, pieces=None):
    for i in range(torrent.num_pieces) if pieces is None else pieces:
        storage.write_piece(i, stream[i * torrent.piece_length : (i + 1) * torrent.piece_length])


def test_pieces_written_become_the_files_and_check_finds_them_all(tmp_path):
    t, files, stream = make_torrent(tmp_path)
    s = Storage(t, str(tmp_path / "dl"))
    fill(s, t, stream)
    s.create_empty_files()
    s.finalize()
    for rel, data in files.items():
        with open(os.path.join(tmp_path, "dl", "src", *rel.split("/")), "rb") as fh:
            assert fh.read() == data, rel
    assert s.check().all() and all(s.verify_piece(i) for i in range(t.num_pieces))
    assert s.read(0, t.length) == stream and s.read_piece(t.num_pieces - 1) == stream[(t.num_pieces - 1) * PL :]
    s.close()


def test_a_single_file_torrent_goes_straight_into_the_save_path(tmp_path):
    src = tmp_path / "one.bin"
    src.write_bytes(blob(50000))
    t = Torrent.from_bytes(create_torrent(str(src), piece_length=PL))
    s = Storage(t, str(tmp_path / "dl"))
    fill(s, t, src.read_bytes())
    assert (tmp_path / "dl" / "one.bin").read_bytes() == src.read_bytes()


def test_check_finds_exactly_the_pieces_that_are_there_and_correct(tmp_path):
    t, _, stream = make_torrent(tmp_path)
    s = Storage(t, str(tmp_path / "dl"))
    assert s.check().none()                                       # nothing on disk
    fill(s, t, stream, pieces=[1, 3, 4])
    assert list(s.check()) == [1, 3, 4]
    # corrupt one byte of piece 3: it drops out, the others stay
    s.write(3 * PL + 10, bytes([stream[3 * PL + 10] ^ 0xFF]))
    assert list(s.check()) == [1, 4] and not s.verify_piece(3)
    # a restriction to some pieces
    assert list(s.check(only=Bitfield.from_wire(t.num_pieces, bytes([0b01000000]) + bytes((t.num_pieces + 7) // 8 - 1)))) == [1]
    seen = []
    s.check(progress=lambda d, n: seen.append((d, n)))
    assert seen[-1] == (t.num_pieces, t.num_pieces)


def test_a_truncated_file_loses_its_pieces_without_being_read_past_its_end(tmp_path):
    t, _, stream = make_torrent(tmp_path)
    s = Storage(t, str(tmp_path / "dl"))
    fill(s, t, stream)
    s.close()
    path = s.paths[0]
    with open(path, "r+b") as fh:
        fh.truncate(20000)                       # a.bin was 40000 bytes: piece 0 survives, piece 1 and the end of piece 2 are gone
    s2 = Storage(t, str(tmp_path / "dl"))
    have = s2.check()
    assert have.has(0) and not have.has(1) and not have.has(2)


def test_read_strict_and_lenient_for_missing_data(tmp_path):
    t, _, stream = make_torrent(tmp_path)
    s = Storage(t, str(tmp_path / "dl"))
    assert s.read(0, 100) == bytes(100) and s.read(0, 100, strict=True) is None
    fill(s, t, stream, pieces=[0])
    assert s.read(0, 100, strict=True) == stream[:100]


def test_write_validates_the_piece_size(tmp_path):
    t, _, stream = make_torrent(tmp_path)
    s = Storage(t, str(tmp_path / "dl"))
    with pytest.raises(ValueError):
        s.write_piece(0, b"short")


def test_many_files_with_few_open_descriptors(tmp_path):
    spec = {"f%02d" % i: 5000 + i for i in range(30)}
    t, files, stream = make_torrent(tmp_path, spec, piece_length=PL)
    s = Storage(t, str(tmp_path / "dl"), max_open=3)
    fill(s, t, stream)
    assert len(s._fds) <= 3
    assert s.check().all()


def test_padding_files_are_never_written_and_read_as_zeros(tmp_path):
    a, b = blob(10, 1), blob(10, 2)
    stream = a + bytes(6) + b                                 # 26 bytes: a, a pad file of 6 zero bytes, then b
    info = {"name": "d", "piece length": 16, "pieces": piece_hashes(stream, 16),
            "files": [{"length": 10, "path": ["a"]}, {"length": 6, "path": [".pad", "6"], "attr": "p"}, {"length": 10, "path": ["b"]}]}
    t = Torrent.from_bytes(encode({"info": info}))
    s = Storage(t, str(tmp_path / "dl"))
    fill(s, t, stream)
    assert sorted(os.listdir(tmp_path / "dl" / "d")) == ["a", "b"]            # no .pad folder
    assert (tmp_path / "dl" / "d" / "a").read_bytes() == a and (tmp_path / "dl" / "d" / "b").read_bytes() == b
    assert s.check().all() and s.read(8, 10) == a[8:] + bytes(6) + b[:2]


def test_zero_length_files_are_created(tmp_path):
    t, _, _ = make_torrent(tmp_path)
    s = Storage(t, str(tmp_path / "dl"))
    s.create_empty_files()
    assert (tmp_path / "dl" / "src" / "dir" / "empty").exists() and (tmp_path / "dl" / "src" / "dir" / "empty").stat().st_size == 0


def test_a_symbolic_link_cannot_lead_the_download_out_of_its_folder(tmp_path):
    t, _, stream = make_torrent(tmp_path)
    outside = tmp_path / "outside"
    outside.mkdir()
    dl = tmp_path / "dl"
    dl.mkdir()
    os.symlink(str(outside), str(dl / "src"))              # dl/src (the torrent's folder) is a link to somewhere else
    s = Storage(t, str(dl))
    with pytest.raises(StorageError):
        fill(s, t, stream)
    assert os.listdir(outside) == []


def test_finalize_makes_files_the_exact_length(tmp_path):
    t, _, stream = make_torrent(tmp_path)
    s = Storage(t, str(tmp_path / "dl"))
    s.create_empty_files()
    fill(s, t, stream)
    with open(s.paths[1], "ab") as fh:
        fh.write(b"extra")
    s.finalize()
    assert [os.path.getsize(p) for p in s.paths] == [f.length for f in t.files]


def test_fast_resume_roundtrip_and_every_way_it_goes_stale(tmp_path):
    t, _, stream = make_torrent(tmp_path)
    s = Storage(t, str(tmp_path / "dl"))
    assert s.load_resume() is None                                  # nothing saved
    fill(s, t, stream, pieces=[0, 2])
    have = Bitfield(t.num_pieces)
    have.set(0)
    have.set(2)
    s.save_resume(have, uploaded=5, downloaded=7)
    got = s.load_resume()
    assert got is not None and got[0] == have and got[1:] == (5, 7)
    s.write(0, stream[:1])                                          # rewriting even the same byte changes the modification time...
    st = os.stat(s.paths[0])
    os.utime(s.paths[0], ns=(st.st_atime_ns, st.st_mtime_ns + 5_000_000_000))
    assert s.load_resume() is None                                  # ...so the saved state is not trusted
    s.save_resume(have)
    assert s.load_resume() is not None
    os.remove(s.paths[0])
    assert s.load_resume() is None                                  # a file that went away
    with open(s.resume_path(), "w") as fh:
        fh.write("{not json")
    assert s.load_resume() is None


def test_resume_of_another_torrent_is_not_used(tmp_path):
    t, _, stream = make_torrent(tmp_path)
    s = Storage(t, str(tmp_path / "dl"))
    fill(s, t, stream, pieces=[0])
    h = Bitfield(t.num_pieces)
    h.set(0)
    s.save_resume(h)
    other = Torrent.from_bytes(encode({"info": {"name": "src", "piece length": PL, "length": 5, "pieces": hashlib.sha1(b"x").digest()}}))
    s2 = Storage(other, str(tmp_path / "dl"))
    os.replace(s.resume_path(), s2.resume_path())                    # put the file where the other torrent would look
    assert s2.load_resume() is None


def test_wanted_pieces_for_file_selection_and_piece_ranges(tmp_path):
    t, _, _ = make_torrent(tmp_path)
    idx = {f.path: i for i, f in enumerate(t.files)}
    assert wanted_pieces(t).all()
    only_a = wanted_pieces(t, [idx[("a.bin",)]])
    assert list(only_a) == list(t.pieces_of_file(idx[("a.bin",)]))
    both = wanted_pieces(t, [idx[("a.bin",)], idx[("z.bin",)]])
    assert set(both) == set(t.pieces_of_file(idx[("a.bin",)])) | set(t.pieces_of_file(idx[("z.bin",)]))
    assert list(wanted_pieces(t, None, (2, 4))) == [2, 3, 4] and list(wanted_pieces(t, None, (t.num_pieces - 1, 99))) == [t.num_pieces - 1]
    assert wanted_pieces(t, [idx[("dir", "empty")]]).none()
