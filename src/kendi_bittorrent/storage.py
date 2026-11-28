"""Where the bytes of a torrent live on disk: a stream of pieces mapped onto files, read and written at offsets, verified, and re-checked.

A piece is just a range of the stream, so it may span several files and a file may span many pieces; :meth:`Torrent.spans` does the
arithmetic and this module does the I/O.  Files are created when first written to and grow as pieces land (sparse where the file system
allows); BEP 47 padding files are never stored and read as zeros.  The names come from a stranger's .torrent, so every path is checked to
stay inside the download folder, symbolic links included.
"""
from __future__ import annotations

import hashlib
import json
import os
import threading
from collections import OrderedDict
from typing import Callable, Dict, List, Optional, Tuple

from .bitfield import Bitfield
from .metainfo import Torrent

_BINARY = getattr(os, "O_BINARY", 0)
MAX_OPEN_FILES = 48
RESUME_DIR = ".bt-resume"


class StorageError(OSError):
    pass


class Storage:
    def __init__(self, torrent: Torrent, save_path: str, *, max_open: int = MAX_OPEN_FILES) -> None:
        self.torrent = torrent
        self.save_path = os.path.abspath(save_path)
        self._real_root = os.path.realpath(self.save_path)
        self.paths: List[Optional[str]] = []
        for f in torrent.files:
            if f.padding:
                self.paths.append(None)
                continue
            rel = (torrent.name,) + f.path if torrent.multi_file else f.path
            full = os.path.normpath(os.path.join(self.save_path, *rel))
            if os.path.commonpath([self.save_path, full]) != self.save_path:
                raise StorageError("the path %s leaves the download folder" % "/".join(rel))
            self.paths.append(full)
        self._fds: "OrderedDict[int, int]" = OrderedDict()
        self._max_open = max_open
        self._lock = threading.RLock()

    # -------------------------------------------------------------------------------------------------- files
    def _open(self, index: int, create: bool) -> Optional[int]:
        with self._lock:
            fd = self._fds.get(index)
            if fd is not None:
                self._fds.move_to_end(index)
                return fd
            path = self.paths[index]
            assert path is not None
            if create:
                parent = os.path.dirname(path)
                os.makedirs(parent, exist_ok=True)
                if os.path.commonpath([self._real_root, os.path.realpath(parent)]) != self._real_root:
                    raise StorageError("%s resolves outside the download folder (a symbolic link?)" % path)
                flags = os.O_RDWR | os.O_CREAT
            else:
                if not os.path.isfile(path):
                    return None
                flags = os.O_RDWR if os.access(path, os.W_OK) else os.O_RDONLY
            fd = os.open(path, flags | _BINARY, 0o644)
            self._fds[index] = fd
            while len(self._fds) > self._max_open:
                _, old = self._fds.popitem(last=False)
                os.close(old)
            return fd

    def close(self) -> None:
        with self._lock:
            for fd in self._fds.values():
                try:
                    os.close(fd)
                except OSError:
                    pass
            self._fds.clear()

    def create_empty_files(self) -> None:
        """Zero-length files own no bytes in any piece, so nothing would ever create them: do it up front."""
        for i, f in enumerate(self.torrent.files):
            if f.length == 0 and self.paths[i] is not None and not os.path.exists(self.paths[i]):  # type: ignore[arg-type]
                self._open(i, True)

    def file_sizes(self) -> List[int]:
        out = []
        for p in self.paths:
            try:
                out.append(os.path.getsize(p) if p else 0)
            except OSError:
                out.append(0)
        return out

    # -------------------------------------------------------------------------------------------------- bytes
    def read(self, offset: int, length: int, *, strict: bool = False) -> Optional[bytes]:
        """``length`` bytes of the stream from ``offset``.  A byte that is not on disk (file missing or too short) reads as zero, unless
        ``strict``, in which case the whole read is ``None``."""
        chunks: List[bytes] = []
        for fi, foff, n in self.torrent.spans(offset, length):
            if self.paths[fi] is None:
                chunks.append(bytes(n))
                continue
            fd = self._open(fi, False)
            data = b""
            if fd is not None:
                data = _pread(fd, n, foff)
            if len(data) < n:
                if strict:
                    return None
                data += bytes(n - len(data))
            chunks.append(data)
        return b"".join(chunks)

    def write(self, offset: int, data: bytes) -> None:
        pos = 0
        for fi, foff, n in self.torrent.spans(offset, len(data)):
            if self.paths[fi] is None:
                pos += n
                continue
            fd = self._open(fi, True)
            assert fd is not None
            _pwrite(fd, data[pos : pos + n], foff)
            pos += n

    def read_piece(self, index: int) -> bytes:
        got = self.read(index * self.torrent.piece_length, self.torrent.piece_size(index))
        assert got is not None
        return got

    def write_piece(self, index: int, data: bytes) -> None:
        if len(data) != self.torrent.piece_size(index):
            raise ValueError("piece %d is %d bytes, not %d" % (index, len(data), self.torrent.piece_size(index)))
        self.write(index * self.torrent.piece_length, data)

    def verify_piece(self, index: int) -> bool:
        data = self.read(index * self.torrent.piece_length, self.torrent.piece_size(index), strict=True)
        return data is not None and hashlib.sha1(data).digest() == self.torrent.piece_hash(index)

    def check(self, progress: Optional[Callable[[int, int], None]] = None, only: Optional[Bitfield] = None) -> Bitfield:
        """Which pieces are on disk and correct: every piece is read and hashed.  A piece that reaches past the end of a file that is too
        short is skipped without being read, so checking a folder with little in it is fast.  ``only`` limits the check to some pieces."""
        t = self.torrent
        have = Bitfield(t.num_pieces)
        sizes = self.file_sizes()
        for i in range(t.num_pieces):
            if progress and (i % 64 == 0 or i == t.num_pieces - 1):
                progress(i + 1, t.num_pieces)
            if only is not None and not only.has(i):
                continue
            if any(self.paths[fi] is not None and foff + n > sizes[fi] for fi, foff, n in t.piece_spans(i)):
                continue
            if self.verify_piece(i):
                have.set(i)
        return have

    def finalize(self) -> None:
        """Called when everything is downloaded: make every file exactly as long as it should be."""
        for i, f in enumerate(self.torrent.files):
            if self.paths[i] is None:
                continue
            fd = self._open(i, True)
            assert fd is not None
            if os.fstat(fd).st_size != f.length:
                os.ftruncate(fd, f.length)

    # -------------------------------------------------------------------------------------------------- fast resume
    def resume_path(self) -> str:
        return os.path.join(self.save_path, RESUME_DIR, self.torrent.info_hash_hex + ".json")

    def save_resume(self, have: Bitfield, uploaded: int = 0, downloaded: int = 0) -> None:
        """Remember which pieces are done, together with the size and modification time of every file, so that the next start can skip
        the full re-hash when nothing has touched the files since."""
        with self._lock:
            for fd in self._fds.values():
                try:
                    os.fsync(fd)
                except OSError:
                    pass
        state = {"info_hash": self.torrent.info_hash_hex, "have": have.to_bytes().hex(), "pieces": have.size, "uploaded": uploaded, "downloaded": downloaded,
                 "files": [_stat_pair(p) for p in self.paths]}
        path = self.resume_path()
        os.makedirs(os.path.dirname(path), exist_ok=True)
        tmp = path + ".tmp"
        with open(tmp, "w") as fh:
            json.dump(state, fh)
        os.replace(tmp, path)

    def load_resume(self) -> Optional[Tuple[Bitfield, int, int]]:
        """``(have, uploaded, downloaded)`` if a resume file exists and every file is exactly as it was when it was written; else ``None``
        (and the caller checks the files properly)."""
        try:
            with open(self.resume_path()) as fh:
                state = json.load(fh)
            if state["info_hash"] != self.torrent.info_hash_hex or state["pieces"] != self.torrent.num_pieces:
                return None
            if [list(x) if x else None for x in state["files"]] != [list(_stat_pair(p)) if _stat_pair(p) else None for p in self.paths]:
                return None
            return Bitfield.from_wire(self.torrent.num_pieces, bytes.fromhex(state["have"])), int(state["uploaded"]), int(state["downloaded"])
        except (OSError, ValueError, KeyError, TypeError):
            return None


def _stat_pair(path: Optional[str]) -> Optional[Tuple[int, int]]:
    if path is None:
        return None
    try:
        st = os.stat(path)
    except OSError:
        return (-1, -1)
    return (st.st_size, st.st_mtime_ns)


def _pread(fd: int, n: int, offset: int) -> bytes:
    if hasattr(os, "pread"):
        out = bytearray()
        while len(out) < n:
            chunk = os.pread(fd, n - len(out), offset + len(out))
            if not chunk:
                break
            out += chunk
        return bytes(out)
    os.lseek(fd, offset, os.SEEK_SET)  # pragma: no cover  (Windows)
    return os.read(fd, n)


def _pwrite(fd: int, data: bytes, offset: int) -> None:
    if hasattr(os, "pwrite"):
        view = memoryview(data)
        done = 0
        while done < len(data):
            done += os.pwrite(fd, view[done:], offset + done)
        return
    os.lseek(fd, offset, os.SEEK_SET)  # pragma: no cover  (Windows)
    os.write(fd, data)


def wanted_pieces(torrent: Torrent, selected_files: Optional[List[int]] = None, piece_range: Optional[Tuple[int, int]] = None) -> Bitfield:
    """The pieces to download: those that hold bytes of the selected files (all by default), restricted to ``piece_range = (first, last)``
    (inclusive) when given.  A piece shared by a selected and an unselected file is wanted, so the neighbour gets a few bytes it did not ask for."""
    wanted = Bitfield(torrent.num_pieces)
    if selected_files is None:
        selected_files = list(range(len(torrent.files)))
    for fi in selected_files:
        if torrent.files[fi].padding:
            continue
        for p in torrent.pieces_of_file(fi):
            wanted.set(p)
    if piece_range is not None:
        first, last = piece_range
        for p in list(wanted):
            if p < first or p > last:
                wanted.clear(p)
    return wanted


def describe(torrent: Torrent, have: Bitfield) -> Dict[str, int]:
    done = sum(torrent.piece_size(i) for i in have)
    return {"bytes": done, "total": torrent.length, "pieces": have.count(), "total_pieces": torrent.num_pieces}
