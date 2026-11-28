"""A .torrent file ("metainfo", BEP 3 with 12, 19, 27 and 47) and a magnet link (BEP 9): reading them, making them, hashing them.

A torrent describes *one stream of bytes* cut into equal pieces, with the SHA-1 of each piece.  A single file is that stream; a directory
is its files laid end to end in the order of the list, and a piece may straddle two files (or ten).  Everything else (trackers, comments)
is optional; the 20-byte **info-hash**, the SHA-1 of the ``info`` dictionary exactly as written, is the name of the torrent in the swarm.
"""
from __future__ import annotations

import base64
import bisect
import fnmatch
import hashlib
import os
from dataclasses import dataclass, field
from typing import Callable, Dict, Iterable, List, Optional, Sequence, Tuple, Union
from urllib.parse import parse_qsl, quote, urlsplit

from .bencode import BencodeError, Raw, decode, encode, raw_value

MAX_TORRENT_BYTES = 64 * 1024 * 1024     # a .torrent bigger than this is not a .torrent
MAX_PIECES = 1 << 22                     # 4 million pieces (80 MB of hashes) is already absurd
MAX_FILES = 1 << 20
MAX_PIECE_LENGTH = 1 << 30
VERSION_TAG = "kendi-bittorrent 0.1"


class TorrentError(ValueError):
    """The bytes are bencoded but not a usable torrent (or a magnet link that cannot be used)."""


# ------------------------------------------------------------------------------------------------------------------------------ the model


@dataclass(frozen=True)
class FileEntry:
    path: Tuple[str, ...]      # the path components below the torrent's directory (a single-file torrent: just its name)
    length: int
    offset: int                # where this file starts in the byte stream of the whole torrent
    padding: bool = False      # BEP 47 pad file: its bytes are zeros that exist only to align the next file to a piece; never stored

    @property
    def end(self) -> int:
        return self.offset + self.length


@dataclass(frozen=True)
class Torrent:
    name: str
    piece_length: int
    piece_hashes: bytes                       # 20 bytes per piece, concatenated, as in the file
    files: Tuple[FileEntry, ...]
    length: int                               # the sum of the file lengths: the size of the byte stream
    info_hash: bytes                          # SHA-1 of ``raw_info``
    raw_info: bytes                           # the info dictionary exactly as it was written
    multi_file: bool
    trackers: Tuple[Tuple[str, ...], ...] = ()   # BEP 12 tiers
    web_seeds: Tuple[str, ...] = ()
    private: bool = False
    comment: Optional[str] = None
    created_by: Optional[str] = None
    creation_date: Optional[int] = None
    hybrid: bool = False                      # also a BitTorrent v2 torrent; only its v1 half is used here
    starts: Tuple[int, ...] = field(default=(), repr=False, compare=False)   # file offsets, for bisect

    # -------------------------------------------------------------------------------------------------- reading
    @staticmethod
    def from_bytes(data: bytes) -> "Torrent":
        if len(data) > MAX_TORRENT_BYTES:
            raise TorrentError("a .torrent of %d bytes is too big" % len(data))
        try:
            root = decode(data)
            raw_info = raw_value(data, b"info")
        except BencodeError as e:
            raise TorrentError("not a .torrent file: %s" % e) from None
        if not isinstance(root, dict):
            raise TorrentError("not a .torrent file: the top level is not a dictionary")
        if raw_info is None:
            raise TorrentError("no 'info' dictionary")
        return _build(raw_info, root)

    @staticmethod
    def from_file(path: Union[str, "os.PathLike[str]"]) -> "Torrent":
        size = os.stat(path).st_size
        if size > MAX_TORRENT_BYTES:
            raise TorrentError("%s is %d bytes: too big for a .torrent" % (path, size))
        with open(path, "rb") as fh:
            return Torrent.from_bytes(fh.read())

    @staticmethod
    def from_info(raw_info: bytes, *, trackers: Sequence[Sequence[str]] = (), web_seeds: Sequence[str] = ()) -> "Torrent":
        """A torrent from the bare ``info`` dictionary (what a magnet link's peers send, BEP 9) plus what the link itself carried."""
        root: Dict[bytes, object] = {}
        if trackers:
            root[b"announce-list"] = [[t.encode() for t in tier] for tier in trackers]
        if web_seeds:
            root[b"url-list"] = [w.encode() for w in web_seeds]
        return _build(raw_info, root)

    # -------------------------------------------------------------------------------------------------- the pieces
    @property
    def info_hash_hex(self) -> str:
        return self.info_hash.hex()

    @property
    def num_pieces(self) -> int:
        return len(self.piece_hashes) // 20

    def piece_hash(self, index: int) -> bytes:
        return self.piece_hashes[20 * index : 20 * index + 20]

    def piece_size(self, index: int) -> int:
        """The length of piece ``index``: ``piece_length`` except for the last one."""
        if not 0 <= index < self.num_pieces:
            raise IndexError("piece %d of %d" % (index, self.num_pieces))
        if index == self.num_pieces - 1:
            return self.length - index * self.piece_length
        return self.piece_length

    def spans(self, offset: int, length: int) -> List[Tuple[int, int, int]]:
        """Where ``length`` bytes of the stream starting at ``offset`` live: ``(file index, offset in that file, bytes)``, in order.
        Zero-length files own no bytes and never appear."""
        if offset < 0 or length < 0 or offset + length > self.length:
            raise ValueError("bytes %d..%d are outside the torrent (%d bytes)" % (offset, offset + length, self.length))
        out: List[Tuple[int, int, int]] = []
        i = bisect.bisect_right(self.starts, offset) - 1
        remaining = length
        pos = offset
        while remaining > 0:
            f = self.files[i]
            if f.length and pos < f.end:
                n = min(remaining, f.end - pos)
                out.append((i, pos - f.offset, n))
                pos += n
                remaining -= n
            i += 1
        return out

    def piece_spans(self, index: int) -> List[Tuple[int, int, int]]:
        return self.spans(index * self.piece_length, self.piece_size(index))

    def pieces_of_file(self, file_index: int) -> range:
        """The piece numbers that hold bytes of the file (a piece at the edge is shared with the neighbouring file)."""
        f = self.files[file_index]
        if f.length == 0:
            return range(0)
        return range(f.offset // self.piece_length, (f.end - 1) // self.piece_length + 1)

    # -------------------------------------------------------------------------------------------------- writing
    def to_bytes(self) -> bytes:
        """The .torrent again, with the original ``info`` bytes (so the info-hash stays the same)."""
        return encode(_top_level(Raw(self.raw_info), self.trackers, self.web_seeds, self.comment, self.created_by, self.creation_date))

    def magnet(self, trackers: bool = True) -> str:
        return build_magnet(self.info_hash, self.name, [t for tier in self.trackers for t in tier] if trackers else ())


def _text(value: object, what: str, encoding: Optional[str] = None) -> str:
    if not isinstance(value, bytes):
        raise TorrentError("%s is not a string" % what)
    try:
        return value.decode("utf-8")
    except UnicodeDecodeError:
        if encoding:
            try:
                return value.decode(encoding)
            except (UnicodeDecodeError, LookupError):
                pass
        return value.decode("utf-8", "replace")


def _component(name: str, what: str) -> str:
    """One path component of a file in a torrent.  A torrent is data from a stranger: ``..`` or ``/`` here would write outside the folder."""
    if name in ("", ".", ".."):
        raise TorrentError("%s %r is not a valid file name" % (what, name))
    if "/" in name or "\0" in name or (os.name == "nt" and ("\\" in name or ":" in name)):
        raise TorrentError("%s %r contains a path separator or a NUL" % (what, name))
    return name


def _int(info: dict, key: bytes, default: Optional[int] = None) -> int:
    v = info.get(key, default)
    if not isinstance(v, int) or isinstance(v, bool):
        raise TorrentError("%r is missing or not an integer" % key.decode())
    return v


def _build(raw_info: bytes, root: dict) -> Torrent:
    try:
        info = decode(raw_info)
    except BencodeError as e:
        raise TorrentError("bad info dictionary: %s" % e) from None
    if not isinstance(info, dict):
        raise TorrentError("'info' is not a dictionary")
    encoding = info.get(b"encoding") if isinstance(info.get(b"encoding"), bytes) else root.get(b"encoding")
    encoding_name = encoding.decode("ascii", "replace") if isinstance(encoding, bytes) else None

    piece_length = _int(info, b"piece length")
    if not 0 < piece_length <= MAX_PIECE_LENGTH:
        raise TorrentError("piece length %d is out of range" % piece_length)
    pieces = info.get(b"pieces")
    if not isinstance(pieces, bytes):
        if info.get(b"meta version") == 2:
            raise TorrentError("a BitTorrent v2-only torrent (no v1 'pieces'); only v1 and hybrid torrents are supported")
        raise TorrentError("no 'pieces'")
    if len(pieces) % 20:
        raise TorrentError("'pieces' is %d bytes, not a multiple of 20" % len(pieces))
    if len(pieces) // 20 > MAX_PIECES:
        raise TorrentError("%d pieces are too many" % (len(pieces) // 20))

    name_raw = info.get(b"name.utf-8", info.get(b"name"))
    name = _component(_text(name_raw, "name", encoding_name), "the name")

    files: List[FileEntry] = []
    if b"files" in info:
        listed = info[b"files"]
        if not isinstance(listed, list) or not listed:
            raise TorrentError("'files' is empty or not a list")
        if len(listed) > MAX_FILES:
            raise TorrentError("%d files are too many" % len(listed))
        offset = 0
        seen = set()
        dirs = set()
        for entry in listed:
            if not isinstance(entry, dict):
                raise TorrentError("a file entry is not a dictionary")
            length = _int(entry, b"length")
            if length < 0:
                raise TorrentError("a negative file length")
            comps = entry.get(b"path.utf-8", entry.get(b"path"))
            if not isinstance(comps, list) or not comps:
                raise TorrentError("a file has no path")
            path = tuple(_component(_text(c, "a path component", encoding_name), "a path component") for c in comps)
            attr = entry.get(b"attr")
            padding = isinstance(attr, bytes) and b"p" in attr
            if not padding:
                if path in seen or path in dirs:
                    raise TorrentError("the path %s appears twice or is both a file and a folder" % "/".join(path))
                for k in range(1, len(path)):
                    if path[:k] in seen:
                        raise TorrentError("the path %s is both a file and a folder" % "/".join(path[:k]))
                    dirs.add(path[:k])
                seen.add(path)
            files.append(FileEntry(path, length, offset, padding))
            offset += length
        total = offset
        multi = True
    else:
        length = _int(info, b"length")
        if length < 0:
            raise TorrentError("a negative length")
        files.append(FileEntry((name,), length, 0))
        total = length
        multi = False

    if total == 0:
        raise TorrentError("the torrent has no bytes in it")
    expected = -(-total // piece_length)
    if len(pieces) // 20 != expected:
        raise TorrentError("%d bytes in %d-byte pieces need %d hashes, but there are %d" % (total, piece_length, expected, len(pieces) // 20))

    private = info.get(b"private") == 1
    hybrid = info.get(b"meta version") == 2 and b"file tree" in info

    # trackers: BEP 12 says announce-list wins over announce when it is present
    tiers: List[Tuple[str, ...]] = []
    announce_list = root.get(b"announce-list")
    if isinstance(announce_list, list):
        for tier in announce_list:
            urls = [tier] if isinstance(tier, bytes) else tier if isinstance(tier, list) else []
            good = tuple(u for u in (_tracker_url(x) for x in urls) if u)
            if good:
                tiers.append(good)
    if not tiers:
        a = _tracker_url(root.get(b"announce"))
        if a:
            tiers.append((a,))

    web: List[str] = []
    ul = root.get(b"url-list")
    for item in [ul] if isinstance(ul, bytes) else ul if isinstance(ul, list) else []:
        if isinstance(item, bytes):
            u = item.decode("utf-8", "replace")
            if urlsplit(u).scheme in ("http", "https"):
                web.append(u)

    comment = root.get(b"comment")
    created_by = root.get(b"created by")
    date = root.get(b"creation date")
    return Torrent(
        name=name, piece_length=piece_length, piece_hashes=pieces, files=tuple(files), length=total,
        info_hash=hashlib.sha1(raw_info).digest(), raw_info=raw_info, multi_file=multi, trackers=tuple(tiers),
        web_seeds=tuple(web), private=private,
        comment=comment.decode("utf-8", "replace") if isinstance(comment, bytes) else None,
        created_by=created_by.decode("utf-8", "replace") if isinstance(created_by, bytes) else None,
        creation_date=date if isinstance(date, int) and not isinstance(date, bool) else None,
        hybrid=hybrid, starts=tuple(f.offset for f in files),
    )


def _tracker_url(value: object) -> Optional[str]:
    if not isinstance(value, bytes):
        return None
    url = value.decode("utf-8", "replace").strip()
    return url if urlsplit(url).scheme in ("http", "https", "udp") else None


def _top_level(info: object, trackers: Sequence[Sequence[str]], web_seeds: Sequence[str], comment: Optional[str], created_by: Optional[str],
               creation_date: Optional[int]) -> dict:
    top: Dict[str, object] = {"info": info}
    if trackers:
        top["announce"] = trackers[0][0]
        if len(trackers) > 1 or len(trackers[0]) > 1:
            top["announce-list"] = [list(t) for t in trackers]
    if web_seeds:
        top["url-list"] = list(web_seeds)
    if comment:
        top["comment"] = comment
    if created_by:
        top["created by"] = created_by
    if creation_date is not None:
        top["creation date"] = creation_date
    return top


# ------------------------------------------------------------------------------------------------------------------------------ making one


def auto_piece_length(total: int) -> int:
    """A piece size for a torrent of ``total`` bytes: a power of two from 16 KiB to 16 MiB that keeps the piece count near 1000-2000
    (a small piece size means a big .torrent, a big one means wasted re-downloads when a piece fails its hash)."""
    size = 16 * 1024
    while size < 16 * 1024 * 1024 and total // size > 2000:
        size *= 2
    return size


def create_torrent(
    source: Union[str, "os.PathLike[str]"],
    *,
    piece_length: Optional[int] = None,
    trackers: Sequence[Union[str, Sequence[str]]] = (),
    web_seeds: Sequence[str] = (),
    private: bool = False,
    comment: Optional[str] = None,
    created_by: Optional[str] = VERSION_TAG,
    creation_date: Optional[int] = None,
    name: Optional[str] = None,
    exclude: Sequence[str] = (".DS_Store", "Thumbs.db"),
    progress: Optional[Callable[[int, int], None]] = None,
) -> bytes:
    """The .torrent for a file or a directory.  Files of a directory go in sorted order (by the bytes of their path), so the same
    directory always gives the same info-hash; symbolic links to files are followed, empty folders are not representable and are skipped.
    ``creation_date=None`` leaves the date out (a torrent that is the same every time you make it); ``progress(done, total)`` is called
    as pieces are hashed."""
    src = os.fspath(source)
    if os.path.isdir(src):
        root = os.path.abspath(src)
        base = name or os.path.basename(root)
        rels: List[Tuple[str, ...]] = []
        for dirpath, dirnames, filenames in os.walk(root, followlinks=True):
            dirnames[:] = [d for d in dirnames if not any(fnmatch.fnmatch(d, p) for p in exclude)]
            for fn in filenames:
                if any(fnmatch.fnmatch(fn, p) for p in exclude):
                    continue
                full = os.path.join(dirpath, fn)
                if not os.path.isfile(full):
                    continue
                rel = os.path.relpath(full, root)
                rels.append(tuple(rel.split(os.sep)))
        rels.sort(key=lambda p: [c.encode("utf-8") for c in p])
        if not rels:
            raise TorrentError("%s has no files in it" % src)
        paths = [os.path.join(root, *r) for r in rels]
        sizes = [os.path.getsize(p) for p in paths]
        multi = True
    elif os.path.isfile(src):
        paths = [os.path.abspath(src)]
        sizes = [os.path.getsize(src)]
        base = name or os.path.basename(os.path.abspath(src))
        rels = [(base,)]
        multi = False
    else:
        raise TorrentError("%s is neither a file nor a directory" % src)
    _component(base, "the name")
    total = sum(sizes)
    if total == 0:
        raise TorrentError("there are no bytes to share in %s" % src)
    plen = piece_length or auto_piece_length(total)
    if plen <= 0 or plen > MAX_PIECE_LENGTH:
        raise TorrentError("piece length %d is out of range" % plen)

    hashes: List[bytes] = []
    done = 0
    h = hashlib.sha1()
    filled = 0
    for path, size in zip(paths, sizes):
        seen = 0
        with open(path, "rb") as fh:
            while True:
                chunk = fh.read(min(1 << 20, plen - filled))
                if not chunk:
                    break
                h.update(chunk)
                filled += len(chunk)
                seen += len(chunk)
                done += len(chunk)
                if filled == plen:
                    hashes.append(h.digest())
                    h = hashlib.sha1()
                    filled = 0
                    if progress:
                        progress(done, total)
        if seen != size:
            raise TorrentError("%s changed while it was being hashed (%d bytes expected, %d read)" % (path, size, seen))
    if filled:
        hashes.append(h.digest())
    if progress:
        progress(total, total)

    info: Dict[str, object] = {"name": base, "piece length": plen, "pieces": b"".join(hashes)}
    if multi:
        info["files"] = [{"length": s, "path": list(r)} for s, r in zip(sizes, rels)]
    else:
        info["length"] = total
    if private:
        info["private"] = 1
    tiers = [tuple([t]) if isinstance(t, str) else tuple(t) for t in trackers]
    return encode(_top_level(info, tiers, tuple(web_seeds), comment, created_by, creation_date))


# ------------------------------------------------------------------------------------------------------------------------------ magnet links


@dataclass(frozen=True)
class Magnet:
    info_hash: bytes
    name: Optional[str] = None
    trackers: Tuple[str, ...] = ()
    peers: Tuple[Tuple[str, int], ...] = ()
    web_seeds: Tuple[str, ...] = ()

    @property
    def info_hash_hex(self) -> str:
        return self.info_hash.hex()


def parse_magnet(uri: str) -> Magnet:
    """``magnet:?xt=urn:btih:<hash>&dn=<name>&tr=<tracker>...``.  The hash is 40 hex digits or 32 base32 characters (both are in use);
    ``x.pe`` is a peer to try (``host:port``), ``ws`` a web seed.  A link that only has a v2 hash (``urn:btmh:``) cannot be used here."""
    parts = urlsplit(uri.strip())
    if parts.scheme.lower() != "magnet":
        raise TorrentError("not a magnet link")
    info_hash: Optional[bytes] = None
    name: Optional[str] = None
    trackers: List[str] = []
    peers: List[Tuple[str, int]] = []
    web: List[str] = []
    saw_v2 = False
    for key, value in parse_qsl(parts.query, keep_blank_values=True):
        k = key.lower()
        if k == "xt":
            v = value.strip()
            if v.lower().startswith("urn:btih:"):
                h = v[9:]
                try:
                    if len(h) == 40:
                        decoded = bytes.fromhex(h)
                    elif len(h) == 32:
                        decoded = base64.b32decode(h.upper())
                    else:
                        raise ValueError
                except ValueError:
                    raise TorrentError("bad info-hash in the magnet link: %r" % h) from None
                if info_hash is None:
                    info_hash = decoded
            elif v.lower().startswith("urn:btmh:"):
                saw_v2 = True
        elif k == "dn":
            name = value
        elif k == "tr" and value and value not in trackers:
            trackers.append(value)
        elif k == "x.pe":
            host, _, port = value.rpartition(":")
            if host.startswith("[") and host.endswith("]"):
                host = host[1:-1]
            if host and port.isdigit() and 0 < int(port) < 65536:
                peers.append((host, int(port)))
        elif k in ("ws", "as") and value:
            web.append(value)
    if info_hash is None:
        raise TorrentError("the magnet link has only a BitTorrent v2 hash (urn:btmh), which is not supported" if saw_v2 else "no urn:btih hash in the magnet link")
    return Magnet(info_hash, name, tuple(trackers), tuple(peers), tuple(web))


def build_magnet(info_hash: bytes, name: Optional[str] = None, trackers: Iterable[str] = (), peers: Iterable[Tuple[str, int]] = ()) -> str:
    if len(info_hash) != 20:
        raise TorrentError("an info-hash is 20 bytes")
    uri = "magnet:?xt=urn:btih:" + info_hash.hex()
    if name:
        uri += "&dn=" + quote(name, safe="")
    for t in trackers:
        uri += "&tr=" + quote(t, safe="")
    for host, port in peers:
        uri += "&x.pe=" + quote("%s:%d" % (("[%s]" % host) if ":" in host else host, port), safe="")
    return uri

