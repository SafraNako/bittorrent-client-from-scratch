"""Shared test helpers: files made of reproducible pseudo-random bytes, and the independent SHA-1 view of a torrent."""
from __future__ import annotations

import hashlib
import os
import random
from typing import Dict, List, Tuple


def blob(size: int, seed: int = 0) -> bytes:
    """``size`` bytes that are the same every time for the same seed (and not compressible, unlike zeros)."""
    return random.Random(seed).randbytes(size)


def make_tree(root: str, spec: Dict[str, int]) -> Dict[str, bytes]:
    """Write files ``{relative path: size}`` under ``root`` with pseudo-random content; return ``{relative path: content}``."""
    out: Dict[str, bytes] = {}
    for i, (rel, size) in enumerate(sorted(spec.items())):
        data = blob(size, seed=i + 1)
        full = os.path.join(root, *rel.split("/"))
        os.makedirs(os.path.dirname(full), exist_ok=True)
        with open(full, "wb") as fh:
            fh.write(data)
        out[rel] = data
    return out


def piece_hashes(stream: bytes, piece_length: int) -> bytes:
    """The SHA-1 of every piece of a byte stream, computed here with ``hashlib`` and nothing of the program under test."""
    return b"".join(hashlib.sha1(stream[i : i + piece_length]).digest() for i in range(0, len(stream), piece_length))


def read_tree(root: str) -> Dict[str, bytes]:
    out: Dict[str, bytes] = {}
    for dirpath, _, names in os.walk(root):
        for n in names:
            full = os.path.join(dirpath, n)
            with open(full, "rb") as fh:
                out[os.path.relpath(full, root).replace(os.sep, "/")] = fh.read()
    return out


SMALL_TREE: Dict[str, int] = {"a.bin": 40000, "dir/b.bin": 70001, "dir/sub/c.txt": 1, "dir/empty": 0, "z.bin": 33333}


def stream_of(files: Dict[str, bytes], order: List[str]) -> bytes:
    return b"".join(files[k] for k in order)


def free_tcp_port() -> int:
    import socket

    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


Peer = Tuple[str, int]
