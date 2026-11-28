"""The real thing, for the tests that talk to the real internet: Ubuntu's own .torrent, fetched once and checked against a pinned SHA-256.

Nothing here is in the repository (the file is not ours, and a 224 kB blob is not source).  ``BT_REALNET=1`` turns these tests on.
"""
from __future__ import annotations

import hashlib
import os
import shutil
import subprocess
import tempfile
import urllib.request

URL = "https://releases.ubuntu.com/26.04.1/ubuntu-26.04.1-live-server-amd64.iso.torrent"
SHA256 = "6487c84e88f05ac802d72251213ec0e619df1c806c0303c4fa6e8780251b8640"
SIZE = 223742
INFO_HASH = "e4f19cf636409b72571766c2ae89c98fc21a109d"
ISO_SIZE = 2927861760
PIECES = 11169


class Unavailable(Exception):
    pass


def enabled() -> bool:
    return os.environ.get("BT_REALNET") == "1"


def cache_dir() -> str:
    return os.environ.get("BT_CACHE") or os.path.join(os.path.expanduser("~"), ".cache", "kendi-bittorrent")


def torrent_path() -> str:
    path = os.path.join(cache_dir(), "ubuntu-26.04.1-live-server-amd64.iso.torrent")
    if os.path.exists(path) and _ok(open(path, "rb").read()):
        return path
    os.makedirs(cache_dir(), exist_ok=True)
    data = _download()
    if not _ok(data):
        raise Unavailable("the file at %s is not the one this test was written for (SHA-256 mismatch)" % URL)
    fd, tmp = tempfile.mkstemp(dir=cache_dir())
    with os.fdopen(fd, "wb") as fh:
        fh.write(data)
    os.replace(tmp, path)
    return path


def _ok(data: bytes) -> bool:
    return len(data) == SIZE and hashlib.sha256(data).hexdigest() == SHA256


def _download() -> bytes:
    """curl first (the Python that comes from python.org on a Mac has no root certificates), then urllib; certificates are always verified."""
    if shutil.which("curl"):
        p = subprocess.run(["curl", "-fsSL", "--max-time", "60", URL], capture_output=True)
        if p.returncode == 0:
            return p.stdout
    try:
        with urllib.request.urlopen(URL, timeout=60) as r:
            return r.read()
    except OSError as e:
        raise Unavailable("cannot fetch %s: %s" % (URL, e)) from None
