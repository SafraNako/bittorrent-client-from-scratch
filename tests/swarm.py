"""Helpers for tests that run real clients against each other over the loopback interface."""
from __future__ import annotations

import asyncio
import os
from typing import Dict, List, Optional, Tuple

from helpers import SMALL_TREE, make_tree
from kendi_bittorrent.metainfo import Torrent, create_torrent
from kendi_bittorrent.session import Client, Session, Settings


def fast_settings(**over) -> Settings:
    """Settings with the timers of a test, not of the internet: everything happens in tenths of seconds."""
    kw = dict(
        listen_host="127.0.0.1", rechoke_interval=0.4, connect_interval=0.05, tick=0.1, pex_interval=0.5, resume_interval=1.0, connect_timeout=3.0,
        handshake_timeout=3.0, use_trackers=False, enable_dht=False, keepalive_interval=5.0, peer_timeout=30.0, request_timeout=5.0, snub_timeout=10.0,
    )
    kw.update(over)
    return Settings(**kw)


def make_source(tmp_path, spec: Optional[Dict[str, int]] = None, piece_length: int = 16384, name: str = "src", **create) -> Tuple[Torrent, Dict[str, bytes], str]:
    """A directory of files, its torrent, and the content of each file.  ``spec=None`` is the usual five files."""
    root = os.path.join(str(tmp_path), name)
    files = make_tree(root, SMALL_TREE if spec is None else spec)
    torrent = Torrent.from_bytes(create_torrent(root, piece_length=piece_length, exclude=(), **create))
    return torrent, files, root


async def start_client(**over) -> Client:
    c = Client(fast_settings(**over))
    await c.start()
    return c


async def seed(torrent: Torrent, parent_dir: str, **over) -> Tuple[Client, Session]:
    """A client that has the whole torrent in ``parent_dir`` (which holds the torrent's folder), checked and ready to serve."""
    c = await start_client(**over)
    s = await c.add_torrent(torrent, parent_dir)
    await s.wait_checked(30)
    assert s.is_complete, "the seed's files are not complete"
    return c, s


def read_downloaded(torrent: Torrent, parent_dir: str) -> Dict[str, bytes]:
    out = {}
    for f in torrent.files:
        if f.padding:
            continue
        rel = (torrent.name,) + f.path if torrent.multi_file else f.path
        with open(os.path.join(parent_dir, *rel), "rb") as fh:
            out["/".join(f.path)] = fh.read()
    return out


def run(coro, timeout: float = 60.0):
    async def guarded():
        return await asyncio.wait_for(coro, timeout)

    return asyncio.run(guarded())


async def stop_all(*clients: Client) -> None:
    for c in clients:
        await c.stop()


Addr = Tuple[str, int]
Clients = List[Client]
