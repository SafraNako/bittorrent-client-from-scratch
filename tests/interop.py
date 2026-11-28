"""Other BitTorrent implementations as test oracles: libtorrent (what qBittorrent and Deluge are built on) through its Python binding, and the
aria2c program.  They are not dependencies: a test that needs one that is not installed is skipped, unless ``BT_REQUIRE_INTEROP=1`` (CI),
in which case it fails, so that a broken install cannot turn the oracle off unnoticed."""
from __future__ import annotations

import asyncio
import os
import shutil
from typing import List

import pytest

REQUIRE = os.environ.get("BT_REQUIRE_INTEROP") == "1"


def libtorrent():
    try:
        import libtorrent as lt  # type: ignore[import-not-found]
    except ImportError:
        if REQUIRE:
            pytest.fail("libtorrent is required (BT_REQUIRE_INTEROP=1) but cannot be imported")
        pytest.skip("libtorrent is not installed (pip install libtorrent)")
    return lt


def program(name: str) -> str:
    path = shutil.which(name)
    if path is None:
        if REQUIRE:
            pytest.fail("%s is required (BT_REQUIRE_INTEROP=1) but is not installed" % name)
        pytest.skip("%s is not installed" % name)
    return path


def lt_session(lt, port: int, **extra):
    """A libtorrent session that listens on loopback only, over TCP, without encryption or any discovery: just a peer."""
    settings = {
        "listen_interfaces": "127.0.0.1:%d" % port, "enable_dht": False, "enable_lsd": False, "enable_upnp": False, "enable_natpmp": False,
        "enable_incoming_utp": False, "enable_outgoing_utp": False, "allow_multiple_connections_per_ip": True,
        "in_enc_policy": int(lt.enc_policy.pe_disabled), "out_enc_policy": int(lt.enc_policy.pe_disabled), "alert_mask": 0,
    }
    settings.update(extra)
    return lt.session(settings)


def lt_hash(h) -> bytes:
    return bytes.fromhex(str(h))


def lt_info_hash(lt, ti) -> bytes:
    try:
        return lt_hash(ti.info_hashes().v1)
    except AttributeError:                      # libtorrent 1.x
        return lt_hash(ti.info_hash())


def lt_piece_hash(ti, index: int) -> bytes:
    h = ti.hash_for_piece(index)
    return h if isinstance(h, bytes) else h.to_bytes()          # libtorrent 2.1 returns bytes, 2.0 a sha1_hash


async def wait_for(predicate, timeout: float, what: str, interval: float = 0.1) -> None:
    loop = asyncio.get_running_loop()
    end = loop.time() + timeout
    while loop.time() < end:
        if predicate():
            return
        await asyncio.sleep(interval)
    raise AssertionError("timed out after %.0f s waiting for %s" % (timeout, what))


async def run_program(args: List[str], timeout: float) -> "tuple[int, str]":
    proc = await asyncio.create_subprocess_exec(*args, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.STDOUT)
    try:
        out, _ = await asyncio.wait_for(proc.communicate(), timeout)
    except asyncio.TimeoutError:
        proc.terminate()                                    # SIGTERM first: a program that is asked to stop writes out its log
        try:
            out, _ = await asyncio.wait_for(proc.communicate(), 5)
        except asyncio.TimeoutError:
            proc.kill()
            out, _ = await proc.communicate()
        return -9, out.decode("utf-8", "replace")
    return proc.returncode if proc.returncode is not None else -1, out.decode("utf-8", "replace")


def spawn(args: List[str]):
    return asyncio.create_subprocess_exec(*args, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.STDOUT)


async def stop_process(proc, grace: float = 3.0) -> str:
    if proc.returncode is None:
        proc.terminate()
        try:
            await asyncio.wait_for(proc.wait(), grace)
        except asyncio.TimeoutError:
            proc.kill()
    try:
        out = await asyncio.wait_for(proc.stdout.read(), 1) if proc.stdout else b""
    except asyncio.TimeoutError:
        out = b""
    return out.decode("utf-8", "replace")

