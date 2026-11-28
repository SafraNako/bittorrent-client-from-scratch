"""Tests against the real Ubuntu torrent and its real swarm.  Off unless BT_REALNET=1 (they need the internet and a swarm that is there)."""
import asyncio
import hashlib
import os

import pytest

import realnet
from kendi_bittorrent import tracker as T
from kendi_bittorrent.metainfo import Torrent
from kendi_bittorrent.session import Client, Settings

pytestmark = pytest.mark.skipif(not realnet.enabled(), reason="set BT_REALNET=1 to run the tests that use the real internet")

PEER_ID = b"-KB0100-" + b"realnet12345"


@pytest.fixture(scope="module")
def ubuntu():
    try:
        return Torrent.from_file(realnet.torrent_path())
    except realnet.Unavailable as e:
        pytest.skip(str(e))


def test_the_ubuntu_torrent_parses_to_the_facts_published_with_it(ubuntu):
    assert ubuntu.info_hash_hex == realnet.INFO_HASH
    assert ubuntu.length == realnet.ISO_SIZE == 2927861760                     # the Content-Length of the ISO on releases.ubuntu.com
    assert ubuntu.num_pieces == realnet.PIECES and ubuntu.piece_length == 256 * 1024 and not ubuntu.multi_file
    assert ubuntu.trackers == (("https://torrent.ubuntu.com/announce",), ("https://ipv6.torrent.ubuntu.com/announce",))
    assert Torrent.from_bytes(ubuntu.to_bytes()).info_hash == ubuntu.info_hash


def test_scrape_of_the_https_tracker(ubuntu):
    try:
        result = asyncio.run(T.scrape(ubuntu.trackers[0][0], [ubuntu.info_hash], timeout=30))
    except T.TrackerError as e:
        pytest.skip("the tracker is not answering: %s" % e)
    assert result[ubuntu.info_hash].complete > 10                                # hundreds of seeds


def test_announce_to_a_real_udp_tracker(ubuntu):
    """BEP 15 against a public tracker that is not ours: connect, announce, and leave again."""
    url = "udp://tracker.opentrackr.org:1337/announce"

    async def go():
        r = await T.announce(url, info_hash=ubuntu.info_hash, peer_id=PEER_ID, port=51413, left=ubuntu.length, event="started", numwant=20, udp_base_timeout=3, udp_retries=2)
        await T.announce(url, info_hash=ubuntu.info_hash, peer_id=PEER_ID, port=51413, left=ubuntu.length, event="stopped", numwant=0, udp_base_timeout=3, udp_retries=2)
        return r

    try:
        r = asyncio.run(go())
    except T.TrackerError as e:
        pytest.skip("the UDP tracker is not answering: %s" % e)
    assert r.interval > 0 and (r.complete or 0) + (r.incomplete or 0) > 0


def test_download_the_first_pieces_of_the_iso_from_the_real_swarm_through_the_dht(ubuntu, tmp_path):
    first, last = 0, 39                                                            # 40 pieces of 256 KiB: 10 MiB

    async def go():
        client = Client(Settings(enable_upload=False, use_trackers=False, enable_dht=True))
        await client.start()
        seen = set()
        try:
            session = await client.add_torrent(ubuntu, str(tmp_path), piece_range=(first, last))

            async def watch():
                while True:
                    for p in session.peers:
                        seen.add((p.client or "no extension handshake", p.peer_id[:8].decode("ascii", "replace")))
                    await asyncio.sleep(0.3)

            watcher = asyncio.ensure_future(watch())
            try:
                await session.wait_complete(240)
            finally:
                watcher.cancel()
            return session, seen
        finally:
            await client.stop()

    session, seen = asyncio.run(go())
    print("\nthe real swarm: %d pieces (%d bytes wasted); peers met: %s" % (session.have.count(), session.wasted, sorted(seen)))
    assert session.have.count() == last - first + 1 and session.hash_failures == 0
    path = os.path.join(str(tmp_path), ubuntu.name)
    data = open(path, "rb").read()
    for i in range(first, last + 1):                                               # hashed again here, with hashlib, outside the client
        assert hashlib.sha1(data[i * ubuntu.piece_length : (i + 1) * ubuntu.piece_length]).digest() == ubuntu.piece_hash(i)
    assert data[0x8001:0x8006] == b"CD001"                                         # an ISO 9660 image, not just bytes with the right hash
    assert b"Ubuntu-Server 26.04.1" in data[0x8028:0x8048]
