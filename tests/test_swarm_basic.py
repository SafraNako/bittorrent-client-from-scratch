import asyncio

from helpers import SMALL_TREE
from swarm import make_source, read_downloaded, run, seed, start_client, stop_all


def test_one_seed_and_one_leech_over_loopback(tmp_path):
    torrent, files, root = make_source(tmp_path)

    async def go():
        sc, ss = await seed(torrent, str(tmp_path))
        lc = await start_client()
        ls = await lc.add_torrent(torrent, str(tmp_path / "dl"), peers=[("127.0.0.1", sc.port)])
        try:
            await ls.wait_complete(30)
            assert ls.state == "seeding" and ls.progress == 1.0 and ls.hash_failures == 0
            assert ls.downloaded >= torrent.length - 0 and ss.uploaded >= torrent.length
            got = read_downloaded(torrent, str(tmp_path / "dl"))
            assert got == {"/".join(f.path): files["/".join(f.path)] for f in torrent.files}
        finally:
            await stop_all(lc, sc)

    run(go())
