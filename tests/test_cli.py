import asyncio
import os
import subprocess
import sys

import pytest

from helpers import blob, free_tcp_port
from kendi_bittorrent.cli import main, parse_peer, parse_range
from kendi_bittorrent.metainfo import Torrent
from swarm import make_source, read_downloaded, run, seed, start_client, stop_all

CLI = [sys.executable, "-m", "kendi_bittorrent"]
ENV = dict(os.environ, PYTHONPATH=os.path.join(os.path.dirname(__file__), "..", "src"))


def bt(*args, check=True):
    p = subprocess.run(CLI + list(args), capture_output=True, text=True, env=ENV, timeout=60)
    if check:
        assert p.returncode == 0, p.stderr
    return p


def test_create_info_magnet_and_verify_roundtrip(tmp_path):
    root = tmp_path / "stuff"
    (root / "sub").mkdir(parents=True)
    (root / "a.bin").write_bytes(blob(70_000, 1))
    (root / "sub" / "b.txt").write_bytes(b"hello\n")
    out = tmp_path / "stuff.torrent"
    p = bt("create", str(root), "-o", str(out), "-t", "http://tracker.example/announce", "-t", "udp://t2.example:80/announce", "-l", "16", "--comment", "hi", "-q")
    t = Torrent.from_file(str(out))
    assert t.trackers == (("http://tracker.example/announce",), ("udp://t2.example:80/announce",)) and t.piece_length == 16384 and t.comment == "hi"
    assert t.info_hash_hex in p.stdout and "5 pieces" in p.stdout
    info = bt("info", str(out), "--files").stdout
    assert t.info_hash_hex in info and "stuff" in info and "a.bin" in info and "sub/b.txt" in info and "http://tracker.example/announce" in info
    uri = bt("magnet", str(out)).stdout.strip()
    assert uri.startswith("magnet:?xt=urn:btih:" + t.info_hash_hex) and "dn=stuff" in uri
    assert t.info_hash_hex in bt("info", uri).stdout
    ok = bt("verify", str(out), "-d", str(tmp_path))
    assert "5 of 5 pieces are correct" in ok.stdout
    (root / "a.bin").write_bytes(blob(70_000, 2))                                       # now one file is wrong
    bad = bt("verify", str(out), "-d", str(tmp_path), check=False)
    assert bad.returncode == 2 and "incomplete: a.bin" in bad.stdout


def test_errors_are_one_line_and_exit_1(tmp_path):
    (tmp_path / "x.torrent").write_bytes(b"not a torrent")
    for args in (["info", str(tmp_path / "x.torrent")], ["info", str(tmp_path / "missing.torrent")], ["create", str(tmp_path / "missing")],
                 ["download", "magnet:?dn=x", "-q"], ["scrape", "http://t/announce", "zz"]):
        p = bt(*args, check=False)
        assert p.returncode == 1 and p.stderr.startswith("bt: ") and p.stderr.count("\n") == 1 and "Traceback" not in p.stderr, (args, p.stderr)


def test_argument_parsers():
    assert parse_peer("1.2.3.4:80") == ("1.2.3.4", 80) and parse_peer("[::1]:6881") == ("::1", 6881)
    assert parse_range("3-9") == (3, 9) and parse_range("4") == (4, 4)
    for bad in ("nope", "1.2.3.4", "1.2.3.4:0", "1.2.3.4:99999", "x:y"):
        with pytest.raises(Exception):
            parse_peer(bad)
    for bad in ("9-3", "a-b", "-1-2"):
        with pytest.raises(Exception):
            parse_range(bad)


def test_the_download_command_fetches_a_torrent_from_a_seed(tmp_path):
    torrent, files, root = make_source(tmp_path, {"f": 120_000, "d/g": 4_000})
    tfile = tmp_path / "t.torrent"
    tfile.write_bytes(torrent.to_bytes())

    async def go():
        sc, _ = await seed(torrent, str(tmp_path))
        try:
            proc = await asyncio.create_subprocess_exec(*CLI, "download", str(tfile), "-d", str(tmp_path / "dl"), "--peer", "127.0.0.1:%d" % sc.port, "--no-trackers", "--no-dht", "-q",
                                                        env=ENV, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE)
            out, err = await asyncio.wait_for(proc.communicate(), 60)
            assert proc.returncode == 0, err.decode()
            assert "complete" in out.decode() and torrent.name in out.decode()
            assert read_downloaded(torrent, str(tmp_path / "dl")) == {"/".join(f.path): files["/".join(f.path)] for f in torrent.files}
        finally:
            await stop_all(sc)

    run(go(), 90)


def test_the_download_command_with_a_magnet_link_and_with_a_file_selection(tmp_path):
    torrent, files, root = make_source(tmp_path, {"a": 50_000, "b": 50_000})
    tfile = tmp_path / "t.torrent"
    tfile.write_bytes(torrent.to_bytes())

    async def go():
        sc, _ = await seed(torrent, str(tmp_path))
        try:
            proc = await asyncio.create_subprocess_exec(*CLI, "download", torrent.magnet(trackers=False), "-d", str(tmp_path / "dl"), "--peer", "127.0.0.1:%d" % sc.port,
                                                        "--no-trackers", "--no-dht", "-q", env=ENV, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE)
            out, err = await asyncio.wait_for(proc.communicate(), 60)
            assert proc.returncode == 0, err.decode()
            assert read_downloaded(torrent, str(tmp_path / "dl"))["a"] == files["a"]
            proc = await asyncio.create_subprocess_exec(*CLI, "download", str(tfile), "-d", str(tmp_path / "dl2"), "--peer", "127.0.0.1:%d" % sc.port, "--files", "1",
                                                        "--no-trackers", "--no-dht", "-q", env=ENV, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE)
            out, err = await asyncio.wait_for(proc.communicate(), 60)
            assert proc.returncode == 0 and "wanted pieces are complete" in out.decode(), err.decode()
        finally:
            await stop_all(sc)

    run(go(), 90)


def test_the_tracker_and_scrape_commands(tmp_path):
    p = subprocess.Popen(CLI + ["tracker", "--port", "0", "--udp-port", "0"], stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, env=ENV)
    try:
        lines = [p.stdout.readline(), p.stdout.readline()]
        http = lines[0].split("HTTP tracker: ")[1].strip()
        udp = lines[1].split("UDP tracker : ")[1].strip()
        assert http.startswith("http://127.0.0.1:") and udp.startswith("udp://127.0.0.1:")
        ih = "ab" * 20
        for url in (http, udp):
            out = bt("scrape", url, ih).stdout
            assert out.strip() == "%s  seeds 0  leechers 0  completed 0" % ih
    finally:
        p.terminate()
        p.wait(5)


def test_the_seed_command_serves_the_files_it_finds_in_place(tmp_path):
    torrent, files, root = make_source(tmp_path, {"f": 90_000, "g/h": 1_000})
    tfile = tmp_path / "t.torrent"
    tfile.write_bytes(torrent.to_bytes())
    port = free_tcp_port()

    async def go():
        proc = await asyncio.create_subprocess_exec(*CLI, "seed", str(tfile), "-d", str(tmp_path), "--port", str(port), "--listen", "127.0.0.1", "--no-trackers", "--no-dht", "-q",
                                                    env=ENV, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE)
        try:
            line = await asyncio.wait_for(proc.stdout.readline(), 30)             # printed when the files have been checked and are complete
            assert b"complete" in line, line
            lc = await start_client()
            ls = await lc.add_torrent(torrent, str(tmp_path / "dl"), peers=[("127.0.0.1", port)])
            try:
                await ls.wait_complete(30)
                assert read_downloaded(torrent, str(tmp_path / "dl")) == {"/".join(f.path): files["/".join(f.path)] for f in torrent.files}
            finally:
                await lc.stop()
        finally:
            proc.terminate()
            await asyncio.wait_for(proc.wait(), 10)

    run(go(), 90)


def test_main_returns_codes_in_process(tmp_path, capsys):
    f = tmp_path / "f"
    f.write_bytes(b"x" * 100)
    assert main(["create", str(f), "-o", str(tmp_path / "f.torrent"), "-q"]) == 0
    assert main(["info", str(tmp_path / "f.torrent")]) == 0
    assert "info-hash" in capsys.readouterr().out
    assert main(["info", str(tmp_path / "nope")]) == 1
