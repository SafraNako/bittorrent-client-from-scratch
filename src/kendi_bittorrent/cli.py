"""The ``bt`` command: make, inspect, check, download and seed torrents; run a tracker; ask a tracker about a torrent."""
from __future__ import annotations

import argparse
import asyncio
import os
import sys
import time
from typing import Dict, Optional, Sequence, Tuple

from . import __version__
from . import tracker as trk
from .metainfo import Torrent, TorrentError, create_torrent, parse_magnet
from .session import Client, Session, Settings
from .storage import Storage
from .tracker_server import serve


def human_bytes(n: float) -> str:
    for unit in ("B", "KiB", "MiB", "GiB", "TiB"):
        if abs(n) < 1024 or unit == "TiB":
            return "%d B" % n if unit == "B" else "%.1f %s" % (n, unit)
        n /= 1024
    return "%d" % n  # pragma: no cover


def human_time(seconds: float) -> str:
    if seconds != seconds or seconds > 99 * 3600:
        return "--:--"
    s = int(seconds)
    return "%d:%02d:%02d" % (s // 3600, s % 3600 // 60, s % 60) if s >= 3600 else "%02d:%02d" % (s // 60, s % 60)


def parse_peer(text: str) -> Tuple[str, int]:
    host, sep, port = text.rpartition(":")
    if not sep or not port.isdigit() or not 0 < int(port) < 65536:
        raise argparse.ArgumentTypeError("a peer is HOST:PORT, not %r" % text)
    return host.strip("[]"), int(port)


def parse_range(text: str) -> Tuple[int, int]:
    a, sep, b = text.partition("-")
    try:
        first, last = int(a), int(b) if sep else int(a)
    except ValueError:
        raise argparse.ArgumentTypeError("a piece range is FIRST-LAST, not %r" % text) from None
    if first < 0 or last < first:
        raise argparse.ArgumentTypeError("a piece range is FIRST-LAST with FIRST <= LAST")
    return first, last


def load(source: str) -> Torrent:
    return Torrent.from_file(source)


# ------------------------------------------------------------------------------------------------------------------------------ info / magnet / create / verify


def cmd_info(args) -> int:
    if args.source.startswith("magnet:"):
        m = parse_magnet(args.source)
        print("magnet link")
        print("  info-hash : %s" % m.info_hash_hex)
        print("  name      : %s" % (m.name or "(none)"))
        for t in m.trackers:
            print("  tracker   : %s" % t)
        for h, p in m.peers:
            print("  peer      : %s:%d" % (h, p))
        return 0
    t = load(args.source)
    print("name         : %s" % t.name)
    print("info-hash    : %s" % t.info_hash_hex)
    print("size         : %s (%d bytes) in %d file%s" % (human_bytes(t.length), t.length, len([f for f in t.files if not f.padding]), "" if len(t.files) == 1 else "s"))
    print("pieces       : %d of %s" % (t.num_pieces, human_bytes(t.piece_length)))
    flags = [x for x, on in (("private", t.private), ("hybrid v1+v2 (v1 half used)", t.hybrid)) if on]
    if flags:
        print("flags        : %s" % ", ".join(flags))
    for i, tier in enumerate(t.trackers):
        print("tracker %d    : %s" % (i, "  ".join(tier)))
    for w in t.web_seeds:
        print("web seed     : %s" % w)
    if t.comment:
        print("comment      : %s" % t.comment)
    if t.created_by:
        print("created by   : %s" % t.created_by)
    if t.creation_date is not None:
        print("created      : %s" % time.strftime("%Y-%m-%d %H:%M:%S UTC", time.gmtime(t.creation_date)))
    if args.files:
        print("files:")
        for i, f in enumerate(t.files):
            if not f.padding:
                print("  %3d  %12d  %s" % (i, f.length, "/".join(f.path)))
    return 0


def cmd_magnet(args) -> int:
    print(load(args.torrent).magnet(trackers=not args.no_trackers))
    return 0


def cmd_create(args) -> int:
    last = [0.0]

    def progress(done: int, total: int) -> None:
        if args.quiet or time.monotonic() - last[0] < 0.25 and done != total:
            return
        last[0] = time.monotonic()
        sys.stderr.write("\rhashing %5.1f%%" % (100.0 * done / total))
        sys.stderr.flush()

    data = create_torrent(
        args.path, piece_length=args.piece_length * 1024 if args.piece_length else None, trackers=[[t] for t in args.tracker] if not args.tier else
        [list(args.tracker)], web_seeds=args.web_seed, private=args.private, comment=args.comment,
        creation_date=int(time.time()) if args.date else None, name=args.name, progress=progress)
    if not args.quiet:
        sys.stderr.write("\r" + " " * 20 + "\r")
    out = args.output or os.path.basename(os.path.abspath(args.path)) + ".torrent"
    with open(out, "wb") as fh:
        fh.write(data)
    t = Torrent.from_bytes(data)
    print("%s: %s, %d pieces of %s, info-hash %s" % (out, human_bytes(t.length), t.num_pieces, human_bytes(t.piece_length), t.info_hash_hex))
    return 0


def cmd_verify(args) -> int:
    t = load(args.torrent)
    storage = Storage(t, args.dir)
    last = [0.0]

    def progress(done: int, total: int) -> None:
        if time.monotonic() - last[0] > 0.25:
            last[0] = time.monotonic()
            sys.stderr.write("\rchecking %5.1f%%" % (100.0 * done / total))
            sys.stderr.flush()

    have = storage.check(progress)
    sys.stderr.write("\r" + " " * 20 + "\r")
    bad = [i for i in range(t.num_pieces) if not have.has(i)]
    print("%d of %d pieces are correct (%s of %s)" % (have.count(), t.num_pieces, human_bytes(sum(t.piece_size(i) for i in have)), human_bytes(t.length)))
    if bad:
        incomplete = sorted({i for i, f in enumerate(t.files) if not f.padding for p in t.pieces_of_file(i) if not have.has(p)})
        for i in incomplete[:20]:
            print("  incomplete: %s" % "/".join(t.files[i].path))
        if len(incomplete) > 20:
            print("  ... and %d more files" % (len(incomplete) - 20))
        return 2
    return 0


# ------------------------------------------------------------------------------------------------------------------------------ download / seed


def status_line(s: Session) -> str:
    st = s.status()
    left = (1 - s.progress) * (s.torrent.length if s.torrent else 0)
    eta = left / s.down.rate() if s.down.rate() > 1 else float("nan")
    if s.state == "checking":
        done, total = s.check_progress
        return "checking files %5.1f%%" % (100.0 * done / total if total else 0)
    if s.state == "metadata":
        return "fetching the torrent's metadata from %d peers" % st["peers"]
    return "%-28.28s %5.1f%%  %d/%d pieces  peers %d (%d seeds)  down %s/s  up %s/s  eta %s" % (
        st["name"], 100 * s.progress, st["pieces"], st["total_pieces"], st["peers"], st["seeds"], human_bytes(s.down.rate()), human_bytes(s.up.rate()),
        human_time(eta) if s.state == "downloading" else "done")


async def run_download(args) -> int:
    settings = Settings(
        listen_port=args.port, max_peers=args.max_peers, enable_upload=not args.no_upload, enable_fast=not args.no_fast, enable_pex=not args.no_pex,
        download_limit=args.down_limit * 1024 if args.down_limit else None, upload_limit=args.up_limit * 1024 if args.up_limit else None,
        use_trackers=not args.no_trackers, enable_dht=not args.no_dht, listen_host=args.listen)
    client = Client(settings)
    await client.start()
    opts = dict(peers=args.peer, sequential=args.sequential, recheck=args.recheck, piece_range=args.pieces)
    try:
        if args.source.startswith("magnet:"):
            session = await client.add_magnet(args.source, args.dir, **opts)
        else:
            torrent = load(args.source)
            if args.files:
                try:
                    wanted = [int(x) for x in args.files.split(",")]
                except ValueError:
                    raise TorrentError("--files takes a comma-separated list of file numbers (see `bt info --files`)") from None
                if any(not 0 <= w < len(torrent.files) for w in wanted):
                    raise TorrentError("no such file number (the torrent has %d files)" % len(torrent.files))
                opts["wanted_files"] = wanted
            session = await client.add_torrent(torrent, args.dir, **opts)
        started = time.monotonic()
        quiet = args.quiet
        waiter = asyncio.ensure_future(session.wait_complete())
        while not waiter.done():
            if not quiet:
                sys.stderr.write("\r\x1b[K" + status_line(session))
                sys.stderr.flush()
            await asyncio.wait({waiter}, timeout=0.5)
            if args.timeout and time.monotonic() - started > args.timeout and not waiter.done():
                waiter.cancel()
                raise TorrentError("not finished after %d seconds" % args.timeout)
        waiter.result()
        if not quiet:
            sys.stderr.write("\r\x1b[K")
        t = session.torrent
        assert t is not None
        print("%s: %s %s in %s (%s downloaded, %s wasted)" % (
            t.name, "complete" if session.have is not None and session.have.all() else "the wanted pieces are complete",
            human_bytes(sum(t.piece_size(i) for i in session.have or [])), human_time(time.monotonic() - started), human_bytes(session.downloaded),
            human_bytes(session.wasted)), flush=True)
        if args.seed or args.seed_time:
            if not quiet:
                sys.stderr.write("seeding on port %d; Ctrl-C to stop\n" % client.port)
            end = time.monotonic() + args.seed_time if args.seed_time else float("inf")
            while time.monotonic() < end:
                if not quiet:
                    sys.stderr.write("\r\x1b[K" + status_line(session))
                    sys.stderr.flush()
                await asyncio.sleep(0.5)
        return 0
    finally:
        await client.stop()


def cmd_download(args) -> int:
    try:
        return asyncio.run(run_download(args))
    except KeyboardInterrupt:
        sys.stderr.write("\ninterrupted: progress is saved, run the same command to continue\n")
        return 130


def cmd_seed(args) -> int:
    args.seed = True
    args.pieces = None
    args.files = None
    args.sequential = False
    args.no_fast = False
    args.no_pex = False
    args.no_upload = False
    args.recheck = False
    args.timeout = 0
    args.seed_time = args.seed_time or 0
    return cmd_download(args)


# ------------------------------------------------------------------------------------------------------------------------------ tracker


def cmd_tracker(args) -> int:
    async def run() -> None:
        http, udp = await serve(args.host, args.port, args.udp_port if args.udp_port is not None else None, args.interval)
        print("HTTP tracker: %s" % http.announce_url)
        if udp:
            print("UDP tracker : %s" % udp.announce_url)
        sys.stdout.flush()
        try:
            await asyncio.Event().wait()
        finally:
            await http.stop()
            if udp:
                await udp.stop()

    try:
        asyncio.run(run())
    except KeyboardInterrupt:
        pass
    return 0


def cmd_scrape(args) -> int:
    hashes = []
    for h in args.info_hash:
        if os.path.isfile(h):
            hashes.append(load(h).info_hash)
        else:
            try:
                b = bytes.fromhex(h)
            except ValueError:
                raise TorrentError("%r is neither a .torrent file nor 40 hex digits" % h) from None
            if len(b) != 20:
                raise TorrentError("an info-hash is 40 hex digits")
            hashes.append(b)
    result: Dict[bytes, trk.ScrapeEntry] = asyncio.run(trk.scrape(args.tracker, hashes))
    for h in hashes:
        e = result.get(h, trk.ScrapeEntry())
        print("%s  seeds %d  leechers %d  completed %d" % (h.hex(), e.complete, e.incomplete, e.downloaded))
    return 0


# ------------------------------------------------------------------------------------------------------------------------------ parser


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="bt", description="A BitTorrent client, tracker and .torrent tool written from scratch.")
    p.add_argument("--version", action="version", version="bt " + __version__)
    sub = p.add_subparsers(dest="command", required=True)

    s = sub.add_parser("info", help="show what is in a .torrent file or a magnet link")
    s.add_argument("source", help="a .torrent file or a magnet: link")
    s.add_argument("--files", action="store_true", help="list the files with their numbers")
    s.set_defaults(func=cmd_info)

    s = sub.add_parser("magnet", help="print the magnet link of a .torrent file")
    s.add_argument("torrent")
    s.add_argument("--no-trackers", action="store_true")
    s.set_defaults(func=cmd_magnet)

    s = sub.add_parser("create", help="make a .torrent file from a file or a folder")
    s.add_argument("path")
    s.add_argument("-o", "--output", help="the .torrent to write (default: NAME.torrent in the current folder)")
    s.add_argument("-t", "--tracker", action="append", default=[], metavar="URL", help="a tracker announce URL (repeat for several; each its own tier)")
    s.add_argument("--tier", action="store_true", help="put all the trackers in one tier (equivalent mirrors) instead of one tier each")
    s.add_argument("-l", "--piece-length", type=int, metavar="KiB", help="piece size in KiB (default: chosen from the total size)")
    s.add_argument("--private", action="store_true", help="a private torrent (BEP 27): trackers only, no DHT or peer exchange")
    s.add_argument("--web-seed", action="append", default=[], metavar="URL")
    s.add_argument("--comment")
    s.add_argument("--name", help="the name of the torrent (default: the file or folder name)")
    s.add_argument("--date", action="store_true", help="record the creation date (without it, the same input gives the same .torrent every time)")
    s.add_argument("-q", "--quiet", action="store_true")
    s.set_defaults(func=cmd_create)

    s = sub.add_parser("verify", help="check which pieces of a torrent are on disk and correct")
    s.add_argument("torrent")
    s.add_argument("-d", "--dir", default=".", help="the folder that holds (or will hold) the torrent's files")
    s.set_defaults(func=cmd_verify)

    def client_options(s) -> None:
        s.add_argument("-d", "--dir", default=".", help="where to save (default: here)")
        s.add_argument("--peer", action="append", default=[], type=parse_peer, metavar="HOST:PORT", help="a peer to connect to (repeat for several)")
        s.add_argument("--port", type=int, default=0, help="the port to listen on (default: any free port)")
        s.add_argument("--listen", default="0.0.0.0", help="the address to listen on (default 0.0.0.0)")
        s.add_argument("--max-peers", type=int, default=50)
        s.add_argument("--down-limit", type=int, metavar="KiB/s")
        s.add_argument("--up-limit", type=int, metavar="KiB/s")
        s.add_argument("--no-trackers", action="store_true", help="do not talk to trackers (use only the DHT, --peer and what peers tell us)")
        s.add_argument("--no-dht", action="store_true", help="do not look for peers in the DHT")
        s.add_argument("-q", "--quiet", action="store_true")
        s.add_argument("--seed-time", type=int, default=0, metavar="SECONDS", help="keep seeding this long after the download")

    s = sub.add_parser("download", help="download a torrent (a .torrent file or a magnet link)")
    s.add_argument("source")
    client_options(s)
    s.add_argument("--files", metavar="N,N,...", help="download only these files (numbers from `bt info --files`)")
    s.add_argument("--pieces", type=parse_range, metavar="FIRST-LAST", help="download only these pieces (inclusive)")
    s.add_argument("--sequential", action="store_true", help="download the pieces in order")
    s.add_argument("--seed", action="store_true", help="keep seeding until Ctrl-C when done")
    s.add_argument("--no-upload", action="store_true", help="never upload (a leech-only client)")
    s.add_argument("--no-fast", action="store_true", help="do not use the Fast Extension (BEP 6)")
    s.add_argument("--no-pex", action="store_true", help="do not use peer exchange (BEP 11)")
    s.add_argument("--recheck", action="store_true", help="hash every file again instead of trusting the resume data")
    s.add_argument("--timeout", type=int, default=0, metavar="SECONDS", help="give up after this long")
    s.set_defaults(func=cmd_download)

    s = sub.add_parser("seed", help="check the files of a torrent and serve them until Ctrl-C")
    s.add_argument("source", metavar="torrent")
    client_options(s)
    s.set_defaults(func=cmd_seed)

    s = sub.add_parser("tracker", help="run a tracker")
    s.add_argument("--host", default="127.0.0.1")
    s.add_argument("--port", type=int, default=6969, help="the HTTP port (0: any)")
    s.add_argument("--udp-port", type=int, default=None, help="also run a UDP tracker on this port")
    s.add_argument("--interval", type=int, default=60, help="seconds between announces (default 60)")
    s.set_defaults(func=cmd_tracker)

    s = sub.add_parser("scrape", help="ask a tracker how many seeds and leechers a torrent has")
    s.add_argument("tracker", help="the tracker's announce URL (http, https or udp)")
    s.add_argument("info_hash", nargs="+", help="40 hex digits, or a .torrent file")
    s.set_defaults(func=cmd_scrape)
    return p


def main(argv: Optional[Sequence[str]] = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        return args.func(args)
    except (TorrentError, trk.TrackerError, OSError, RuntimeError, ValueError) as e:
        print("bt: %s" % e, file=sys.stderr)
        return 1
    except KeyboardInterrupt:
        return 130


if __name__ == "__main__":  # pragma: no cover
    sys.exit(main())
