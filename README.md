# bittorrent-client-from-scratch

A **BitTorrent client, tracker and .torrent tool** written from scratch in pure Python (3.9+, `asyncio`, standard library only): it makes
and reads `.torrent` files and magnet links, talks to HTTP, HTTPS and UDP trackers, finds peers through the mainline DHT, downloads and
seeds over the peer wire protocol (with the Fast Extension, metadata exchange and peer exchange), checks every piece against its SHA-1, and
can run a tracker of its own.  It is checked against other people's implementations (libtorrent, aria2) and against the **real Ubuntu swarm**:
real peers (rTorrent, qBittorrent) sent it the first ten megabytes of the Ubuntu Server ISO, and every piece matched the hashes in Ubuntu's own
`.torrent`.

```
$ bt info ubuntu-26.04.1-live-server-amd64.iso.torrent
name         : ubuntu-26.04.1-live-server-amd64.iso
info-hash    : e4f19cf636409b72571766c2ae89c98fc21a109d
size         : 2.7 GiB (2927861760 bytes) in 1 file
pieces       : 11169 of 256.0 KiB
tracker 0    : https://torrent.ubuntu.com/announce
tracker 1    : https://ipv6.torrent.ubuntu.com/announce
$ bt download ubuntu-26.04.1-live-server-amd64.iso.torrent -d ubuntu --pieces 0-39 --no-upload
ubuntu-26.04.1-live-server-amd64.iso: the wanted pieces are complete 10.0 MiB in 00:12 (10.0 MiB downloaded, 1.7 MiB wasted)
$ bt create src -t http://tracker.example/announce -o src.torrent
/tmp/bt-readme-demo.torrent: 196.1 KiB, 13 pieces of 16.0 KiB, info-hash 7c60b8207f10c1ae8ffbbba2944ad726724ef7d8
$ bt seed src.torrent -d .                         # check what is on disk, then serve it until Ctrl-C
```

## What BitTorrent is

A torrent is a list of SHA-1 hashes, one per fixed-size *piece* of a file (or of the whole of a directory, its files laid end to end).  A
peer that has a piece can give it to one that does not; the receiver checks it against the hash, so nobody has to be trusted.  The 20-byte hash
of the torrent's `info` dictionary, the **info-hash**, is the torrent's name in the swarm.  Peers are found from a **tracker** (a phone book that
answers "who else has this?"), from each other (**peer exchange**) or from the **DHT** (a phone book spread over all the clients).  What makes it
more than a file transfer is how the peers treat each other: they ask for the **rarest** piece first so that every piece survives in the swarm,
and they only **upload to the peers that upload to them** (*tit for tat*), plus one lucky stranger at a time.

## What is in it

| | |
|---|---|
| `bencode.py` | the serialization of everything: strict decoder (no leading zeros, no `i-0e`, depth limit), canonical encoder, and `raw_value`, which cuts the `info` dictionary out of a file as written, because the info-hash is of *those* bytes and some real torrents have unsorted keys |
| `metainfo.py` | reading `.torrent` files (single and multi-file, hybrid v1+v2 with BEP 47 pad files, announce tiers, web seeds, private flag, hostile paths refused) and *making* them (deterministic: same folder, same info-hash); magnet links (hex and base32 hashes) |
| `wire.py`, `bitfield.py` | the peer wire protocol: handshake, all the messages of BEP 3 and the Fast Extension (BEP 6, including the *allowed fast* set), compact peer lists; no sockets |
| `extensions.py` | the extension protocol (BEP 10), `ut_metadata` (BEP 9: a magnet link's way to get the torrent from peers) and `ut_pex` (BEP 11) |
| `tracker.py` | HTTP and HTTPS announce with compact peers (BEP 3, 23, 7), the UDP protocol (BEP 15: connection ids, retransmission with exponential back-off), scrape |
| `tracker_server.py` | a tracker of our own, HTTP and UDP, over one in-memory registry |
| `dht.py` | the mainline DHT (BEP 5) as a read-only client (BEP 43): iterative Kademlia lookups for the peers of an info-hash |
| `storage.py` | the stream of pieces mapped onto files: reads and writes across file boundaries, sparse growth, zero-length and pad files, path-escape and symlink guards, re-checking, fast resume |
| `picker.py` | what to ask for: finish what you started, rarest first, random first, sequential, endgame with cancels, per-block ownership, blame for bad pieces |
| `choker.py` | whom to upload to: tit for tat with an optimistic slot; rate meters and token-bucket limiters |
| `peer.py`, `session.py` | the engine: one `Peer` per connection (handshake, message loop, request pipeline, uploader), one `Session` per torrent (trackers, connecting, requesting, verifying, choking, PEX, metadata, resume), one `Client` that listens |
| `cli.py` | `bt info`, `create`, `verify`, `download`, `seed`, `magnet`, `tracker`, `scrape` |

### What is supported

| BEP | what | |
|---|---|---|
| 3 | the protocol, announce, scrape convention | yes |
| 5, 43 | the DHT, **read-only**: finds peers, never announces or answers | lookups only |
| 6 | Fast Extension (have-all/none, allowed-fast, reject, suggest) | yes |
| 7, 23 | compact peer lists, IPv4 and IPv6 | yes (parsing; connections work over both) |
| 9, 10 | magnet links: the torrent comes from the peers, 16 KiB at a time, checked against the info-hash | yes |
| 11 | peer exchange | yes |
| 12 | announce tiers | yes |
| 15 | UDP trackers | yes |
| 27 | private torrents: no DHT, no PEX, no metadata served | yes |
| 47 | pad files of hybrid torrents: read as zeros, never stored | yes |
| 19 | web seeds | parsed, not used |
| 29, 52 | uTP, BitTorrent v2 (a v1+v2 *hybrid* is read through its v1 half) | no |

## How it is checked

`pytest`: **277 tests in the normal run (about 45 s on every platform in CI), 32 more that need other BitTorrent clients, 4 that use the real internet**.  The layers, from the cheapest to the one nobody controls:

| layer | against | what it settles |
|---|---|---|
| **1. The specifications** | the examples of BEP 3 and 23, the worked *allowed fast* set of BEP 6 (1059 431 808 1217 287 376 1188), the packet layouts of BEP 15 byte by byte, 20,000 random strings thrown at the bencode decoder and 20,000 at the peer-wire decoder | the arithmetic and the formats, written by the people who made the protocol |
| **2. A swarm on the loopback interface** | up to five of these clients and our own tracker, real sockets, real files; a hand-written peer that sends corrupt blocks, lies about its bitfield, never answers, floods requests, sends garbage | that pieces move, trade, resume, throttle, survive a dying seed; that a bad peer is found out, banned, and costs nothing |
| **3. libtorrent 2.1.3** (the engine of qBittorrent and Deluge), 29 tests | torrents made by us and read by libtorrent and the other way round (single, multi-file, Unicode names, hybrid v1+v2 with pad files): same info-hash, same piece hashes, same files; libtorrent seeds and we download; we seed and libtorrent downloads, hashing every piece we send; a magnet link both ways (metadata of 3 pieces of 16 KiB each way); libtorrent announces to our HTTP and our UDP tracker; our client finds libtorrent through our tracker | that *another* implementation, written by other people, agrees on every byte |
| **4. aria2 1.37.0**, 3 tests | we download from aria2 (found through our tracker); aria2 downloads from us; a mixed swarm | a second, independent code base (C++, no libtorrent) with its own habits (see below) |
| **5. The real swarm**, 4 tests (`BT_REALNET=1`) | Ubuntu's own `.torrent` (pinned by SHA-256), its HTTPS tracker (scrape: 757 seeds), a public UDP tracker (`tracker.opentrackr.org`), and the first **40 pieces (10 MiB)** of the 2.9 GB Ubuntu Server ISO from the live swarm, found through the DHT | real peers, real NATs, real mistakes. On this machine the peers were **rTorrent/libtorrent 0.13.6 and 0.16.25, qBittorrent 5.1.4 and 5.3.x**; run by GitHub's own runner the same test met **BiglyBT 4.2.0.0 and qBittorrent 4.3.9**. Every piece is hashed again with `hashlib` outside the client, and the bytes are an ISO 9660 image (`Ubuntu-Server 26.04.1 LTS amd64`), not just bytes with the right hash |

Layers 3 and 4 run in CI on every push (`BT_REQUIRE_INTEROP=1`: a missing install is a failure, never a silent skip); layer 5 is a separate
workflow, run by hand and weekly, because a swarm is not under our control.  The macOS wheels of libtorrent need macOS 15, so on an older Mac
layers 3 and 4 run in CI only.

### What the other clients found

The checks were not only confirmations.  What they found (and the tests that now hold each one):

* **aria2 sends two bitfield messages** (`have_none` and then a `bitfield`) where BEP 6 allows one.  The client closed the connection ("a second bitfield"), aria2 reconnected, got a piece or two, was cut off
  again: 6 KiB/s.  Now a later one is merged into what the peer said before, and a flood of them is still refused.
* **aria2 says "not interested" as soon as it has asked for everything**, while its requests are still queued with us.  The client threw the queue away, as if the message cancelled it; aria2 waited for blocks that never came.
  `not interested` only means "nothing *more*".
* **A peer that loses interest was choked at the next rechoke** even though there were free slots; aria2 then waits a long time before asking again.  Unchoked peers that lost interest now keep their slot until it is needed.
* **Two clients that connect to each other at the same moment** each saw "already connected" for one of the two connections and closed it, so *neither* stayed (found by the loopback swarm).  Now both pick the connection started by the client with the smaller peer id.
* **Ubuntu's tracker gives one peer per announce** (and answers HTTP 503 to anyone who asks too often), so a tracker-only client sits alone in a swarm of 757 seeds.  The DHT is what real clients use for this; that is why this client has one.
* A seed told to have no upload slots still unchoked its *optimistic* peer; a half-downloaded piece of a file that was then deselected was still being asked for in the endgame (both found by the loopback swarm tests).


## Not done, and limits

* **No encryption** (the message stream encryption of the old clients), **no uTP**, **no BitTorrent v2** (v2-only torrents are refused with a clear
  message; hybrids work), **no web seeds** (they are read, not used), **no UPnP/NAT-PMP**: behind a NAT the client downloads but cannot be reached
  by peers that are not told about it by the tracker.
* The DHT part is a **read-only** client: it asks for peers and never answers questions or announces, so a torrent that exists only in the DHT
  still gets found by us but we are not found through it.
* IPv6 peers are understood and connected to; the client **listens on IPv4** only unless you pass `--listen ::`.
* Selecting files downloads every piece that overlaps them; a piece shared with an unselected neighbour puts a few bytes into that file too.
* Resume data lives in `.bt-resume/` inside the download folder and is trusted only while every file has the same size and modification
  time; otherwise the folder is hashed again.
* Pure Python is not fast.  See below.

## Speed

`python3 benchmarks/bench.py` (Python 3.13, an Intel Core i5-7360U laptop from 2017 doing other work at the same time):

```
python 3.13.14 on darwin
bencode: a 240 kB torrent of 12,000 pieces decodes in 0.02 ms; one of 5,000 files (238 kB) decodes in 37 ms and encodes in 20 ms
piece picker, 11169 pieces and 50 peers: 5,231 block picks/s
making a .torrent of 64 MiB: 815 MiB/s (a bare SHA-1 of the same file: 723 MiB/s)
a 48 MiB torrent from one client to another over loopback: 74 MiB/s (622 Mbit/s)
```

Hashing is done by `hashlib` (C), which is why making a torrent runs at the speed of SHA-1 itself.  A home connection is a hundred times slower than the last line, so the client is limited by the network, not by Python.

## Using it

```
bt create PATH [-t TRACKER]... [-l KiB] [--private] [--web-seed URL] [--comment TEXT] [-o FILE]
bt info FILE|MAGNET [--files]              bt magnet FILE
bt verify FILE -d DIR                      which pieces are on disk and right
bt download FILE|MAGNET -d DIR [--peer HOST:PORT]... [--files 0,2] [--pieces 0-39] [--sequential]
                        [--seed] [--no-upload] [--down-limit KiB/s] [--up-limit KiB/s] [--no-dht] [--no-trackers]
bt seed FILE -d DIR                        check the files in DIR and serve them until Ctrl-C
bt tracker [--port 6969] [--udp-port N]    bt scrape TRACKER-URL HASH|FILE...
```

As a library:

```python
import asyncio
from kendi_bittorrent.session import Client, Settings
from kendi_bittorrent.metainfo import Torrent

async def main():
    async with Client(Settings(listen_port=51413)) as client:
        session = await client.add_torrent(Torrent.from_file("x.torrent"), "downloads")
        await session.wait_complete()
        print(session.status())

asyncio.run(main())
```

On a Mac with Python from python.org the root certificates are not installed, and HTTPS trackers fail certificate verification (which stays on); point
`SSL_CERT_FILE=/etc/ssl/cert.pem` at the system bundle.

## Running the tests

```
python3 -m pip install pytest
python3 -m pytest -m "not interop and not realnet"          # everything that needs only this repository (about 40 s)
pip install libtorrent && sudo apt-get install aria2        # (Linux; the libtorrent wheels for macOS need macOS 15)
BT_REQUIRE_INTEROP=1 python3 -m pytest -m interop           # the other implementations as oracles
BT_REALNET=1 python3 -m pytest tests/test_realnet.py -s     # Ubuntu's torrent and the real swarm (needs the internet)
```

## License

MIT.
