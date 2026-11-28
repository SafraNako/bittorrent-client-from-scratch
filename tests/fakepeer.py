"""A peer written by hand on raw sockets, for the tests that need a peer that does what no honest client does: send corrupt data, lie in its
bitfield, flood requests, send garbage.  It speaks just enough of the protocol to get a handshake and a bitfield across."""
from __future__ import annotations

import asyncio
import struct
from typing import Callable, List, Optional, Tuple

from kendi_bittorrent import wire
from kendi_bittorrent.bitfield import Bitfield


class FakePeer:
    def __init__(self, info_hash: bytes, num_pieces: int, data_for: Optional[Callable[[int, int, int], bytes]] = None, *, peer_id: bytes = b"-FAKE00-" + b"x" * 12,
                 reserved: bytes = bytes(8), have: Optional[Bitfield] = None, unchoke: bool = True) -> None:
        self.info_hash = info_hash
        self.num_pieces = num_pieces
        self.data_for = data_for
        self.peer_id = peer_id
        self.reserved = reserved
        self.have = have if have is not None else Bitfield.full(num_pieces)
        self.unchoke = unchoke
        self.requests: List[Tuple[int, int, int]] = []
        self.connections = 0
        self.closed_by_remote = asyncio.Event()
        self.port = 0
        self.messages: List[Tuple[int, object]] = []
        self._server: Optional[asyncio.AbstractServer] = None

    async def start(self) -> None:
        self._server = await asyncio.start_server(self._handle, "127.0.0.1", 0)
        self.port = self._server.sockets[0].getsockname()[1]

    async def stop(self) -> None:
        if self._server:
            self._server.close()
            await self._server.wait_closed()

    async def _handle(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        self.connections += 1
        try:
            hs = await reader.readexactly(68)
            _, ih, _ = wire.parse_handshake(hs)
            if ih != self.info_hash:
                writer.close()
                return
            writer.write(wire.make_handshake(self.info_hash, self.peer_id, self.reserved))
            await self.on_connected(reader, writer)
        except (asyncio.IncompleteReadError, ConnectionError, wire.ProtocolError, OSError):
            pass
        finally:
            self.closed_by_remote.set()
            writer.close()

    async def on_connected(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        """The honest-looking default: bitfield, unchoke when asked, answer requests with ``data_for``."""
        writer.write(wire.bitfield(self.have.to_bytes()))
        await writer.drain()
        while True:
            (n,) = struct.unpack(">I", await reader.readexactly(4))
            if n == 0:
                continue
            mtype, payload = wire.decode_message(await reader.readexactly(n))
            self.messages.append((mtype, payload))
            if mtype == wire.INTERESTED and self.unchoke:
                writer.write(wire.unchoke())
            elif mtype == wire.REQUEST:
                index, begin, length = payload  # type: ignore[misc]
                self.requests.append((index, begin, length))
                if self.data_for is not None:
                    writer.write(wire.piece(index, begin, self.data_for(index, begin, length)))
            await writer.drain()


async def connect_raw(host: str, port: int, info_hash: bytes, peer_id: bytes = b"-RAW000-" + b"y" * 12, reserved: bytes = bytes(8)):
    """Connect to a client and complete the handshake by hand; returns ``(reader, writer, their_handshake_tuple)``."""
    reader, writer = await asyncio.open_connection(host, port)
    writer.write(wire.make_handshake(info_hash, peer_id, reserved))
    data = await asyncio.wait_for(reader.readexactly(68), 5)
    return reader, writer, wire.parse_handshake(data)


async def read_message(reader: asyncio.StreamReader, timeout: float = 5.0) -> Tuple[int, object]:
    (n,) = struct.unpack(">I", await asyncio.wait_for(reader.readexactly(4), timeout))
    if n == 0:
        return wire.KEEPALIVE, None
    return wire.decode_message(await asyncio.wait_for(reader.readexactly(n), timeout))


async def expect_closed(reader: asyncio.StreamReader, timeout: float = 5.0) -> bool:
    """Read until the other side closes the connection (True) or ``timeout`` passes (False)."""
    try:
        while True:
            data = await asyncio.wait_for(reader.read(65536), timeout)
            if not data:
                return True
    except asyncio.TimeoutError:
        return False
    except (ConnectionError, OSError):
        return True
