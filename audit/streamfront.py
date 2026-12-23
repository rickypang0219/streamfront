"""Small WebSocket transport for the real Streamfront V3 RAM gateway."""

from __future__ import annotations

import asyncio
import struct
import time
from contextlib import asynccontextmanager
from typing import TYPE_CHECKING

from websockets.asyncio.client import connect
from websockets.asyncio.server import serve
from websockets.exceptions import WebSocketException

from foundation_model import EventId, FetchRange, StreamEvent, TopicKey
from foundation_model.v3 import Bucket, Frame, LinkBudget, RamGateway, Result, Window

from .common import CAPACITY, EPOCH, HEADER, PAGE, ROW_SIZE, Channel, Gap, Offline

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator

    from websockets.asyncio.client import ClientConnection
    from websockets.asyncio.server import ServerConnection

    from .common import Endpoint

QUERY = struct.Struct("!QH")
NUMBER = struct.Struct("!Q")
LIMIT = 1 << 30


class Lane:
    def __init__(self, name: str) -> None:
        self.topic = TopicKey("test", "sim", name, "snapshot")
        self.log = RamGateway[bytes](self.topic, EPOCH, Window(CAPACITY, CAPACITY, PAGE, ROW_SIZE))
        self.budget = LinkBudget(Bucket(LIMIT, LIMIT), Bucket(LIMIT, LIMIT))
        self.head = 0

    def handle(self, command: bytes) -> bytes:
        op, body = command[:1], command[1:]
        if op == b"H":
            return NUMBER.pack(self.head)
        if op == b"P" and len(body) == ROW_SIZE:
            epoch, seq = HEADER.unpack_from(body)
            key = EventId(epoch, self.topic, seq)
            frame = Frame(StreamEvent(key, time.time_ns(), body), seq)
            if self.log.append(frame, len(body)):
                self.head = seq
                return b"OK"
        if op == b"R" and len(body) == QUERY.size:
            start, count = QUERY.unpack(body)
            request = FetchRange(EPOCH, self.topic, start, start + count - 1)
            result = self.log.fetch(request, self.budget, time.monotonic_ns())
            if isinstance(result, Result):
                return result.name.encode()
            return b"".join(frame.event.payload for frame in result)
        return b"REJECT"


async def run_server(host: str, port: int) -> None:
    lanes: dict[str, Lane] = {}

    async def handle(socket: ServerConnection) -> None:
        request = await socket.recv()
        if not isinstance(request, str):
            return
        mode, name = request.split(" ", 1)
        owner = mode == "create"
        if owner:
            if name in lanes:
                return
            lanes[name] = Lane(name)
        if name not in lanes:
            return
        lane = lanes[name]
        try:
            await socket.send(b"OK")
            async for msg in socket:
                if isinstance(msg, bytes):
                    await socket.send(lane.handle(msg))
        except WebSocketException:
            return
        finally:
            if owner:
                del lanes[name]

    async with serve(handle, host, port, compression=None, max_size=2048):
        await asyncio.Future()


class Remote(Channel):
    def __init__(self, socket: ClientConnection) -> None:
        self.socket = socket

    async def exchange(self, command: bytes) -> bytes:
        await self.socket.send(command)
        result = await self.socket.recv()
        if not isinstance(result, bytes):
            reason = "invalid response"
            raise Gap(reason)
        return result

    async def append(self, data: bytes) -> None:
        if await self.exchange(b"P" + data) != b"OK":
            reason = "append refused"
            raise Gap(reason)

    async def head(self) -> int:
        return NUMBER.unpack(await self.exchange(b"H"))[0]

    async def read(self, start: int, count: int) -> list[bytes]:
        data = await self.exchange(b"R" + QUERY.pack(start, count))
        if len(data) % ROW_SIZE:
            reason = f"range {start} unavailable: {data!r}"
            raise Gap(reason)
        return [data[i : i + ROW_SIZE] for i in range(0, len(data), ROW_SIZE)]


@asynccontextmanager
async def session(target: Endpoint, *, create: bool) -> AsyncGenerator[Channel]:
    try:
        async with connect(
            f"ws://{target.host}:{target.port}", compression=None, proxy=None, close_timeout=0.2
        ) as socket:
            await socket.send(("create " if create else "read ") + target.name)
            if await socket.recv() != b"OK":
                reason = "unknown lane"
                raise Gap(reason)
            yield Remote(socket)
    except WebSocketException as error:
        raise Offline(str(error)) from error
