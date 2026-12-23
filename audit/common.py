"""One publisher and a bounded log per (source, symbol, kind, epoch)."""

from __future__ import annotations

import struct
from abc import ABC, abstractmethod
from contextlib import asynccontextmanager
from dataclasses import dataclass, replace
from typing import TYPE_CHECKING
from uuid import uuid4

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator

CAPACITY = 1024
PAGE = 64
EPOCH = 7
BODY = b"1" * 500
HEADER = struct.Struct("!QQ")
ROW_SIZE = HEADER.size + len(BODY)


class Gap(Exception):
    """Fetching the requested prefix would skip data."""


class Offline(Exception):
    """I/O can be retried from the caller's last applied cursor."""


def row(seq: int, epoch: int = EPOCH) -> bytes:
    return HEADER.pack(epoch, seq) + BODY


@dataclass(frozen=True)
class Endpoint:
    backend: str
    host: str
    port: int
    name: str

    def via(self, port: int) -> Endpoint:
        return replace(self, host="127.0.0.1", port=port)


def endpoint(backend: str, *, local: bool = False) -> Endpoint:
    port = {"streamfront": 8765, "redis": 6379, "nats": 4222}[backend]
    return Endpoint(backend, "127.0.0.1" if local else backend, port, "audit_" + uuid4().hex)


class Channel(ABC):
    """Wire operations. Each connection has its own read position."""

    @abstractmethod
    async def head(self) -> int: ...

    @abstractmethod
    async def append(self, data: bytes) -> None: ...

    @abstractmethod
    async def read(self, start: int, count: int) -> list[bytes]: ...

    async def replay(self, cursor: int, head: int) -> AsyncGenerator[bytes]:
        """Yield a contiguous prefix only. Never silently jump to the oldest retained row."""
        if cursor < 0 or head < cursor:
            reason = f"cursor {cursor} outside head {head}"
            raise Gap(reason)
        while cursor < head:
            count = min(head - cursor, PAGE)
            rows = await self.read(cursor + 1, count)
            if not rows or len(rows) > count:
                reason = f"missing or invalid page after {cursor}"
                raise Gap(reason)
            for data in rows:
                cursor += 1
                if len(data) != ROW_SIZE or HEADER.unpack_from(data) != (EPOCH, cursor):
                    reason = f"expected epoch {EPOCH}, sequence {cursor}"
                    raise Gap(reason)
                yield data


@asynccontextmanager
async def connect(target: Endpoint, *, create: bool = False) -> AsyncGenerator[Channel]:
    """Import only the adapter being exercised."""
    if target.backend == "streamfront":
        from .streamfront import session
    elif target.backend == "redis":
        from .redis_streams import session
    else:
        from .jetstream import session
    async with session(target, create=create) as channel:
        yield channel


@dataclass
class Publisher:
    """Single writer. A failed or ambiguous write never advances this test cursor."""

    channel: Channel
    last: int = 0

    async def send(self, seq: int, epoch: int = EPOCH) -> None:
        if epoch != EPOCH or seq != self.last + 1:
            reason = f"invalid publish ({epoch}, {seq}) after {self.last}"
            raise Gap(reason)
        await self.channel.append(row(seq, epoch))
        self.last = seq

    async def through(self, end: int) -> None:
        for seq in range(self.last + 1, end + 1):
            await self.send(seq)
