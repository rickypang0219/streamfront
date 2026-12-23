"""Redis Streams uses an exact length cap and explicit monotonic IDs."""

from __future__ import annotations

from contextlib import asynccontextmanager
from typing import TYPE_CHECKING

from redis.asyncio import Redis
from redis.exceptions import ConnectionError as RedisOffline
from redis.exceptions import TimeoutError as RedisTimeout

from .common import CAPACITY, HEADER, Channel, Gap, Offline

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator

    from .common import Endpoint


class RedisLog(Channel):
    def __init__(self, db: Redis, key: str) -> None:
        self.db = db
        self.key = key

    async def append(self, data: bytes) -> None:
        _, seq = HEADER.unpack_from(data)
        await self.db.xadd(self.key, {"v": data}, id=f"{seq}-0", maxlen=CAPACITY, approximate=False)

    async def head(self) -> int:
        rows = await self.db.xrevrange(self.key, count=1)
        return int(rows[0][0].split(b"-")[0]) if rows else 0

    async def read(self, start: int, count: int) -> list[bytes]:
        rows = await self.db.xrange(self.key, f"{start}-0", f"{start + count - 1}-0", count=count)
        return [fields[b"v"] for _, fields in rows]


@asynccontextmanager
async def session(target: Endpoint, *, create: bool) -> AsyncGenerator[Channel]:
    try:
        async with Redis(host=target.host, port=target.port, socket_timeout=2) as db:
            await db.ping()
            if create and await db.exists(target.name):
                reason = "duplicate lane"
                raise Gap(reason)
            try:
                yield RedisLog(db, target.name)
            finally:
                if create:
                    await db.delete(target.name)
    except (RedisOffline, RedisTimeout) as error:
        raise Offline(str(error)) from error
