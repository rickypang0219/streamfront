"""Cut the subscriber socket, refuse reconnects, keep the upstream and witness running."""

from __future__ import annotations

import asyncio
import time
from typing import TYPE_CHECKING

from .common import Gap, Publisher, connect, row
from .subscriber import Subscriber

if TYPE_CHECKING:
    from .common import Endpoint


class Cut:
    """Loopback-only TCP proxy. Closing the listener makes every new dial fail."""

    def __init__(self, upstream: Endpoint) -> None:
        self.upstream = upstream
        self.server: asyncio.Server | None = None
        self.port = 0
        self.clients: set[asyncio.StreamWriter] = set()

    async def open(self) -> Endpoint:
        self.server = await asyncio.start_server(self._bridge, "127.0.0.1", self.port)
        self.port = self.server.sockets[0].getsockname()[1]
        return self.upstream.via(self.port)

    async def close(self) -> int:
        if self.server is None:
            return 0
        self.server.close()
        count = len(self.clients)
        for socket in tuple(self.clients):
            socket.transport.abort()
        await self.server.wait_closed()
        self.server = None
        return count

    @staticmethod
    async def _copy(src: asyncio.StreamReader, dst: asyncio.StreamWriter) -> None:
        try:
            while block := await src.read(65536):
                dst.write(block)
                await dst.drain()
        except OSError:
            return
        finally:
            dst.close()

    async def _bridge(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        self.clients.add(writer)
        try:
            remote, sender = await asyncio.open_connection(self.upstream.host, self.upstream.port)
            await asyncio.gather(self._copy(reader, sender), self._copy(remote, writer))
        finally:
            self.clients.discard(writer)
            writer.close()


async def wait_until(subscriber: Subscriber, count: int, task: asyncio.Task[None]) -> None:
    while subscriber.cursor < count:
        if task.done():
            await task
            reason = "subscriber stopped unexpectedly"
            raise AssertionError(reason)
        await asyncio.sleep(0.001)


async def smoke(
    target: Endpoint, seconds: float = 5, budget: float = 15, *, expect_timeout: bool = False
) -> dict[str, int | float | str]:
    proxy = Cut(target)
    observed: list[bytes] = []
    subscriber = Subscriber()
    async with (
        asyncio.timeout(seconds + budget + 12),
        connect(target, create=True) as upstream,
        connect(target) as witness,
    ):
        publisher = Publisher(upstream)
        await publisher.through(102)
        task = asyncio.create_task(
            subscriber.follow(await proxy.open(), observed.append, budget=budget)
        )
        try:
            await wait_until(subscriber, 102, task)
            cut_clients = await proxy.close()
            assert cut_clients == 1
            start = time.monotonic()
            count = max(1, round(seconds * 2))
            for index in range(count):
                seq = 103 + index
                await publisher.send(seq)
                assert await witness.read(seq, 1) == [row(seq)]
                await asyncio.sleep(
                    max(0, start + (index + 1) * seconds / count - time.monotonic())
                )
            assert subscriber.cursor == 102
            cut_duration = time.monotonic() - start
            assert cut_duration >= seconds
            await proxy.open()
            restored = time.monotonic()
            if expect_timeout:
                try:
                    await task
                except Gap as error:
                    assert str(error) == "deadline after 102" and subscriber.cursor == 102
                    return {"status": str(error), "failures": subscriber.failures}
                reason = "expected a visible deadline gap"
                raise AssertionError(reason)
            await wait_until(subscriber, publisher.last, task)
            catchup_ms = (time.monotonic() - restored) * 1000
            await publisher.send(publisher.last + 1)
            await wait_until(subscriber, publisher.last, task)
            assert not task.done()
            assert subscriber.connections >= 2 and subscriber.failures > 0
            assert observed == [row(seq) for seq in range(1, publisher.last + 1)]
            return {
                "status": "recovered",
                "disconnected_s": round(cut_duration, 4),
                "last_applied_before_cut": 102,
                "witness_during_cut": count,
                "replayed": count,
                "after_live_resumed": subscriber.cursor,
                "reconnect_and_catchup_ms": round(catchup_ms, 3),
                "failures": subscriber.failures,
                "connections": subscriber.connections,
                "missing": 0,
                "duplicates": 0,
                "out_of_order": 0,
            }
        finally:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
            await proxy.close()
