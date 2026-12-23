"""Serial closed-loop latency, publisher saturation and paged catch-up."""

from __future__ import annotations

import asyncio
import math
import time
from contextlib import AsyncExitStack, asynccontextmanager
from dataclasses import replace
from typing import TYPE_CHECKING

from .common import CAPACITY, Publisher, connect, row
from .conformance import verify_suffix

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator

    from .common import Channel, Endpoint


@asynccontextmanager
async def filled(target: Endpoint, lanes: int = 50) -> AsyncGenerator[dict[str, int]]:
    """Keep each publisher connected until the external RSS sample finishes."""
    async with AsyncExitStack() as stack:
        writers = []
        for lane in range(lanes):
            scope = replace(target, name=f"{target.name}_{lane}")
            sender = await stack.enter_async_context(connect(scope, create=True))
            writers.append(Publisher(sender))
        await asyncio.gather(*(writer.through(CAPACITY) for writer in writers))
        for writer in writers:
            assert await writer.channel.head() == CAPACITY
        yield {"lanes": lanes, "rows": lanes * CAPACITY, "bytes": lanes * CAPACITY * len(row(1))}


def percentile(samples: list[int], fraction: float) -> float:
    return round(sorted(samples)[math.ceil(fraction * len(samples)) - 1] / 1000, 2)


async def live(target: Endpoint, lanes: int, samples: int) -> dict[str, float]:
    """Serial publisher ACK + one consumer read by known sequence. No active polling."""
    async with AsyncExitStack() as stack:
        pairs: list[tuple[Publisher, Channel]] = []
        for lane in range(lanes):
            scope = replace(target, name=f"{target.name}_{lane}")
            sender = await stack.enter_async_context(connect(scope, create=True))
            reader = await stack.enter_async_context(connect(scope))
            pairs.append((Publisher(sender), reader))
        times = []
        for index in range(lanes * 2 + samples):
            writer, reader = pairs[index % lanes]
            seq = writer.last + 1
            start = time.perf_counter_ns()
            await writer.send(seq)
            rows = await reader.read(seq, 1)
            elapsed = time.perf_counter_ns() - start
            assert rows == [row(seq)]
            if index >= lanes * 2:
                times.append(elapsed)
        return {
            "lanes": lanes,
            "samples": samples,
            "p50_us": percentile(times, 0.50),
            "p99_us": percentile(times, 0.99),
            "max_us": round(max(times) / 1000, 2),
        }


async def throughput(target: Endpoint, samples: int) -> dict[str, float]:
    async with connect(target, create=True) as sender, connect(target) as reader:
        writer = Publisher(sender)
        await writer.through(100)
        start = time.perf_counter()
        await writer.through(100 + samples)
        elapsed = time.perf_counter() - start
        assert await reader.head() == writer.last
        count = min(CAPACITY, writer.last)
        start = time.perf_counter()
        await verify_suffix(reader, writer.last - count, writer.last)
        replay = time.perf_counter() - start
        return {
            "publish_ack_per_s": round(samples / elapsed, 1),
            "replay_rows": count,
            "replay_ms": round(replay * 1000, 3),
            "replay_per_s": round(count / replay, 1),
        }
