"""Compare observable log behavior. See README for the source cases and deviations."""

from __future__ import annotations

import asyncio
from dataclasses import replace
from typing import TYPE_CHECKING

from .common import CAPACITY, EPOCH, HEADER, PAGE, Gap, Publisher, connect, row

if TYPE_CHECKING:
    from .common import Channel, Endpoint


async def verify_suffix(reader: Channel, applied: int, head: int) -> int:
    total = 0
    async for data in reader.replay(applied, head):
        total += 1
        assert data == row(applied + total)
    assert total == head - applied
    return total


async def check_sequence_policy(writer: Publisher) -> None:
    # Producer state belongs to our adapter. No claim that a broker enforces this.
    for seq, epoch in ((6, EPOCH), (1, EPOCH - 1)):
        try:
            await writer.send(seq, epoch)
        except Gap:
            continue
        reason = "accepted invalid baseline"
        raise AssertionError(reason)
    await writer.through(2)
    for seq in (2, 6):
        try:
            await writer.send(seq)
        except Gap:
            continue
        reason = "accepted duplicate or skipped sequence"
        raise AssertionError(reason)
    assert await writer.channel.head() == 2


async def check_eviction(reader: Channel) -> str:
    # Probe native range behavior before checking the stricter application rule.
    try:
        answer = await reader.read(1, PAGE)
    except Gap:
        response = "refused"
    else:
        response = f"first={HEADER.unpack_from(answer[0])[1]}" if answer else "empty"
    try:
        async for _ in reader.replay(0, CAPACITY + 1):
            reason = "exposed a later row before the missing prefix"
            raise AssertionError(reason)
    except Gap:
        return response
    reason = "silent eviction"
    raise AssertionError(reason)


async def probe_native_jump(target: Endpoint) -> str:
    """Bypass Publisher to find out which adapter can prevent a sparse sequence."""
    async with connect(replace(target, name=target.name + "_sparse"), create=True) as native:
        await native.append(row(1))
        try:
            await native.append(row(3))
        except Gap:
            assert await native.head() == 1
            return "rejected"
        assert await native.head() == 3
        try:
            async for _ in native.replay(1, 3):
                reason = "sparse sequence leaked to the consumer"
                raise AssertionError(reason)
        except Gap:
            return "accepted, reader detected gap"
        reason = "reader missed a skipped sequence"
        raise AssertionError(reason)


async def conformance(target: Endpoint) -> dict[str, object]:
    async with (
        asyncio.timeout(180),
        connect(target, create=True) as channel,
        connect(target) as reader,
    ):
        writer = Publisher(channel)
        assert await reader.head() == 0
        assert await verify_suffix(reader, 0, 0) == 0
        await check_sequence_policy(writer)
        await writer.through(10)
        for end in (10, 11):
            await writer.through(end)
            assert [await reader.head() for _ in range(3)] == [end] * 3

        await writer.through(100)
        async with connect(target) as second:
            cursor = await second.head()
            assert cursor == 100
            assert await verify_suffix(second, cursor, cursor) == 0
            await writer.through(200)
            assert await verify_suffix(second, cursor, 200) == 100
        # Closing one reader must leave the publisher and another cursor usable.
        await writer.through(1000)
        assert await reader.head() == 1000
        checked = 0
        for offset in range(1000):
            checked += await verify_suffix(reader, offset, 1000)
        assert checked == 500500

        await writer.through(CAPACITY)
        assert await verify_suffix(reader, 0, CAPACITY) == CAPACITY
        await writer.through(CAPACITY + 1)
        assert await reader.head() == CAPACITY + 1
        native = await check_eviction(reader)
        assert await verify_suffix(reader, 1, CAPACITY + 1) == CAPACITY
        async with connect(target) as late:
            assert await verify_suffix(late, 102, CAPACITY + 1) == CAPACITY - 101
        return {
            "ordered_suffixes": 1000,
            "verified_records": checked,
            "empty_and_tail": "empty",
            "head_reads": "stable",
            "publisher_guard": "duplicate, jump, wrong epoch and invalid baseline rejected",
            "independent_reader": "resumed",
            "tail_only": "101..200",
            "native_before_floor": native,
            "expired_prefix": "gap",
            "native_jump_1_to_3": await probe_native_jump(target),
            "retained_after_1025": "2..1025",
            "overflow": "drop oldest",
        }
