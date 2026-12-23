"""Deterministic failure tests. Run even without Docker or the optional broker clients."""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from typing import TYPE_CHECKING, override
from unittest.mock import patch

import pytest

from .common import EPOCH, PAGE, Channel, Gap, Offline, Publisher, endpoint, row
from .subscriber import Subscriber

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator

    from .common import Endpoint


class ScriptedLog(Channel):
    def __init__(self, rows: list[bytes]) -> None:
        self.rows = rows
        self.reads: list[int] = []

    async def append(self, data: bytes) -> None:
        self.rows.append(data)
        reason = "lost response"
        raise Offline(reason)

    async def head(self) -> int:
        return len(self.rows)

    async def read(self, start: int, count: int) -> list[bytes]:
        self.reads.append(start)
        return self.rows[start - 1 : start - 1 + count]


def test_ambiguous_publish_keeps_cursor() -> None:
    log = ScriptedLog([])
    writer = Publisher(log)
    with pytest.raises(Offline, match="lost response"):
        asyncio.run(writer.send(1))
    assert writer.last == 0
    assert log.rows == [row(1)]


@pytest.mark.parametrize("bad", [row(1), row(3), row(2, EPOCH - 1), b"truncated", b""])
def test_replay_stops_before_bad_row(bad: bytes) -> None:
    applied: list[bytes] = []

    async def replay() -> None:
        log = ScriptedLog([row(1), bad, row(3)])
        async for value in log.replay(0, 3):
            applied.append(value)

    with pytest.raises(Gap, match="sequence 2"):
        asyncio.run(replay())
    assert applied == [row(1)]


def test_no_row_at_known_head_is_a_gap() -> None:
    async def replay() -> None:
        log = ScriptedLog([])
        await anext(log.replay(0, 1))

    with pytest.raises(Gap, match="invalid page"):
        asyncio.run(replay())


def test_resume_after_page_break_and_stop_on_sink_failure() -> None:
    class BrokenPage(ScriptedLog):
        @override
        async def read(self, start: int, count: int) -> list[bytes]:
            if start > PAGE:
                reason = "socket closed"
                raise Offline(reason)
            return await super().read(start, count)

    rows = [row(seq) for seq in range(1, PAGE + 4)]
    recovered = ScriptedLog(rows)
    sessions = iter([BrokenPage(rows), recovered])
    receiver = Subscriber()
    seen = []

    @asynccontextmanager
    async def connect(_: Endpoint) -> AsyncGenerator[Channel]:
        yield next(sessions)

    def apply(value: bytes) -> None:
        seen.append(value)
        if value == rows[-1]:
            reason = "DB acknowledgement lost"
            raise OSError(reason)

    with (
        patch("audit.subscriber.connect", connect),
        pytest.raises(Gap, match="unknown sink outcome"),
    ):
        asyncio.run(receiver.follow(endpoint("streamfront"), apply, budget=1))
    assert seen == rows
    assert recovered.reads == [PAGE + 1]
    assert receiver.cursor == PAGE + 2
    assert (receiver.connections, receiver.failures) == (2, 1)
