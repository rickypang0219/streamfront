"""Resume a single retained lane from the last successfully applied sequence."""

from __future__ import annotations

import asyncio
import time
from dataclasses import dataclass
from typing import TYPE_CHECKING

from .common import Gap, Offline, connect

if TYPE_CHECKING:
    from collections.abc import Callable

    from .common import Endpoint


@dataclass
class Subscriber:
    cursor: int = 0
    failures: int = 0
    connections: int = 0
    delay: float = 0.05

    async def follow(
        self,
        target: Endpoint,
        apply: Callable[[bytes], None],
        *,
        budget: float,
    ) -> None:
        """Fail closed on missing history. Retry only transport failures within one deadline."""
        deadline: float | None = None
        while True:
            if deadline is not None and time.monotonic() >= deadline:
                reason = f"deadline after {self.cursor}"
                raise Gap(reason)
            try:
                async with asyncio.timeout_at(deadline) as timer:
                    async with connect(target) as reader:
                        self.connections += 1
                        while True:
                            async with asyncio.timeout(2):
                                head = await reader.head()
                                async for data in reader.replay(self.cursor, head):
                                    try:
                                        apply(data)
                                    except OSError as exc:
                                        reason = f"unknown sink outcome after {self.cursor}"
                                        raise Gap(reason) from exc
                                    self.cursor += 1
                            if deadline is not None:
                                deadline = None
                                self.delay = 0.05
                                timer.reschedule(None)
                            await asyncio.sleep(0.01)
            except (Offline, OSError) as error:
                self.failures += 1
                now = time.monotonic()
                if deadline is None:
                    deadline = now + budget
                if now >= deadline:
                    reason = f"deadline after {self.cursor}"
                    raise Gap(reason) from error
                await asyncio.sleep(min(deadline - now, self.delay))
                self.delay = min(self.delay * 2, 0.5)
