"""RAM-only WAN service. No warm-store handle, callbacks or unbounded request queue."""

from collections import deque
from dataclasses import dataclass
from enum import Enum, auto

from ..core import FetchRange, TopicKey
from .delivery import Frame

_SECOND = 1_000_000_000


class Result(Enum):
    DEFER = auto()
    CHECKPOINT = auto()
    REJECT = auto()


@dataclass(frozen=True, slots=True)
class Window:
    rows: int
    max_gap: int
    max_chunk: int
    max_frame_bytes: int

    def __post_init__(self) -> None:
        if min(self.rows, self.max_gap, self.max_chunk, self.max_frame_bytes) < 1:
            message = "window limits must be positive"
            raise ValueError(message)


class Bucket:
    """Integer byte-nanoseconds. All clients of a link share the same two buckets."""

    def __init__(self, bytes_per_second: int, burst_bytes: int) -> None:
        if min(bytes_per_second, burst_bytes) <= 0:
            message = "rate and burst must be positive"
            raise ValueError(message)
        self.rate = bytes_per_second
        self.burst = burst_bytes
        self._credit = burst_bytes * _SECOND
        self._last = 0
        self.charged = 0

    def take(self, size: int, now_ns: int) -> bool:
        if now_ns < self._last or size <= 0:
            return False
        elapsed = now_ns - self._last
        self._last = now_ns
        self._credit = min(self.burst * _SECOND, self._credit + elapsed * self.rate)
        if size * _SECOND > self._credit:
            return False
        self._credit -= size * _SECOND
        self.charged += size
        return True


@dataclass(slots=True)
class LinkBudget:
    live: Bucket
    repair: Bucket

    def __post_init__(self) -> None:
        if self.live is self.repair:
            message = "live and repair need separate reservations"
            raise ValueError(message)


class RamGateway[P]:
    """One topic's bounded replay window. Charge a conservative wire size per row."""

    def __init__(self, topic: TopicKey, epoch: int, limits: Window) -> None:
        self.topic = topic
        self.epoch = epoch
        self.limits = limits
        self._rows: deque[tuple[Frame[P], int]] = deque(maxlen=limits.rows)
        self._known = 0

    def reset(self, epoch: int) -> bool:
        if epoch <= self.epoch:
            return False
        self.epoch = epoch
        self._known = 0
        self._rows.clear()
        return True

    def append(self, frame: Frame[P], wire_bytes: int) -> bool:
        key = frame.event.id
        if key.epoch != self.epoch or key.topic != self.topic:
            return False
        if not 0 < wire_bytes <= self.limits.max_frame_bytes:
            return False
        if self._rows and key.seqnum != self._rows[-1][0].event.id.seqnum + 1:
            return False
        self._known = max(self._known, frame.head)
        self._rows.append((frame, wire_bytes))
        return True

    def live(self, link: LinkBudget, now_ns: int, *, wanted: bool) -> Frame[P] | None:
        if not self._rows or not wanted:
            return None
        frame, size = self._rows[-1]
        if not link.live.take(size, now_ns):
            return None
        return frame.forward(self._known, valid=True)

    def fetch(
        self, request: FetchRange, link: LinkBudget, now_ns: int
    ) -> tuple[Frame[P], ...] | Result:
        if request.epoch != self.epoch or request.topic != self.topic:
            return Result.REJECT
        count = request.end - request.start + 1
        if request.start < 1 or not 1 <= count <= self.limits.max_chunk:
            return Result.REJECT
        if not self._rows:
            return Result.CHECKPOINT
        first = self._rows[0][0].event.id.seqnum
        last = self._rows[-1][0].event.id.seqnum
        if request.start < first or last - request.start > self.limits.max_gap:
            return Result.CHECKPOINT
        if request.end > last:
            return Result.DEFER
        offset = request.start - first
        size = sum(self._rows[i][1] for i in range(offset, offset + count))
        if size > link.repair.burst:
            return Result.CHECKPOINT
        if not link.repair.take(size, now_ns):
            return Result.DEFER
        return tuple(
            self._rows[i][0].forward(self._known, valid=True) for i in range(offset, offset + count)
        )
