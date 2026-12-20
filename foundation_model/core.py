"""Pure reliable network stream communication core types and synchronous state machine."""

import time
from bisect import bisect_left, bisect_right
from collections import deque
from dataclasses import dataclass
from enum import Enum, IntEnum, auto
from typing import Protocol, runtime_checkable

from .model import Err, InvalidSequenceError, Ok, Option, Result, Some


@dataclass(frozen=True, slots=True)
class TopicKey:
    origin: str
    exchange: str
    symbol: str
    kind: str


@dataclass(frozen=True, slots=True)
class EventId:
    epoch: int
    topic: TopicKey
    seqnum: int


@dataclass(frozen=True, slots=True)
class StreamEvent[P]:
    id: EventId
    ts_ns: int
    payload: P


@dataclass(frozen=True, slots=True)
class Heartbeat:
    epoch: int
    topic: TopicKey
    latest_seqnum: int
    ts_ns: int


@dataclass(frozen=True, slots=True)
class FetchRange:
    epoch: int
    topic: TopicKey
    start: int
    end: int


@dataclass(frozen=True, slots=True)
class FetchReply[P]:
    request: FetchRange
    events: tuple[StreamEvent[P], ...]


class GapReason(Enum):
    EVICTED = auto()
    EPOCH_MISMATCH = auto()
    NON_MONOTONE_TIME = auto()
    INVALID_REPLY = auto()
    CURSOR_AHEAD = auto()
    EPOCH_ROLLOVER = auto()


@dataclass(frozen=True, slots=True)
class StreamGap:
    epoch: int
    topic: TopicKey
    first_missing: int
    reason: GapReason


class Policy(Enum):
    LATEST_ONLY = auto()
    UNORDERED = auto()
    ORDERED = auto()


class EmissionMode(Enum):
    LIVE = auto()
    REPLAY_HISTORICAL = auto()
    REPLAY_FRONTIER = auto()


class StreamHealth(IntEnum):
    FAULTED = 0
    OFFLINE = 1
    SYNCING = 2
    HEALTHY = 3

    def meet(self, other: "StreamHealth") -> "StreamHealth":
        return StreamHealth(min(self, other))


@dataclass(frozen=True, slots=True)
class Envelope[P]:
    event: StreamEvent[P]
    mode: EmissionMode


@dataclass(frozen=True, slots=True)
class SyncAck:
    epoch: int
    topic: TopicKey
    verified_up_to: int
    verified_at_ns: int


type StreamAction = Result[Option[FetchRange], StreamGap]


@dataclass(frozen=True, slots=True)
class ClientStep[P]:
    action: StreamAction
    emitted: tuple[Envelope[P], ...]


type ClientInput[P] = StreamEvent[P] | Heartbeat | FetchReply[P]


class InvalidCapacityError(ValueError):
    def __init__(self, name: str, value: int) -> None:
        super().__init__(f"{name} must be positive, got {value}")


class TopicMismatchError(ValueError):
    def __init__(self, expected: TopicKey, actual: TopicKey) -> None:
        super().__init__(f"expected topic {expected}, got {actual}")


class InvalidIntervalError(ValueError):
    def __init__(self, start: int, end: int) -> None:
        super().__init__(f"invalid closed interval [{start}, {end}]")


class EpochMismatchError(ValueError):
    def __init__(self, expected: int, actual: int) -> None:
        super().__init__(f"expected epoch {expected}, got {actual}")


def _validate_interval(start: int, end: int) -> None:
    if start > end:
        raise InvalidIntervalError(start, end)


class IntervalSet:
    """Sorted, disjoint, coalesced closed integer intervals."""

    def __init__(self) -> None:
        self._intervals: list[tuple[int, int]] = []

    @property
    def is_empty(self) -> bool:
        return not self._intervals

    @property
    def intervals(self) -> tuple[tuple[int, int], ...]:
        return tuple(self._intervals)

    def first(self) -> tuple[int, int] | None:
        return self._intervals[0] if self._intervals else None

    def contains(self, point: int) -> bool:
        idx = bisect_right(self._intervals, (point, point))
        if idx > 0 and self._intervals[idx - 1][0] <= point <= self._intervals[idx - 1][1]:
            return True
        if idx < len(self._intervals):
            return self._intervals[idx][0] <= point <= self._intervals[idx][1]
        return False

    def insert(self, start: int, end: int) -> None:
        _validate_interval(start, end)
        if not self._intervals:
            self._intervals.append((start, end))
            return
        last_start, last_end = self._intervals[-1]
        if start > last_end + 1:
            self._intervals.append((start, end))
            return
        if start >= last_start:
            self._intervals[-1] = (last_start, max(last_end, end))
            return
        self._insert_middle(start, end)

    def _insert_middle(self, start: int, end: int) -> None:
        lo = bisect_left(self._intervals, (start, start))
        if lo > 0 and self._intervals[lo - 1][1] + 1 >= start:
            lo -= 1
        hi = lo
        new_start, new_end = start, end
        n = len(self._intervals)
        while hi < n and self._intervals[hi][0] <= new_end + 1:
            iv_start, iv_end = self._intervals[hi]
            new_start = min(new_start, iv_start)
            new_end = max(new_end, iv_end)
            hi += 1
        self._intervals[lo:hi] = [(new_start, new_end)]

    def remove(self, start: int, end: int) -> None:
        _validate_interval(start, end)
        if not self._intervals:
            return
        lo = bisect_left(self._intervals, (start, start))
        if lo > 0 and self._intervals[lo - 1][1] >= start:
            lo -= 1
        hi = lo
        replacements: list[tuple[int, int]] = []
        n = len(self._intervals)
        while hi < n and self._intervals[hi][0] <= end:
            iv_start, iv_end = self._intervals[hi]
            if iv_start < start:
                replacements.append((iv_start, start - 1))
            if iv_end > end:
                replacements.append((end + 1, iv_end))
            hi += 1
        if hi > lo:
            self._intervals[lo:hi] = replacements

    def first_intersection(self, start: int, end: int) -> tuple[int, int] | None:
        _validate_interval(start, end)
        if not self._intervals:
            return None
        idx = bisect_left(self._intervals, (start, start))
        if idx > 0 and self._intervals[idx - 1][1] >= start:
            idx -= 1
        if idx < len(self._intervals) and self._intervals[idx][0] <= end:
            iv_start, iv_end = self._intervals[idx]
            return (max(iv_start, start), min(iv_end, end))
        return None

    def uncovered_within(self, start: int, end: int) -> tuple[tuple[int, int], ...]:
        _validate_interval(start, end)
        if not self._intervals:
            return ((start, end),)
        idx = bisect_left(self._intervals, (start, start))
        if idx > 0 and self._intervals[idx - 1][1] >= start:
            idx -= 1
        gaps: list[tuple[int, int]] = []
        cursor = start
        n = len(self._intervals)
        while idx < n and cursor <= end:
            iv_start, iv_end = self._intervals[idx]
            if iv_start > end:
                break
            if iv_start > cursor:
                gaps.append((cursor, min(end, iv_start - 1)))
            cursor = max(cursor, iv_end + 1)
            idx += 1
        if cursor <= end:
            gaps.append((cursor, end))
        return tuple(gaps)


class BoundedPagedLog[E]:
    """Bounded contiguous log with O(1) front-page eviction."""

    def __init__(self, page_size: int = 256, max_pages: int = 64) -> None:
        if page_size <= 0:
            raise InvalidCapacityError("page_size", page_size)
        if max_pages <= 0:
            raise InvalidCapacityError("max_pages", max_pages)
        self._page_size = page_size
        self._max_pages = max_pages
        self._pages: deque[list[E]] = deque()
        self._first = 0
        self._last = 0

    @property
    def first(self) -> int:
        return self._first

    @property
    def last(self) -> int:
        return self._last

    def __len__(self) -> int:
        if not self._pages:
            return 0
        return self._last - self._first + 1

    def append(self, seqnum: int, item: E) -> None:
        if seqnum <= 0 or (self._last and seqnum != self._last + 1):
            raise InvalidSequenceError(self._last, seqnum)
        if not self._pages:
            self._first = seqnum
        if not self._pages or len(self._pages[-1]) == self._page_size:
            if len(self._pages) == self._max_pages:
                evicted = self._pages.popleft()
                self._first += len(evicted)
            self._pages.append([])
        self._pages[-1].append(item)
        self._last = seqnum

    def get(self, seqnum: int) -> E:
        if not self._pages or not self._first <= seqnum <= self._last:
            raise IndexError(seqnum)
        page, slot = divmod(seqnum - self._first, self._page_size)
        return self._pages[page][slot]

    def slice_available(self, start: int, end: int) -> tuple[E, ...]:
        if end < start or not self._pages or end < self._first or start > self._last:
            return ()
        lo = max(start, self._first)
        hi = min(end, self._last)
        return tuple(self.get(seq) for seq in range(lo, hi + 1))


class WarmStore[P](Protocol):
    def read_range(self, request: FetchRange) -> tuple[StreamEvent[P], ...]: ...

    def coverage(self, epoch: int, topic: TopicKey) -> IntervalSet: ...

    def reclaim_verified(self, ack: SyncAck) -> int: ...


@runtime_checkable
class PersistedHead(Protocol):
    def latest_seqnum(self, epoch: int, topic: TopicKey) -> int: ...


def fresh_epoch() -> int:
    """Return a new epoch (nanoseconds since the UNIX epoch) for a collector process start.

    Use it at every collector start unless the publish path persists before fan-out:
    a same-epoch restart would otherwise reuse seqnums of rows sent live but never persisted.
    """
    return time.time_ns()


class ServerNode[P]:
    """Two-tier server node with bounded RAM cache and optional WarmStore fallback."""

    def __init__(
        self,
        epoch: int,
        topic: TopicKey,
        *,
        page_size: int = 256,
        max_pages: int = 64,
        warm_store: WarmStore[P] | None = None,
    ) -> None:
        self.epoch = epoch
        self.topic = topic
        self.cache: BoundedPagedLog[StreamEvent[P]] = BoundedPagedLog(page_size, max_pages)
        self.warm_store = warm_store
        self._highest_published = (
            warm_store.latest_seqnum(epoch, topic) if isinstance(warm_store, PersistedHead) else 0
        )
        self._warm_fetches = 0

    @property
    def latest_seqnum(self) -> int:
        return self._highest_published

    @property
    def warm_fetches(self) -> int:
        return self._warm_fetches

    def publish(self, ts_ns: int, payload: P) -> StreamEvent[P]:
        seq = self._highest_published + 1
        event = StreamEvent(EventId(self.epoch, self.topic, seq), ts_ns, payload)
        self.cache.append(seq, event)
        self._highest_published = seq
        return event

    def ingest_forwarded(self, event: StreamEvent[P]) -> StreamEvent[P]:
        if event.id.topic != self.topic:
            raise TopicMismatchError(self.topic, event.id.topic)
        if event.id.epoch != self.epoch:
            raise EpochMismatchError(self.epoch, event.id.epoch)
        if self.cache.last and event.id.seqnum <= self.cache.last:
            return event
        self.cache.append(event.id.seqnum, event)
        self._highest_published = max(self._highest_published, event.id.seqnum)
        return event

    def heartbeat(self, ts_ns: int) -> Heartbeat:
        return Heartbeat(self.epoch, self.topic, self._highest_published, ts_ns)

    def fetch(self, request: FetchRange) -> FetchReply[P]:
        if request.topic != self.topic:
            raise TopicMismatchError(self.topic, request.topic)
        if request.epoch != self.epoch or request.end < request.start:
            return FetchReply(request, ())
        ram_events = self.cache.slice_available(request.start, request.end)
        ram_start = self.cache.first or self._highest_published + 1
        if self.warm_store is None or request.start >= ram_start:
            return FetchReply(request, ram_events)
        warm_end = min(request.end, ram_start - 1)
        warm_req = FetchRange(request.epoch, request.topic, request.start, warm_end)
        self._warm_fetches += 1
        warm_events = self.warm_store.read_range(warm_req)
        return FetchReply(request, (*warm_events, *ram_events))


class TopicClient[P]:
    """Synchronous 3-policy stream sync gate."""

    def __init__(
        self,
        topic: TopicKey,
        policy: Policy = Policy.ORDERED,
        *,
        epoch: int | None = None,
        last_applied_seq: int = 0,
        last_applied_ts_ns: int = 0,
        enforce_monotone_time: bool = True,
    ) -> None:
        self._topic = topic
        self._policy = policy
        self._epoch = epoch
        self._last_seq = last_applied_seq
        self._last_ts_ns = last_applied_ts_ns
        self._enforce_monotone_time = enforce_monotone_time
        self._pending: deque[StreamEvent[P]] = deque()
        self._outstanding: FetchRange | None = None
        self._replay_end = 0
        self._observed_head = self._last_seq
        self._gap: StreamGap | None = None

    @property
    def topic(self) -> TopicKey:
        return self._topic

    @property
    def policy(self) -> Policy:
        return self._policy

    @property
    def last_seq(self) -> int:
        return self._last_seq

    @property
    def gap(self) -> StreamGap | None:
        return self._gap

    @property
    def pending(self) -> tuple[StreamEvent[P], ...]:
        return tuple(self._pending)

    def step(self, item: ClientInput[P]) -> ClientStep[P]:
        match item:
            case StreamEvent():
                return self._on_event(item)
            case Heartbeat():
                return self._on_heartbeat(item)
            case FetchReply():
                return self._on_fetch_reply(item)

    def _check_epoch(self, epoch: int, first_missing: int) -> StreamGap | None:
        if self._epoch is None:
            self._epoch = epoch
            return None
        if epoch != self._epoch:
            self._gap = StreamGap(epoch, self._topic, first_missing, GapReason.EPOCH_MISMATCH)
            return self._gap
        return None

    def _on_event(self, event: StreamEvent[P]) -> ClientStep[P]:
        if event.id.topic != self._topic:
            raise TopicMismatchError(self._topic, event.id.topic)
        if self._gap is not None:
            return ClientStep(Err(self._gap), ())
        if gap := self._check_epoch(event.id.epoch, self._last_seq + 1):
            return ClientStep(Err(gap), ())
        if self._policy is Policy.UNORDERED:
            self._last_seq = max(self._last_seq, event.id.seqnum)
            return ClientStep(Ok(None), (Envelope(event, EmissionMode.LIVE),))
        if event.id.seqnum <= self._last_seq:
            return ClientStep(Ok(None), ())
        if self._policy is Policy.LATEST_ONLY:
            return self._apply_latest_only(event)
        self._observed_head = max(self._observed_head, event.id.seqnum)
        self._buffer_event(event)
        if self._outstanding is not None:
            if event.id.seqnum > self._outstanding.end or self._first_missing_in_range(
                self._outstanding
            ):
                return ClientStep(Ok(None), ())
            self._replay_end = self._outstanding.end
            self._outstanding = None
        return self._drain()

    def _apply_latest_only(self, event: StreamEvent[P]) -> ClientStep[P]:
        if self._enforce_monotone_time and event.ts_ns < self._last_ts_ns:
            epoch = self._epoch if self._epoch is not None else event.id.epoch
            self._gap = StreamGap(epoch, self._topic, event.id.seqnum, GapReason.NON_MONOTONE_TIME)
            return ClientStep(Err(self._gap), ())
        self._last_seq = event.id.seqnum
        self._last_ts_ns = event.ts_ns
        return ClientStep(Ok(None), (Envelope(event, EmissionMode.LIVE),))

    def _on_heartbeat(self, hb: Heartbeat) -> ClientStep[P]:
        if hb.topic != self._topic:
            raise TopicMismatchError(self._topic, hb.topic)
        if self._gap is not None:
            return ClientStep(Err(self._gap), ())
        if gap := self._check_epoch(hb.epoch, self._last_seq + 1):
            return ClientStep(Err(gap), ())
        if self._policy is Policy.ORDERED:
            self._observed_head = max(self._observed_head, hb.latest_seqnum)
        if (
            self._policy is Policy.ORDERED
            and self._outstanding is None
            and self._last_seq > 0
            and hb.latest_seqnum > self._last_seq
        ):
            req = FetchRange(hb.epoch, self._topic, self._last_seq + 1, hb.latest_seqnum)
            self._outstanding = req
            return ClientStep(Ok(Some(req)), ())
        return ClientStep(Ok(None), ())

    def _on_fetch_reply(self, reply: FetchReply[P]) -> ClientStep[P]:
        if self._gap is not None:
            return ClientStep(Err(self._gap), ())
        req = reply.request
        if self._outstanding != req:
            return ClientStep(Ok(None), ())
        for event in reply.events:
            if event.id.epoch != req.epoch:
                self._gap = StreamGap(req.epoch, self._topic, req.start, GapReason.EPOCH_MISMATCH)
                return ClientStep(Err(self._gap), ())
            if event.id.topic != req.topic or not req.start <= event.id.seqnum <= req.end:
                self._gap = StreamGap(req.epoch, self._topic, req.start, GapReason.INVALID_REPLY)
                return ClientStep(Err(self._gap), ())
        for event in reversed(reply.events):
            self._buffer_event(event)
        if missing := self._first_missing_in_range(req):
            self._gap = StreamGap(req.epoch, self._topic, missing, GapReason.EVICTED)
            return ClientStep(Err(self._gap), ())
        self._outstanding = None
        self._replay_end = max(self._replay_end, req.end)
        return self._drain()

    def _first_missing_in_range(self, req: FetchRange) -> int | None:
        expected = req.start
        for event in self._pending:
            seq = event.id.seqnum
            if seq < req.start:
                continue
            if seq > expected:
                return expected
            if seq == expected:
                expected += 1
            if expected > req.end:
                return None
        return expected if expected <= req.end else None

    def _buffer_event(self, event: StreamEvent[P]) -> None:
        queue = self._pending
        seq = event.id.seqnum
        if not queue or seq > queue[-1].id.seqnum:
            queue.append(event)
            return
        if seq < queue[0].id.seqnum:
            queue.appendleft(event)
            return
        idx = bisect_left(queue, seq, key=lambda row: row.id.seqnum)
        if queue[idx].id.seqnum != seq:
            queue.insert(idx, event)

    def _drain(self) -> ClientStep[P]:
        emitted: list[Envelope[P]] = []
        epoch = self._epoch if self._epoch is not None else 0
        while self._pending:
            event = self._pending[0]
            expected = self._last_seq + 1 if self._last_seq else event.id.seqnum
            if event.id.seqnum > expected:
                req = FetchRange(epoch, self._topic, expected, event.id.seqnum - 1)
                self._outstanding = req
                return ClientStep(Ok(Some(req)), tuple(emitted))
            if self._enforce_monotone_time and event.ts_ns < self._last_ts_ns:
                self._gap = StreamGap(
                    epoch, self._topic, event.id.seqnum, GapReason.NON_MONOTONE_TIME
                )
                return ClientStep(Err(self._gap), tuple(emitted))
            mode = self._classify_mode(event.id.seqnum)
            emitted.append(Envelope(event, mode))
            self._last_seq = event.id.seqnum
            self._last_ts_ns = event.ts_ns
            _ = self._pending.popleft()
        if self._last_seq < self._observed_head:
            req = FetchRange(epoch, self._topic, self._last_seq + 1, self._observed_head)
            self._outstanding = req
            return ClientStep(Ok(Some(req)), tuple(emitted))
        self._replay_end = 0
        return ClientStep(Ok(None), tuple(emitted))

    def _classify_mode(self, seqnum: int) -> EmissionMode:
        if self._replay_end <= 0:
            return EmissionMode.LIVE
        if seqnum <= self._replay_end or seqnum < self._observed_head:
            return EmissionMode.REPLAY_HISTORICAL
        return EmissionMode.REPLAY_FRONTIER
