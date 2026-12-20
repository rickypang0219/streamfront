"""Serial client callbacks. The caller sends Fetch commands outside receive()."""

from bisect import bisect_left
from collections import deque
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from enum import Enum, auto


@dataclass(frozen=True, slots=True)
class Event:
    seqnum: int
    price: int


@dataclass(frozen=True, slots=True)
class Fetch:
    start: int
    end: int  # Inclusive.


@dataclass(frozen=True, slots=True)
class FetchResponse:
    request: Fetch
    events: tuple[Event, ...]


@dataclass(frozen=True, slots=True)
class Gap:
    first_missing: int


class State(Enum):
    INIT = auto()
    LIVE = auto()
    FROZEN = auto()
    REPLAYING = auto()
    GAP = auto()


@dataclass(frozen=True, slots=True)
class Some[T]:
    value: T


@dataclass(frozen=True, slots=True)
class Ok[T]:
    value: T


@dataclass(frozen=True, slots=True)
class Err[E]:
    error: E


type Option[T] = Some[T] | None
type Result[T, E] = Ok[T] | Err[E]
type Action = Result[Option[Fetch], Gap]


class InvalidPageSizeError(ValueError):
    def __init__(self, size: int) -> None:
        super().__init__(f"page_size must be positive, got {size}")


class InvalidSequenceError(ValueError):
    def __init__(self, last: int, received: int) -> None:
        expected = str(last + 1) if last else "a positive baseline"
        super().__init__(f"expected {expected}, got sequence {received}")


class PagedLog:
    """Append contiguous events and retrieve them by their original sequence."""

    def __init__(self, page_size: int = 256) -> None:
        if page_size <= 0:
            raise InvalidPageSizeError(page_size)
        self._size = page_size
        self._pages: list[list[Event]] = []
        self._first = 0

    @property
    def last(self) -> int:
        return self._pages[-1][-1].seqnum if self._pages else 0

    def append(self, event: Event) -> None:
        if event.seqnum <= 0 or (self.last and event.seqnum != self.last + 1):
            raise InvalidSequenceError(self.last, event.seqnum)
        if not self._pages:
            self._first = event.seqnum
        if not self._pages or len(self._pages[-1]) == self._size:
            self._pages.append([])
        self._pages[-1].append(event)

    def get(self, seqnum: int) -> Event:
        if not self._first <= seqnum <= self.last or not self._pages:
            raise IndexError(seqnum)
        page, slot = divmod(seqnum - self._first, self._size)
        return self._pages[page][slot]

    def __iter__(self) -> Iterator[Event]:
        for page in self._pages:
            yield from page


class Server:
    def __init__(self, page_size: int = 256) -> None:
        self.cache = PagedLog(page_size)

    def publish(self, price: int) -> Event:
        event = Event(self.cache.last + 1, price)
        self.cache.append(event)
        return event

    def fetch(self, request: Fetch) -> FetchResponse:
        end = min(request.end, self.cache.last)
        events = tuple(self.cache.get(n) for n in range(request.start, end + 1))
        return FetchResponse(request, events)


class Client:
    """Freeze apply while still accepting live events. One outstanding fetch."""

    def __init__(
        self,
        apply: Callable[[Event], None],
        page_size: int = 256,
        *,
        evaluate_signal: Callable[[Event], None] | None = None,
    ) -> None:
        self._update_state = apply
        self._evaluate_signal = evaluate_signal
        self.history = PagedLog(page_size)
        self._pending: deque[Event] = deque()
        self._phase: State | Fetch | Gap = State.INIT

    @property
    def state(self) -> State:
        match self._phase:
            case Fetch():
                return State.FROZEN
            case Gap():
                return State.GAP
            case State() as phase:
                return phase

    @property
    def pending(self) -> tuple[Event, ...]:
        return tuple(self._pending)

    def receive(self, event: Event) -> Action:
        if event.seqnum <= self.history.last:
            return Ok(None)
        self._buffer(event)
        if isinstance(self._phase, Gap):
            return Err(self._phase)
        if isinstance(self._phase, Fetch):
            request = self._phase
            width = request.end - request.start + 1
            # Pending IDs are sorted and unique, so both endpoints prove coverage.
            if (
                event.seqnum > request.end
                or len(self._pending) < width
                or self._pending[0].seqnum != request.start
                or self._pending[width - 1].seqnum != request.end
            ):
                return Ok(None)
            self._phase = State.REPLAYING
            return self._drain()
        self._phase = State.LIVE
        return self._drain()

    def on_response(self, response: FetchResponse) -> Action:
        request = response.request
        if self._phase != request:
            return Ok(None)
        for event in reversed(response.events):
            if request.start <= event.seqnum <= request.end:
                self._buffer(event)

        # The live event that triggered the fetch sits beyond the requested range.
        for expected, event in enumerate(self._pending, request.start):
            if expected > request.end:
                break
            if event.seqnum != expected:
                self._phase = Gap(expected)
                return Err(self._phase)

        self._phase = State.REPLAYING
        return self._drain()

    def _buffer(self, event: Event) -> None:
        queue = self._pending
        if not queue or event.seqnum > queue[-1].seqnum:
            queue.append(event)
        elif event.seqnum < queue[0].seqnum:
            queue.appendleft(event)
        else:
            # Late live events may overlap replay. Keep the first copy per ID.
            index = bisect_left(queue, event.seqnum, key=lambda row: row.seqnum)
            if queue[index].seqnum != event.seqnum:
                queue.insert(index, event)

    def _drain(self) -> Action:
        latest: Event | None = None
        while self._pending:
            event = self._pending[0]
            expected = self.history.last + 1 if self.history.last else event.seqnum
            if event.seqnum > expected:
                self._phase = Fetch(expected, event.seqnum - 1)
                return Ok(Some(self._phase))
            self._update_state(event)
            latest = event
            self.history.append(event)
            _ = self._pending.popleft()
        self._phase = State.LIVE
        if latest is not None and self._evaluate_signal is not None:
            self._evaluate_signal(latest)
        return Ok(None)
