"""Per-topic demand and immutable relay evidence. Clients own their cursors."""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass
from enum import Enum, auto

from ..core import EventId, StreamEvent, TopicKey


@dataclass(frozen=True, slots=True)
class Frame[P]:
    event: StreamEvent[P]
    head: int
    valid: bool = True

    def __post_init__(self) -> None:
        if not (
            0 < self.event.id.seqnum <= self.head < (1 << 64) - 1
            and 0 <= self.event.id.epoch < 1 << 64
            and 0 <= self.event.ts_ns < 1 << 63
        ):
            message = "invalid timestamp, epoch or sequence bound"
            raise ValueError(message)

    def forward(self, known: int, *, valid: bool) -> Frame[P]:
        """Evidence is scoped to this event's topic and epoch."""
        if known <= self.head and (valid or not self.valid):
            return self
        return Frame(self.event, max(self.head, known), self.valid and valid)


class Delivery(Enum):
    COMPLETE = auto()
    LATEST_SNAPSHOT = auto()


class Control(Enum):
    RESET = auto()
    LAGGED = auto()
    WITHDRAW = auto()


@dataclass(frozen=True, slots=True)
class Notice:
    reason: Control
    head: EventId


class Mailbox[P]:
    """Coalesce only replaceable images. Overflow requires explicit ordered repair."""

    def __init__(self, policy: Delivery, capacity: int) -> None:
        if capacity <= 0:
            message = "mailbox capacity must be positive"
            raise ValueError(message)
        self.policy = policy
        self.capacity = capacity
        self._rows: deque[Frame[P]] = deque()
        self._reset: Notice | None = None
        self._notice: Notice | None = None
        self._known = 0
        self._latest = 0
        self.conflated = 0
        self.overflows = 0

    def control(self, reason: Control, head: EventId) -> None:
        self._rows.clear()
        if reason is Control.RESET:
            self._latest = self._known = 0
            self._reset = Notice(reason, head)
            self._notice = None
            return
        self._known = max(self._known, head.seqnum)
        self._notice = Notice(reason, head)

    def push(self, frame: Frame[P]) -> None:
        key = frame.event.id
        self._known = max(self._known, frame.head)
        if self.policy is Delivery.LATEST_SNAPSHOT:
            if key.seqnum < self._latest:
                return
            if not frame.valid:
                self._latest = key.seqnum
                self.control(Control.WITHDRAW, EventId(key.epoch, key.topic, frame.head))
                return
            if key.seqnum == self._latest:
                return
            self._latest = key.seqnum
            if self._rows:
                self.conflated += 1
                self._rows.clear()
        elif len(self._rows) >= self.capacity:
            self.overflows += 1
            self.control(Control.LAGGED, EventId(key.epoch, key.topic, frame.head))
        self._rows.append(frame)

    def poll(self) -> Frame[P] | Notice | None:
        if self._reset is not None:
            reset, self._reset = self._reset, None
            return reset
        if self._notice is not None:
            notice, self._notice = self._notice, None
            return notice
        if not self._rows:
            return None
        # Progress can advance while a subscriber waits in the queue.
        return self._rows.popleft().forward(self._known, valid=True)


class Fanout[P]:
    """One upstream interest per compatible topic, independent local subscriptions."""

    def __init__(
        self,
        topic: TopicKey,
        epoch: int,
        *,
        snapshots: bool,
        max_clients: int = 4096,
        max_capacity: int = 4096,
    ) -> None:
        if min(max_clients, max_capacity) <= 0:
            message = "fanout limits must be positive"
            raise ValueError(message)
        self._max_clients = max_clients
        self._max_capacity = max_capacity
        self.topic = topic
        self.epoch = epoch
        self._snapshots = snapshots
        self._clients: dict[int, Mailbox[P]] = {}
        self._known = 0

    @property
    def wanted(self) -> bool:
        return bool(self._clients)

    def subscribe(self, client: int, policy: Delivery, capacity: int) -> Mailbox[P]:
        if policy is Delivery.LATEST_SNAPSHOT and not self._snapshots:
            message = "conflation requires self-contained snapshots"
            raise ValueError(message)
        if client in self._clients:
            box = self._clients[client]
            if box.policy != policy or box.capacity != capacity:
                message = "change subscriptions explicitly"
                raise ValueError(message)
            return box
        if len(self._clients) >= self._max_clients or capacity > self._max_capacity:
            message = "fanout admission limit exceeded"
            raise ValueError(message)
        box = Mailbox[P](policy, capacity)
        self._clients[client] = box
        return box

    def unsubscribe(self, client: int) -> bool:
        box = self._clients.pop(client, None)
        if box is None:
            return False
        box.control(Control.WITHDRAW, EventId(self.epoch, self.topic, self._known))
        return not self.wanted

    def reset(self, epoch: int) -> bool:
        if epoch <= self.epoch:
            return False
        self.epoch = epoch
        self._known = 0
        self.withdraw(Control.RESET)
        return True

    def withdraw(self, reason: Control = Control.WITHDRAW) -> None:
        for box in self._clients.values():
            box.control(reason, EventId(self.epoch, self.topic, self._known))

    def publish(self, frame: Frame[P]) -> bool:
        key = frame.event.id
        if key.epoch != self.epoch or key.topic != self.topic:
            return False
        self._known = max(self._known, frame.head)
        stamped = frame.forward(self._known, valid=True)
        for box in self._clients.values():
            box.push(stamped)
        return True
