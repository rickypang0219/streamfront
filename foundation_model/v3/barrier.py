"""Bounded latest-vector barrier. Each leg must explicitly finalize event time."""

from dataclasses import dataclass

from ..core import EventId, TopicKey
from ..signals import AgeBudget
from .delivery import Frame


@dataclass(slots=True)
class _Leg[P]:
    cursor: EventId
    head: int
    row: Frame[P] | None = None
    through: int = -1
    valid: bool = False


class WatermarkBarrier[P]:
    def __init__(self, anchors: tuple[EventId, ...], budget: AgeBudget, skew_ns: int) -> None:
        self._legs = {k.topic: _Leg[P](k, k.seqnum) for k in anchors}
        if not anchors or len(self._legs) != len(anchors) or skew_ns < 0:
            message = "unique dependencies and non-negative skew are required"
            raise ValueError(message)
        self._topics = sorted(self._legs, key=lambda t: (t.origin, t.exchange, t.symbol, t.kind))
        self._budget = budget
        self._skew = skew_ns
        self._last: tuple[EventId, ...] | None = None

    def reset(self, anchor: EventId) -> bool:
        leg = self._legs.get(anchor.topic)
        if leg is None or anchor.epoch <= leg.cursor.epoch:
            return False
        self._legs[anchor.topic] = _Leg(anchor, anchor.seqnum)
        return True

    def withdraw(self, topic: TopicKey) -> None:
        self._legs[topic].valid = False

    def push(self, frame: Frame[P]) -> bool:
        key = frame.event.id
        leg = self._legs.get(key.topic)
        if leg is None or key.epoch < leg.cursor.epoch:
            return False
        if key.epoch > leg.cursor.epoch:
            self.reset(EventId(key.epoch, key.topic, 0))
            self._legs[key.topic].head = frame.head
            return False
        leg.head = max(leg.head, frame.head)
        if key.seqnum <= leg.cursor.seqnum:
            if (
                key == leg.cursor
                and leg.row is not None
                and (leg.row.event != frame.event or not frame.valid)
            ):
                leg.valid = False
            return False
        leg.valid = False
        if key.seqnum != leg.cursor.seqnum + 1 or frame.event.ts_ns <= leg.through:
            return False
        if leg.row is not None and frame.event.ts_ns < leg.row.event.ts_ns:
            return False
        leg.cursor = key
        leg.row = frame
        leg.valid = frame.valid
        return True

    def mark(self, cursor: EventId, through_ns: int) -> bool:
        """Only trusted, contiguous source progress may close an event-time interval."""
        leg = self._legs.get(cursor.topic)
        if leg is None or cursor.epoch < leg.cursor.epoch:
            return False
        if cursor.epoch > leg.cursor.epoch:
            self.reset(EventId(cursor.epoch, cursor.topic, 0))
            self._legs[cursor.topic].head = cursor.seqnum
            return False
        leg.head = max(leg.head, cursor.seqnum)
        if (
            leg.cursor != cursor
            or not leg.valid
            or cursor.seqnum != leg.head
            or leg.row is None
            or through_ns < max(leg.through, leg.row.event.ts_ns)
        ):
            return False
        leg.through = through_ns
        return True

    def take(self, now_ns: int) -> tuple[Frame[P], ...] | None:
        rows: list[Frame[P]] = []
        for topic in self._topics:
            leg = self._legs[topic]
            if (
                not leg.valid
                or leg.row is None
                or leg.head != leg.cursor.seqnum
                or not self._budget.accepts(leg.row.event.ts_ns, now_ns)
            ):
                return None
            rows.append(leg.row)
        times = [f.event.ts_ns for f in rows]
        keys = tuple(f.event.id for f in rows)
        if (
            keys == self._last
            or min(leg.through for leg in self._legs.values()) < max(times)
            or max(times) - min(times) + 2 * self._budget.uncertainty_ns > self._skew
        ):
            return None
        self._last = keys
        return tuple(rows)
