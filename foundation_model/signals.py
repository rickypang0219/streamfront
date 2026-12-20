"""Fold every ordered input. Evaluate the strategy only at the current complete head."""

from collections.abc import Callable
from dataclasses import dataclass
from typing import Protocol

from .core import EmissionMode, Envelope, EventId, StreamHealth, TopicMismatchError
from .net_fsm import NodeStep, ProdNetNode


@dataclass(frozen=True, slots=True)
class AgeBudget:
    """Require the entire possible age interval to fit within [0, max_age_ns]."""

    max_age_ns: int
    uncertainty_ns: int

    def accepts(self, event_ns: int, now_ns: int) -> bool:
        age = now_ns - event_ns
        return 0 <= self.uncertainty_ns <= age <= self.max_age_ns - self.uncertainty_ns

    def current(self, identity: EventId, head: EventId | None, event_ns: int, now_ns: int) -> bool:
        """Recheck at the sink or on a watchdog tick, even if no packets arrive."""
        return identity == head and self.accepts(event_ns, now_ns)


class SignalModel[P, S](Protocol):
    def update_state(self, env: Envelope[P]) -> bool:
        """Advance path-dependent state and report whether this state is usable."""
        ...

    def evaluate_signal(self, env: Envelope[P]) -> S:
        """Evaluate the current state once. A strategy may explicitly choose to hold."""
        ...


class DiscontinuousStateError(ValueError):
    def __init__(self, previous: EventId, received: EventId) -> None:
        super().__init__(f"non-contiguous strategy input after {previous!r}, got {received!r}")


class SignalProcessor[P, S]:
    """One processor per ordered subscription. Feed it every step in delivery order."""

    def __init__(self, model: SignalModel[P, S], *, cursor: EventId | None = None) -> None:
        self.model = model
        self._cursor = cursor

    @property
    def cursor(self) -> EventId | None:
        return self._cursor

    def _advance(self, env: Envelope[P]) -> bool:
        key = env.event.id
        if self._cursor is not None:
            prev = self._cursor
            if key.topic != prev.topic or key.epoch != prev.epoch or key.seqnum > prev.seqnum + 1:
                raise DiscontinuousStateError(prev, key)
            if key.seqnum <= prev.seqnum:
                return False
        ready = self.model.update_state(env)
        self._cursor = key
        return ready

    def on_step(
        self,
        step: NodeStep[P],
        node: ProdNetNode[P],
        *,
        fresh: bool | Callable[[Envelope[P]], bool],
    ) -> S | None:
        """Pass a predicate to check age immediately after the final state update."""
        ready = False
        for env in step.emitted:
            if env.event.id.topic != node.topic:
                raise TopicMismatchError(node.topic, env.event.id.topic)
            ready = self._advance(env)
        if not ready or step.health is not StreamHealth.HEALTHY:
            return None
        tail = step.emitted[-1]
        if tail.mode is EmissionMode.REPLAY_HISTORICAL or tail.event.id != node.current_head:
            return None
        still_fresh = fresh(tail) if callable(fresh) else fresh
        if not still_fresh or tail.event.id != node.current_head:
            return None
        return self.model.evaluate_signal(tail)
