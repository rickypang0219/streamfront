"""SC-121. Drive real ordered recovery and count the two strategy callbacks separately."""

import json
import logging
import sys
from dataclasses import asdict, dataclass
from typing import override

from foundation_model import (
    ConnOpened,
    EmissionMode,
    Envelope,
    EventId,
    FetchReply,
    FetchReplyMsg,
    FetchRpcReq,
    Heartbeat,
    ProdNetNode,
    RxWire,
    SendWire,
    SignalProcessor,
    StreamEvent,
    StreamHealth,
    SubAck,
    Tick,
    WireEvent,
    WireHeartbeat,
)

from .crypto_adaptor import DepthSnapshot, MarketTick, load_live_capture, topic_for_tick
from .quant_mm import MicrostructureMMEngine, QuoteDecision, QuoteStatus

LOG = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class Trace:
    cursor_before_repair: int
    buffered: int
    requests: list[tuple[int, int]]
    updates: list[int]
    evaluations: list[int]
    active: list[int]
    duplicate_rows: int
    matches_clean: bool
    sigma: float
    factors: tuple[float, ...] | None


class MeasuredEngine(MicrostructureMMEngine):
    """Observe the actual calls. Only this test driver retains the two traces."""

    def __init__(self) -> None:
        super().__init__(initial_inventory=0.25)
        self.updates: list[int] = []
        self.evaluations: list[int] = []

    @override
    def update_state(self, env: Envelope[MarketTick]) -> bool:
        self.updates.append(env.event.id.seqnum)
        return super().update_state(env)

    @override
    def evaluate_signal(self, env: Envelope[MarketTick]) -> QuoteDecision:
        self.evaluations.append(env.event.id.seqnum)
        return super().evaluate_signal(env)


def _factors(d: QuoteDecision) -> tuple[float, ...]:
    assert d.bid_px is not None and d.ask_px is not None
    return d.obi5, d.microprice, d.sigma, d.reservation_price, d.bid_px, d.ask_px


def run_case(
    books: list[DepthSnapshot],
    pending: tuple[int, ...],
    *,
    announced: int = 0,
    fresh: bool = True,
) -> Trace:
    topic = topic_for_tick(books[0])
    head = max(announced, *pending)
    events: dict[int, StreamEvent[MarketTick]] = {
        n: StreamEvent(EventId(1, topic, n), books[n - 101].event_ts_ns, books[n - 101])
        for n in range(101, head + 1)
    }
    node = ProdNetNode[MarketTick](topic, cursor=EventId(1, topic, 100))
    _ = node.step(Tick(0))
    _ = node.step(ConnOpened(1, 1))
    _ = node.step(RxWire(1, SubAck(1, topic, 100), 2))
    engine = MeasuredEngine()
    processor: SignalProcessor[MarketTick, QuoteDecision] = SignalProcessor(
        engine, cursor=EventId(1, topic, 100)
    )
    for n in (101, 102):
        step = node.step(RxWire(1, WireEvent(events[n]), n))
        _ = processor.on_step(step, node, fresh=True)
    engine.updates.clear()
    engine.evaluations.clear()
    first = node.step(RxWire(1, WireEvent(events[pending[0]]), 105))
    assert not first.emitted
    for t, n in enumerate(pending[1:], 106):
        step = node.step(RxWire(1, WireEvent(events[n]), t))
        assert not step.emitted and not step.socket_cmds
        assert processor.on_step(step, node, fresh=fresh) is None
    if announced:
        hb = Heartbeat(1, topic, announced, 150)
        step = node.step(RxWire(1, WireHeartbeat(hb), 150))
        assert not step.socket_cmds and not step.emitted
    before = node.last_seq
    buffered = node.pending_len
    assert before == 102 and buffered == len(set(pending))
    assert not engine.updates and not engine.evaluations
    requests: list[tuple[int, int]] = []
    decisions: list[QuoteDecision] = []
    step = first
    for now in range(200, 210):
        (cmd,) = step.socket_cmds
        assert isinstance(cmd, SendWire) and isinstance(cmd.req, FetchRpcReq)
        req = cmd.req
        lo, hi = req.range.start, req.range.end
        requests.append((lo, hi))
        rows = tuple(events[n] for n in range(lo, hi + 1))
        msg = FetchReplyMsg(req.req_id, FetchReply(req.range, rows))
        step = node.step(RxWire(1, msg, now))
        decision = processor.on_step(step, node, fresh=fresh)
        if decision is not None:
            assert decision.as_of == node.current_head
            decisions.append(decision)
        if not step.socket_cmds:
            break
        assert not engine.evaluations
    else:
        message = "repair did not converge"
        raise AssertionError(message)
    duplicate = node.step(RxWire(1, msg, 220))
    assert processor.on_step(duplicate, node, fresh=True) is None
    clean = MicrostructureMMEngine(initial_inventory=0.25)
    for event in events.values():
        env = Envelope(event, EmissionMode.LIVE)
        _ = clean.update_state(env)
    reference = clean.evaluate_signal(Envelope(events[head], EmissionMode.LIVE))
    factors = _factors(decisions[-1]) if decisions else None
    matches = engine.sigma == clean.sigma and (not fresh or factors == _factors(reference))
    assert node.last_seq == head and node.health is StreamHealth.HEALTHY
    assert engine.updates == list(range(103, head + 1))
    assert engine.evaluations == ([head] if fresh else [])
    assert matches and not duplicate.emitted and not engine.decisions
    return Trace(
        before,
        buffered,
        requests,
        engine.updates,
        engine.evaluations,
        [d.seqnum for d in decisions if d.status is QuoteStatus.ACTIVE],
        len(duplicate.emitted),
        matches,
        engine.sigma,
        factors,
    )


def measure() -> dict[str, Trace]:
    books = [t for t in load_live_capture() if isinstance(t, DepthSnapshot)][30:39]
    pending = (105, 106, 107)
    return {
        "requested": run_case(books, pending),
        "later_live": run_case(books, (*pending, 108)),
        "gap_at_106": run_case(books, (105, 107)),
        "duplicates": run_case(books, (105, 106, 105, 107, 107)),
        "newer_heartbeat": run_case(books, pending, announced=109),
        "stale_input": run_case(books, pending, fresh=False),
    }


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(message)s", stream=sys.stdout)
    LOG.info("%s", json.dumps({k: asdict(v) for k, v in measure().items()}, indent=2))
