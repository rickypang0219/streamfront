"""SC-121. Measure the callbacks directly, including a second gap and stale input."""

from dataclasses import dataclass, field
from pathlib import Path

import pytest

from foundation_model import (
    Client,
    ConnOpened,
    EmissionMode,
    Envelope,
    Event,
    EventId,
    Fetch,
    FetchRange,
    FetchReply,
    FetchReplyMsg,
    FetchResponse,
    FetchRpcReq,
    Heartbeat,
    NetConfig,
    NodeStep,
    Ok,
    ProdNetNode,
    RxWire,
    SendWire,
    SignalProcessor,
    Some,
    StreamEvent,
    StreamHealth,
    SubAck,
    Tick,
    TopicKey,
    WireEvent,
    WireHeartbeat,
)

TOPIC = TopicKey("SGP", "VENUE", "BTC", "DEPTH")
type Node = ProdNetNode[int]


@dataclass
class Recorder:
    updates: list[int] = field(default_factory=list)
    evaluations: list[int] = field(default_factory=list)

    def update_state(self, env: Envelope[int]) -> bool:
        self.updates.append(env.event.payload)
        return True

    def evaluate_signal(self, env: Envelope[int]) -> tuple[int, ...]:
        self.evaluations.append(env.event.id.seqnum)
        return tuple(self.updates)


def _event(n: int, *, topic: TopicKey = TOPIC, epoch: int = 1) -> StreamEvent[int]:
    return StreamEvent(EventId(epoch, topic, n), n * 10, n)


def _node(cfg: NetConfig | None = None) -> Node:
    node = ProdNetNode[int](TOPIC, config=cfg, cursor=100)
    _ = node.step(Tick(0))
    _ = node.step(ConnOpened(1, 1))
    _ = node.step(RxWire(1, SubAck(1, TOPIC, 100), 2))
    return node


def _wire(node: Node, n: int) -> NodeStep[int]:
    return node.step(RxWire(1, WireEvent(_event(n)), 100 + n))


def _request(step: NodeStep[int]) -> FetchRpcReq:
    (cmd,) = step.socket_cmds
    assert isinstance(cmd, SendWire)
    assert isinstance(cmd.req, FetchRpcReq)
    return cmd.req


def _respond(node: Node, req: FetchRpcReq, *seqs: int) -> NodeStep[int]:
    reply = FetchReply(req.range, tuple(_event(n) for n in seqs))
    return node.step(RxWire(1, FetchReplyMsg(req.req_id, reply), 300))


@pytest.mark.parametrize(
    ("pending", "target"),
    [((105, 106, 107), 107), ((105, 107, 106, 105, 107, 108), 108), ((105, 107), 107)],
)
def test_freeze_and_evaluate_at_the_newest_complete_input(
    pending: tuple[int, ...], target: int
) -> None:
    node = _node()
    model = Recorder()
    processor: SignalProcessor[int, tuple[int, ...]] = SignalProcessor(model)
    for n in (101, 102):
        _ = processor.on_step(_wire(node, n), node, fresh=True)
    model.evaluations.clear()
    first = _wire(node, pending[0])
    req = _request(first)
    assert req.range == FetchRange(1, TOPIC, 103, 104)
    assert processor.on_step(first, node, fresh=True) is None
    for n in pending[1:]:
        step = _wire(node, n)
        assert step.socket_cmds == step.emitted == ()
        assert processor.on_step(step, node, fresh=True) is None
    assert model.updates == [101, 102]
    assert model.evaluations == []
    assert node.last_seq == 102
    assert node.pending_len == len(set(pending))
    step = _respond(node, req, 104, 103, 104)
    if 106 not in pending:
        assert step.health is StreamHealth.SYNCING
        assert processor.on_step(step, node, fresh=True) is None
        assert model.evaluations == []
        assert _request(step).range == FetchRange(1, TOPIC, 106, 106)
        step = _respond(node, _request(step), 106)
    assert [
        e.event.id.seqnum for e in step.emitted if e.mode != EmissionMode.REPLAY_HISTORICAL
    ] == [target]
    assert processor.on_step(step, node, fresh=True) == tuple(range(101, target + 1))
    assert processor.on_step(step, node, fresh=True) is None
    assert processor.on_step(_respond(node, req, 103, 104), node, fresh=True) is None
    assert model.updates == list(range(101, target + 1))
    assert model.evaluations == [target]


def test_heartbeat_raises_the_target_even_while_fetch_is_in_flight() -> None:
    node = _node()
    model = Recorder()
    processor: SignalProcessor[int, tuple[int, ...]] = SignalProcessor(model)
    for n in (101, 102):
        _ = processor.on_step(_wire(node, n), node, fresh=True)
    req = _request(_wire(node, 105))
    for n in (106, 107):
        _ = _wire(node, n)
    for n in (109, 106):
        hb = Heartbeat(1, TOPIC, n, 250)
        assert node.step(RxWire(1, WireHeartbeat(hb), 250)).socket_cmds == ()
    step = _respond(node, req, 103, 104)
    assert processor.on_step(step, node, fresh=True) is None
    assert model.evaluations == [101, 102]
    assert node.current_head is None
    assert _request(step).range == FetchRange(1, TOPIC, 108, 109)
    end = _respond(node, _request(step), 108, 109)
    assert processor.on_step(end, node, fresh=True) == tuple(range(101, 110))
    assert model.evaluations == [101, 102, 109]


def test_late_live_can_complete_repair_and_a_superseded_step_cannot_signal() -> None:
    node = _node()
    model = Recorder()
    processor: SignalProcessor[int, tuple[int, ...]] = SignalProcessor(model)
    req = _request(_wire(node, 103))
    assert not _wire(node, 102).emitted
    repaired = _wire(node, 101)
    assert node.current_head == EventId(1, TOPIC, 103)
    newer = _wire(node, 104)
    assert processor.on_step(repaired, node, fresh=True) is None
    assert processor.on_step(newer, node, fresh=False) is None
    assert processor.on_step(_respond(node, req, 101, 102), node, fresh=True) is None
    assert model.updates == [101, 102, 103, 104]
    assert not model.evaluations
    assert processor.on_step(_wire(node, 105), node, fresh=True) == tuple(range(101, 106))
    assert model.evaluations == [105]


@pytest.mark.parametrize(
    "bad",
    [
        _event(102, epoch=2),
        _event(102, topic=TopicKey("SGP", "VENUE", "ETH", "DEPTH")),
        _event(104),
    ],
)
def test_invalid_reply_is_atomic(bad: StreamEvent[int]) -> None:
    node = _node()
    req = _request(_wire(node, 103))
    reply = FetchReply(req.range, (_event(101), bad))
    result = node.step(RxWire(1, FetchReplyMsg(req.req_id, reply), 300))
    assert not result.emitted
    assert node.last_seq == 100
    assert result.health != StreamHealth.HEALTHY


def test_minimal_client_evaluates_on_the_repair_step_without_waiting_for_108() -> None:
    states: list[int] = []
    evaluations: list[tuple[int, ...]] = []

    def update_state(event: Event) -> None:
        states.append(event.seqnum)

    def evaluate_signal(event: Event) -> None:
        assert event.seqnum == states[-1]
        evaluations.append(tuple(states))

    client = Client(update_state, evaluate_signal=evaluate_signal)
    for seq in (101, 102):
        _ = client.receive(Event(seq, seq))
    evaluations.clear()
    assert client.receive(Event(105, 105)) == Ok(Some(Fetch(103, 104)))
    for seq in (106, 107):
        _ = client.receive(Event(seq, seq))
    assert states == [101, 102]
    assert not evaluations
    repair = FetchResponse(Fetch(103, 104), (Event(103, 103), Event(104, 104)))
    _ = client.on_response(repair)
    _ = client.on_response(repair)
    assert evaluations == [tuple(range(101, 108))]


def test_bound_cursor_rejects_epoch_change_despite_larger_server_head() -> None:
    node = ProdNetNode[int](TOPIC, cursor=EventId(1, TOPIC, 100))
    _ = node.step(Tick(0))
    _ = node.step(ConnOpened(1, 1))
    mismatch = node.step(RxWire(1, SubAck(2, TOPIC, 110), 2))
    # Epoch change is a rollover: the epoch-1 cursor is dropped and epoch 2 replays from seq 1.
    assert mismatch.health is StreamHealth.SYNCING
    assert _request(mismatch).range == FetchRange(2, TOPIC, 1, 110)
    assert node.current_head is None
    assert node.last_seq == 0


def test_explicit_zero_cursor_fetches_a_missing_initial_prefix() -> None:
    node = ProdNetNode[int](TOPIC, cursor=EventId(1, TOPIC, 0))
    _ = node.step(Tick(0))
    _ = node.step(ConnOpened(1, 1))
    _ = node.step(RxWire(1, SubAck(1, TOPIC, 0), 2))
    req = _request(_wire(node, 3))
    assert req.range == FetchRange(1, TOPIC, 1, 2)
    end = _respond(node, req, 1, 2)
    assert [row.event.payload for row in end.emitted] == [1, 2, 3]
    assert node.current_head == EventId(1, TOPIC, 3)


def test_late_live_rows_alone_complete_minimal_client_before_reply() -> None:
    updates: list[int] = []
    evaluations: list[int] = []
    client = Client(
        lambda e: updates.append(e.seqnum),
        evaluate_signal=lambda e: evaluations.append(e.seqnum),
    )
    for n in (101, 102, 105, 106, 107, 104, 104):
        _ = client.receive(Event(n, n))
    assert updates == evaluations == [101, 102]
    assert client.receive(Event(103, 103)) == Ok(None)
    assert updates == list(range(101, 108))
    assert evaluations == [101, 102, 107]
    stale = FetchResponse(Fetch(103, 104), (Event(103, 103), Event(104, 104)))
    _ = client.on_response(stale)
    assert updates == list(range(101, 108))
    assert evaluations == [101, 102, 107]


def test_freshness_is_sampled_after_the_last_update_and_never_retried() -> None:
    node = _node()
    model = Recorder()
    processor: SignalProcessor[int, tuple[int, ...]] = SignalProcessor(model)
    req = _request(_wire(node, 103))
    _ = _wire(node, 104)
    recovered = _respond(node, req, 101, 102)
    observed: list[tuple[int, tuple[int, ...]]] = []

    def is_fresh(tail: Envelope[int]) -> bool:
        observed.append((tail.event.id.seqnum, tuple(model.updates)))
        # Each update cost 10 ns. The deadline elapsed while folding.
        now_ns = 1040 + len(model.updates) * 10
        return 0 <= now_ns - tail.event.ts_ns <= 30

    assert processor.on_step(recovered, node, fresh=is_fresh) is None
    assert observed == [(104, (101, 102, 103, 104))]
    assert processor.on_step(recovered, node, fresh=True) is None
    assert model.evaluations == []
    assert processor.on_step(_wire(node, 105), node, fresh=True) == (101, 102, 103, 104, 105)
    assert model.evaluations == [105]


def test_lean_recovery_vectors() -> None:
    cases = (Path(__file__).resolve().parents[1] / "proofs/cases.csv").read_text().splitlines()
    assert len(cases) == len(set(cases)) == 256
    for line in cases:
        mask, heard, fresh, head, expected = map(int, line.split(","))
        node = _node()
        model = Recorder()
        processor: SignalProcessor[int, tuple[int, ...]] = SignalProcessor(model)
        for seq in (101, 102):
            _ = processor.on_step(_wire(node, seq), node, fresh=True)
        step = _wire(node, 105)
        for bit in reversed(range(6)):
            if mask & (1 << bit):
                assert not _wire(node, 106 + bit).emitted
        if heard:
            hb = WireHeartbeat(Heartbeat(1, TOPIC, 112, 240))
            assert not node.step(RxWire(1, hb, 240)).emitted
        for _ in range(10):
            req = _request(step)
            step = _respond(node, req, *range(req.range.start, req.range.end + 1))
            output = processor.on_step(step, node, fresh=bool(fresh))
            if not step.socket_cmds:
                break
            assert output is None
        assert node.current_head == EventId(1, TOPIC, head)
        assert model.updates == list(range(101, head + 1))
        assert model.evaluations == [101, 102] + ([expected] if expected else [])
        assert processor.on_step(step, node, fresh=True) is None
