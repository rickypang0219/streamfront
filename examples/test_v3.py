"""V3 gates run identical domain traces on both implementations."""

from dataclasses import dataclass, field, replace
from pathlib import Path

import pytest

from foundation_model import (
    AgeBudget,
    Envelope,
    EventId,
    FetchRange,
    IntervalSet,
    ServerNode,
    StreamEvent,
    StreamHealth,
    SyncAck,
    TopicKey,
)
from foundation_model.v3 import (
    Bucket,
    Control,
    Delivery,
    DeltaBookCodec,
    Fanout,
    Frame,
    LinkBudget,
    Notice,
    RamGateway,
    Receiver,
    Result,
    WatermarkBarrier,
    Window,
)

from .vicuna_livehub import Image, VicunaLeg

TOPIC = TopicKey("SZ", "PA", "CU", "depth")
BUDGET = AgeBudget(100, 0)
SECOND = 1_000_000_000


def key(n: int, topic: TopicKey = TOPIC, epoch: int = 1) -> EventId:
    return EventId(epoch, topic, n)


def row(
    n: int,
    *,
    topic: TopicKey = TOPIC,
    epoch: int = 1,
    ts: int | None = None,
    head: int | None = None,
) -> Frame[int]:
    return Frame(
        StreamEvent(key(n, topic, epoch), n if ts is None else ts, n), n if head is None else head
    )


def link() -> LinkBudget:
    return LinkBudget(Bucket(375_000, 75_000), Bucket(100_000, 64_000))


@dataclass
class Model:
    warm: int = 1
    updates: list[int] = field(default_factory=list)
    evaluated: list[int] = field(default_factory=list)
    intents: list[int] = field(default_factory=list)

    def update_state(self, env: Envelope[int]) -> bool:
        self.updates.append(env.event.payload)
        return len(self.updates) >= self.warm

    def evaluate_signal(self, env: Envelope[int]) -> int:
        self.evaluated.append(env.event.id.seqnum)
        return sum(self.updates)

    def submit(self, event: EventId, value: int) -> None:
        assert value == sum(self.updates)
        self.intents.append(event.seqnum)


def test_v3_01_fence_at_evaluation_and_commit() -> None:
    m = Model(warm=2)
    r = Receiver[int, int](key(0), m, BUDGET)
    r.receive(row(1), 1)
    assert not r.commit(1, m.submit)
    r.receive(row(2), 103)
    assert not r.commit(103, m.submit)
    r.receive(row(3, ts=104).forward(3, valid=False), 104)
    assert not r.commit(104, m.submit)
    assert m.evaluated == []
    r.receive(row(4, ts=105), 105)
    assert not r.commit(206, m.submit)
    r.receive(row(5, ts=207), 207)
    r.receive(row(7, ts=209), 209)
    assert not r.commit(209, m.submit)
    r.receive(row(6, ts=208), 210)
    assert r.commit(210, m.submit)
    assert not r.commit(210, m.submit)
    assert m.intents == [7]
    r.receive(row(8, ts=211), 211)
    r.freeze()
    assert not r.commit(211, m.submit)


def test_v3_02_relay_preserves_state_and_decisions() -> None:
    direct = Model()
    up = Receiver[int, int](key(102), direct, BUDGET, chunk=1)
    window = RamGateway[int](TOPIC, 1, Window(8, 8, 1, 100))
    for n in range(103, 108):
        assert window.append(row(n), 100)
        if n >= 105:
            assert not up.receive(row(n), n)
    assert up.cursor == key(102)
    assert not direct.updates
    packets = up.repair(window, link(), 108)
    assert [f.head for f in packets] == [107] * 5
    assert up.commit(109, direct.submit)
    assert direct.intents == [107]
    for _ in range(5):
        m = Model()
        down = Receiver[int, int](key(102), m, BUDGET)
        sent: list[Frame[int]] = []
        for f in packets:
            sent.extend(down.receive(f, 110))
            down.commit(110, m.submit)
            assert not down.receive(f, 110)
        assert m == direct
        packets = tuple(sent)
    assert [f.event.id for f in packets] == [key(n) for n in range(103, 108)]
    later = Model()
    r = Receiver[int, int](key(102), later, BUDGET)
    for f in packets:
        r.receive(f.forward(109, valid=True), 111)
    assert not later.evaluated
    r.receive(row(108, head=109), 112)
    r.receive(row(109), 113)
    assert later.evaluated == [109]


def test_v3_03_epoch_reset_entire_derived_path() -> None:
    leg = VicunaLeg[Image]("SZ", "PA", "CU", 1, BUDGET)
    ui = leg.subscribe_depth(1)
    factors = leg.factors.subscribe(1, Delivery.LATEST_SNAPSHOT, 1)
    archive = leg.trades.subscribe(2, Delivery.COMPLETE, 8)
    image = Image("PA", "CU", (10.0,), (10,), (11.0,), (10,), 10.0, 1, 100)
    for epoch in (1, 2):
        if epoch == 2:
            leg.disconnect()
            assert leg.deliver(image, 1) is None
            assert leg.on_session(2)
            assert not leg.on_session(2)
            for notice in (ui.poll(), factors.poll(), archive.poll()):
                assert isinstance(notice, Notice) and notice.reason is Control.RESET
                assert notice.head.epoch == 2
            assert leg.deliver(image, 1) is None
        assert leg.deliver(image, epoch) is None
        assert leg.deliver(image, epoch) is None
        for n in (2, 3):
            frame = leg.deliver(replace(image, trade_sz=n, recv_ts=100 + n), epoch)
            assert frame and frame.event.id.seqnum == n - 1
            assert leg.run_factor(frame, lambda: 104) == (n == 3)
        notice = factors.poll()
        assert isinstance(notice, Notice) and notice.reason is Control.WITHDRAW
        out = factors.poll()
        assert isinstance(out, Frame) and out.event.payload.value == 5
        assert out.event.id.epoch == epoch and out.event.id.seqnum == 1
        assert out.event.payload.source == EventId(epoch, leg.trades.topic, 2)
        book = ui.poll()
        assert isinstance(book, Frame) and book.event.payload.trade_sz == 3
        assert leg.deliver(replace(image, recv_ts=108), epoch, bbo_trade_only=True)
        assert ui.poll() is None


def test_v3_04_checkpoint_cannot_rollback() -> None:
    m = Model()
    r = Receiver[int, int](key(102), m, BUDGET, last_ts_ns=102)
    r.receive(row(107), 107)
    assert r.health is StreamHealth.SYNCING
    assert not r.restore(key(103), Model(), 103)
    assert not r.restore(key(107), Model(), 101)
    assert not r.restore(key(107, epoch=2), Model(), 107)
    assert r.restore(key(107), m, 107)
    assert not r.restore(key(107), Model(), 107)
    assert not r.restore(key(103), Model(), 103)
    assert not r.commit(107, m.submit)
    r.receive(row(108, ts=106), 108)
    assert r.health == StreamHealth.FAULTED
    assert not m.evaluated


def test_v3_05_twenty_second_outage_and_bounded_fallback() -> None:
    m = Model()
    r = Receiver[int, int](key(1), m, AgeBudget(3 * SECOND, 0))
    wan = RamGateway[int](TOPIC, 1, Window(256, 200, 64, 1000))
    for n in range(2, 203):
        assert wan.append(row(n, ts=n * SECOND // 10), 1000)
    budget = link()
    now = 202 * SECOND // 10
    f = wan.live(budget, now, wanted=True)
    assert f
    r.receive(f, now)
    assert r.missing == FetchRange(1, TOPIC, 2, 65)
    assert len(r.repair(wan, budget, now)) == 64
    assert r.missing == FetchRange(1, TOPIC, 66, 129)
    assert not r.repair(wan, budget, now)
    for n in range(203, 223):
        t = n * SECOND // 10
        assert wan.append(row(n, ts=t), 1000)
        live = wan.live(budget, t, wanted=True)
        assert live
        r.receive(live, t)
        r.repair(wan, budget, t)
        if r.commit(t, m.submit):
            break
    assert r.health is StreamHealth.HEALTHY and r.cursor == key(n)
    assert m.updates == list(range(2, n + 1)) and m.intents == [n]
    assert budget.repair.charged == 200_000 and budget.live.charged == 16_000
    assert n == 217
    limited = RamGateway[int](TOPIC, 1, Window(256, 20, 64, 1000))
    for i in range(2, 203):
        assert limited.append(row(i), 1000)
    lost = Receiver[int, int](key(1), Model(), BUDGET)
    lost.receive(row(202), 202)
    assert not lost.repair(limited, link(), 202)
    assert lost.health is StreamHealth.FAULTED
    assert lost.restore(key(202), Model(updates=list(range(2, 203))), 202)
    assert lost.health == StreamHealth.SYNCING


def _capture(remote: bool) -> tuple[list[EventId], int, LinkBudget]:
    markets = [replace(TOPIC, symbol=f"CU{i}") for i in range(1000)]
    producers = [ServerNode[int](1, t, page_size=4, max_pages=1) for t in markets]
    regional = [Fanout[int](t, 1, snapshots=True) for t in markets]
    sinks = [h.subscribe(0, Delivery.COMPLETE, 10) for h in regional]
    senders = [RamGateway[int](t, 1, Window(4, 4, 4, 1000)) for t in markets]
    destinations = [Fanout[int](t, 1, snapshots=True) for t in markets]
    budget = link()
    stored: list[EventId] = []
    blocked = 0
    for n in range(1, 11):
        for i, t in enumerate(markets):
            f = Frame(producers[i].publish(n, n), n)
            assert regional[i].publish(f)
            assert senders[i].append(f, 1000)
            hub = destinations[i]
            assert not hub.wanted
            assert senders[i].live(budget, n, wanted=hub.wanted) is None
            if not remote:
                continue
            ui = hub.subscribe(i, Delivery.LATEST_SNAPSHOT, 1)
            if senders[i].fetch(FetchRange(1, t, n, n), budget, n) == Result.DEFER:
                blocked += 1
            if live := senders[i].live(budget, n, wanted=hub.wanted):
                assert hub.publish(live)
                assert ui.poll() == live
            assert hub.unsubscribe(i)
    for _ in range(10):
        for sink in sinks:
            data = sink.poll()
            assert isinstance(data, Frame)
            stored.append(data.event.id)
    return stored, blocked, budget


def test_v3_06_reconnect_storm_does_not_change_local_capture() -> None:
    baseline, _, idle = _capture(remote=False)
    assert idle.live.charged == idle.repair.charged == 0
    assert baseline == [
        key(n, replace(TOPIC, symbol=f"CU{i}")) for n in range(1, 11) for i in range(1000)
    ]
    stored, blocked, budget = _capture(remote=True)
    assert stored == baseline
    assert blocked == 9936 and budget.repair.charged == 64000 and budget.live.charged == 75000


class Probe:
    def __init__(self) -> None:
        self.calls = 0

    def read_range(self, request: FetchRange) -> tuple[StreamEvent[int], ...]:
        self.calls += 1
        return ()

    def coverage(self, epoch: int, topic: TopicKey) -> IntervalSet:
        self.calls += 1
        return IntervalSet()

    def reclaim_verified(self, ack: SyncAck) -> int:
        pytest.fail("unexpected reclamation")


def test_v3_07_expired_ranges_never_touch_storage() -> None:
    probe = Probe()
    origin = ServerNode[int](1, TOPIC, page_size=4, max_pages=1, warm_store=probe)
    wan = RamGateway[int](TOPIC, 1, Window(4, 16, 4, 100))
    for i in range(1, 9):
        assert wan.append(Frame(origin.publish(1, i), i), 100)
    budget = link()
    for _ in range(100):
        assert wan.fetch(FetchRange(1, TOPIC, 1, 4), budget, 1) == Result.CHECKPOINT
        hot = wan.fetch(FetchRange(1, TOPIC, 5, 8), budget, 1)
        assert isinstance(hot, tuple) and len(hot) == 4
    assert budget.repair.charged == 40000
    assert wan.fetch(FetchRange(1, TOPIC, 1, 10**12), budget, 2) == Result.REJECT
    assert probe.calls == 0
    origin.fetch(FetchRange(1, TOPIC, 1, 4))
    assert probe.calls > 0


def test_v3_08_multi_leg_completeness_and_clock_skew() -> None:
    a, b, c = TOPIC, replace(TOPIC, symbol="LME"), replace(TOPIC, symbol="FX")

    def barrier() -> WatermarkBarrier[int]:
        return WatermarkBarrier(tuple(key(0, t) for t in (a, b, c)), AgeBudget(500, 1), 20)

    w = barrier()
    for topic in (b, c):
        assert w.push(row(1, topic=topic, ts=400))
        assert w.mark(key(1, topic), 400)
    assert w.take(405) is None
    assert w.push(row(1, topic=a, ts=100))
    assert w.mark(key(1, a), 400)
    assert w.take(405) is None
    assert not w.push(row(2, topic=a, ts=400))
    w = barrier()
    for t in (c, b, a):
        assert w.push(row(1, topic=t, ts=395 if t == a else 400))
    assert w.take(410) is None
    for t in (a, c, b):
        assert w.mark(key(1, t), 400)
    joined = w.take(410)
    assert joined and len(joined) == 3
    assert w.take(410) is None
    w.withdraw(a)
    assert w.take(415) is None


def test_v3_09_delta_gap_cannot_corrupt_book() -> None:
    encoder = DeltaBookCodec(TOPIC, 1, 42)
    decoder = DeltaBookCodec(TOPIC, 1, 42)
    data: list[bytes] = []
    for i, bid in enumerate([100, 105, 106, 107], 1):
        frame = Frame(StreamEvent(key(i), i, (bid, 10, bid + 1, 20)), i)
        data.append(encoder.encode(frame, full=i == 4))
    assert data[0].hex() == "534633012a010100010104c80114ca0128"
    assert decoder.decode(data[0])
    assert decoder.decode(data[2]) is None
    assert decoder.decode(data[1][:-1]) is None
    assert decoder.decode(data[1] + b"x") is None
    assert DeltaBookCodec(TOPIC, 2, 42).decode(data[0]) is None
    assert DeltaBookCodec(TOPIC, 1, 41).decode(data[0]) is None
    recovered = decoder.decode(data[3])
    assert recovered and recovered.event.payload[0] == 107
    assert decoder.decode(data[0]) is None


def test_v3_10_policy_order_independence_and_explicit_overflow() -> None:
    for order in ((1, 2), (2, 1)):
        h = Fanout[int](TOPIC, 1, snapshots=True)
        for i in order:
            h.subscribe(i, Delivery.COMPLETE if i == 1 else Delivery.LATEST_SNAPSHOT, 2)
        ui = h.subscribe(2, Delivery.LATEST_SNAPSHOT, 2)
        db = h.subscribe(1, Delivery.COMPLETE, 2)
        for n in [105, 107, 103]:
            assert h.publish(row(n))
        out = ui.poll()
        assert isinstance(out, Frame) and out.event.id == key(107)
        assert db.poll() == Notice(Control.LAGGED, key(107))
        assert db.overflows == 1
        assert not h.unsubscribe(2) and h.wanted
        assert h.unsubscribe(1) and not h.wanted
        with pytest.raises(ValueError, match="snapshot"):
            Fanout[int](TOPIC, 1, snapshots=False).subscribe(3, Delivery.LATEST_SNAPSHOT, 1)


def test_lean_composition_vectors() -> None:
    lines = (Path(__file__).parents[1] / "proofs/composition.csv").read_text().splitlines()
    assert len(lines) == 900
    for line in lines:
        n, head, relay, valid, fresh, expected = map(int, line.split(","))
        m = Model()
        r = Receiver[int, int](key(n - 1), m, BUDGET)
        now = n if fresh else n + 101
        r.receive(row(n, head=head).forward(relay, valid=bool(valid)), now)
        r.commit(now, m.submit)
        assert m.updates == [n] and m.evaluated == m.intents == ([expected] if expected else []), (
            line
        )


def test_lean_composition_traces() -> None:
    lines = (Path(__file__).parents[1] / "proofs/traces.csv").read_text().splitlines()
    assert len(lines) == 270
    for line in lines:
        h, relay, veto, stale, known, mask, total = map(int, line.split(","))
        m = Model()
        r = Receiver[int, int](key(102), m, BUDGET)
        for n in range(103, 108):
            f = row(n, head=h if n == 103 else n, ts=n * 1000)
            now = n * 1000 + (101 if n == stale else 0)
            r.receive(f.forward(relay if n == 103 else n, valid=n != veto), now)
            r.commit(now, m.submit)
        expected = [i for i in range(103, 108) if mask & (1 << (i - 103))]
        assert r.cursor == key(107) and r.head == known and sum(m.updates) == total, line
        assert m.intents == m.evaluated == expected, line
