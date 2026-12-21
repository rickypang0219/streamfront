"""Boundary failures that are only visible after composing V3 contracts."""

from dataclasses import replace
from itertools import permutations

import pytest

from foundation_model import AgeBudget, EventId, StreamHealth
from foundation_model.v3 import (
    Control,
    Delivery,
    Fanout,
    Frame,
    Notice,
    Receiver,
    Result,
    WatermarkBarrier,
)

from .test_v3 import BUDGET, TOPIC, Model, key, link, row
from .vicuna_livehub import Image, VicunaLeg


def test_queued_progress_and_overflow_repair() -> None:
    h = Fanout[int](TOPIC, 1, snapshots=True, max_clients=2, max_capacity=5)
    with pytest.raises(ValueError, match="admission"):
        h.subscribe(1, Delivery.COMPLETE, 6)
    fast = h.subscribe(1, Delivery.COMPLETE, 5)
    slow = h.subscribe(2, Delivery.COMPLETE, 2)
    with pytest.raises(ValueError, match="admission"):
        h.subscribe(3, Delivery.COMPLETE, 1)
    for n in range(103, 108):
        assert h.publish(row(n))
    m = Model()
    r = Receiver[int, int](key(102), m, BUDGET)
    for _ in range(5):
        f = fast.poll()
        assert isinstance(f, Frame) and f.head == 107
        r.receive(f, 110)
        r.commit(110, m.submit)
    assert m.intents == [107]
    notice = slow.poll()
    assert isinstance(notice, Notice) and notice.reason is Control.LAGGED
    m2 = Model()
    lag = Receiver[int, int](key(102), m2, BUDGET)
    lag.announce(notice.head, 110)
    f = slow.poll()
    assert isinstance(f, Frame)
    lag.receive(f, 110)
    req = lag.pending_request
    assert req
    lag.resolve(req, tuple(row(n) for n in range(103, 108)), 111)
    assert lag.commit(111, m2.submit)
    assert m2 == m


def test_reset_survives_a_second_control() -> None:
    h = Fanout[int](TOPIC, 1, snapshots=True)
    q = h.subscribe(1, Delivery.COMPLETE, 1)
    ui = h.subscribe(2, Delivery.LATEST_SNAPSHOT, 1)
    assert h.reset(2)
    for i in (1, 2):
        assert h.publish(row(i, epoch=2))
    for box in (q, ui):
        assert box.poll() == Notice(Control.RESET, key(0, epoch=2))
    assert q.poll() == Notice(Control.LAGGED, key(2, epoch=2))
    h.publish(row(2, epoch=2).forward(2, valid=False))
    assert ui.poll() == Notice(Control.WITHDRAW, key(2, epoch=2))
    assert ui.poll() is None


def test_reconnect_requests_and_duplicate_reply() -> None:
    model = Model()
    r = Receiver[int, int](key(0), model, BUDGET, chunk=2)
    r.receive(row(1), 1)
    r.suspend()
    assert not r.commit(1, model.submit)
    assert not r.receive(row(5), 5)
    assert not r.resume(key(0), 6)
    assert r.resume(key(5), 6)
    req = r.pending_request
    assert req
    r.receive(row(6), 6)
    assert not r.resolve(req, Result.DEFER, 6)
    assert not r.resolve(replace(req, req_id=req.req_id + 1), Result.CHECKPOINT, 6)
    assert r.pending_request == req
    assert len(r.resolve(req, (row(2), row(3)), 7)) == 2
    assert not r.resolve(req, Result.REJECT, 8)
    current = r.pending_request
    assert current and current != req
    assert len(r.resolve(current, (row(4), row(5)), 9)) == 3
    assert r.commit(9, model.submit)
    assert model.intents == [6] and model.updates == list(range(1, 7))


@pytest.mark.parametrize("kind", ["conflict", "wrong-epoch", "short", "swapped", "duplicate"])
def test_repair_validation_is_atomic(kind: str) -> None:
    m = Model()
    r = Receiver[int, int](key(0), m, BUDGET)
    r.receive(row(3), 3)
    req = r.pending_request
    assert req
    r.receive(row(1), 3)
    bad = {
        "conflict": (row(1, ts=0), row(2)),
        "wrong-epoch": (row(1), row(2, epoch=2)),
        "short": (row(1),),
        "swapped": (row(2), row(1)),
        "duplicate": (row(1), row(1)),
    }
    assert not r.resolve(req, bad[kind], 4)
    assert r.health is StreamHealth.FAULTED
    assert not m.updates and r.cursor == key(0)


def test_future_epoch_fences_old_checkpoints_and_progress() -> None:
    r = Receiver[int, int](key(0), Model(), BUDGET)
    r.receive(row(1), 1)
    r.announce(key(4, epoch=3), 2)
    assert r.health is StreamHealth.FAULTED
    assert not r.restore(key(2), Model(), 2)
    assert not r.reset_epoch(2, Model())
    m = Model()
    assert r.reset_epoch(3, m)
    assert r.head == 4
    for i in range(1, 5):
        r.receive(row(i, epoch=3), 5)
    assert m.evaluated == [4]
    r.receive(row(4, epoch=3, ts=3), 6)
    assert not r.commit(6, m.submit)
    assert r.health is StreamHealth.FAULTED


def test_post_fold_clock_and_checkpoint_time() -> None:
    m = Model()
    r = Receiver[int, int](key(0), m, BUDGET, clock=lambda: 102)
    r.receive(row(1), 1)
    assert m.updates == [1] and m.evaluated == []
    r.receive(row(5, ts=500), 500)
    assert not r.restore(key(5), Model(), 499)


def test_all_repair_arrival_orders_keep_folds() -> None:
    for order in permutations(range(103, 108)):
        m = Model()
        r = Receiver[int, int](key(102), m, BUDGET, chunk=2)
        for seq in order:
            f = row(seq, head=107)
            r.receive(f, 110)
            r.commit(110, m.submit)
            assert not r.receive(f, 111)
        assert m.updates == [103, 104, 105, 106, 107] and m.intents == m.evaluated == [107], order


def test_join_withdrawal_missing_clock_and_epoch() -> None:
    b = replace(TOPIC, symbol="B")
    for now, dist, valid in ((500, 18, True), (500, 19, False), (901, 0, False)):
        w = WatermarkBarrier[int]((key(0), key(0, b)), AgeBudget(500, 1), 20)
        for t, ts in ((TOPIC, 400 - dist), (b, 400)):
            assert w.push(row(1, topic=t, ts=ts))
            assert w.mark(key(1, t), 400)
        assert (w.take(now) is not None) == valid
        assert not w.push(row(1, topic=b, ts=401, epoch=2))
        assert w.take(now) is None
        assert not w.mark(EventId(1, b, 1), 401)


def test_future_watermark_cannot_authorize_an_older_vector() -> None:
    b = replace(TOPIC, symbol="B")
    w = WatermarkBarrier[int]((key(0), key(0, b)), BUDGET, 20)
    for t in (TOPIC, b):
        assert w.push(row(1, topic=t, ts=100))
        assert w.mark(key(1, t), 100)
    assert not w.mark(key(2), 101)
    assert w.take(105) is None
    assert not w.push(row(4, epoch=2, ts=100))
    assert w.push(row(1, epoch=2, ts=100))
    assert not w.mark(key(1, epoch=2), 100)
    assert w.take(105) is None
    for i in (2, 3, 4):
        assert w.push(row(i, epoch=2, ts=100))
    assert w.mark(key(4, epoch=2), 100)
    assert w.take(105)


def test_vicuna_flow_recovers_only_at_the_head_and_republishes() -> None:
    leg = VicunaLeg[Image]("SZ", "SHFE-39602022", "cu2609", 1, BUDGET)
    recorder = leg.trades.subscribe(1, Delivery.COMPLETE, 7)
    chart = leg.factors.subscribe(2, Delivery.COMPLETE, 8)
    book = leg.subscribe_depth(3)
    base = Image("SHFE-39602022", "cu2609", (10.0,), (1,), (11.0,), (2,), 10.0, 1, 100)
    assert leg.deliver(base, 1) is None
    for i in range(1, 8):
        data = leg.deliver(replace(base, trade_sz=i + 1, recv_ts=100 + i), 1)
        assert data
        if i not in (3, 4):
            assert leg.run_factor(data, lambda: 108) == (i == 2)
        if i <= 2:
            item = chart.poll()
            if i == 1:
                assert isinstance(item, Notice) and item.reason is Control.WITHDRAW
            else:
                assert isinstance(item, Frame) and item.event.payload.value == 5
    n = chart.poll()
    assert isinstance(n, Notice) and n.reason is Control.WITHDRAW
    assert chart.poll() is None
    assert leg.repair_factor(link(), lambda: 110)
    out = chart.poll()
    assert isinstance(out, Frame) and out.event.id.seqnum == 2
    assert out.event.payload.source == key(7, leg.trades.topic)
    assert out.event.payload.value == sum(range(2, 9))
    assert chart.poll() is None
    for i in range(1, 8):
        recorded = recorder.poll()
        assert isinstance(recorded, Frame) and recorded.event.id.seqnum == i
    image = book.poll()
    assert isinstance(image, Frame) and image.event.payload.trade_sz == 8


def test_transparent_hops_reuse_immutable_evidence() -> None:
    original = row(5)
    assert original.forward(4, valid=True) is original
    denied = original.forward(5, valid=False)
    assert not denied.valid and original.valid
    assert denied.forward(5, valid=True) is denied
    advanced = denied.forward(7, valid=True)
    assert not advanced.valid and advanced.head == 7 and denied.head == 5
