"""Tests for core types, IntervalSet, BoundedPagedLog, ServerNode, and TopicClient."""

import pytest

from .core import (
    BoundedPagedLog,
    EmissionMode,
    Envelope,
    EventId,
    FetchRange,
    FetchReply,
    GapReason,
    Heartbeat,
    IntervalSet,
    InvalidCapacityError,
    InvalidIntervalError,
    Policy,
    ServerNode,
    StreamEvent,
    StreamGap,
    StreamHealth,
    SyncAck,
    TopicClient,
    TopicKey,
    TopicMismatchError,
)
from .model import Err, InvalidSequenceError, Ok, Some

TOPIC_SZ = TopicKey("SZ", "SZSE", "000001", "TICK")
TOPIC_OTHER = TopicKey("SH", "SSE", "600000", "TICK")


def _ev(
    seq: int, ts_ns: int, payload: int, *, epoch: int = 1, topic: TopicKey = TOPIC_SZ
) -> StreamEvent[int]:
    return StreamEvent(EventId(epoch, topic, seq), ts_ns, payload)


def test_stream_health_meet_lattice() -> None:
    assert StreamHealth.HEALTHY.meet(StreamHealth.SYNCING) is StreamHealth.SYNCING
    assert StreamHealth.SYNCING.meet(StreamHealth.OFFLINE) is StreamHealth.OFFLINE
    assert StreamHealth.OFFLINE.meet(StreamHealth.FAULTED) is StreamHealth.FAULTED
    assert StreamHealth.HEALTHY.meet(StreamHealth.HEALTHY) is StreamHealth.HEALTHY


def test_interval_set_100k_and_uncovered_within() -> None:
    iset = IntervalSet()
    assert iset.is_empty
    assert iset.first() is None
    assert not iset.contains(5)

    for i in range(0, 200_000, 2):
        iset.insert(i, i)
    assert len(iset.intervals) == 100_000

    for i in range(1, 199_999, 2):
        iset.insert(i, i)
    assert iset.intervals == ((0, 199_998),)
    assert iset.first() == (0, 199_998)
    assert iset.contains(123_456)
    assert not iset.contains(199_999)

    iset.remove(100, 199)
    iset.remove(500, 599)
    assert iset.first_intersection(150, 550) == (200, 499)
    assert iset.uncovered_within(90, 610) == ((100, 199), (500, 599))

    with pytest.raises(InvalidIntervalError):
        iset.insert(10, 5)
    with pytest.raises(InvalidIntervalError):
        _ = iset.uncovered_within(10, 5)


def test_bounded_paged_log_o1_eviction() -> None:
    with pytest.raises(InvalidCapacityError):
        _ = BoundedPagedLog[int](0, 2)
    with pytest.raises(InvalidCapacityError):
        _ = BoundedPagedLog[int](2, 0)

    log: BoundedPagedLog[int] = BoundedPagedLog(page_size=3, max_pages=2)
    for seq in range(1, 10):
        log.append(seq, seq * 10)
    assert log.first == 4
    assert log.last == 9
    assert len(log) == 6
    assert log.get(4) == 40
    assert log.slice_available(2, 6) == (40, 50, 60)
    with pytest.raises(IndexError):
        _ = log.get(3)
    with pytest.raises(InvalidSequenceError):
        log.append(12, 120)


def test_policy_latest_only_and_unordered() -> None:
    latest = TopicClient[int](TOPIC_SZ, Policy.LATEST_ONLY)
    assert latest.step(_ev(1, 100, 10)).emitted == (Envelope(_ev(1, 100, 10), EmissionMode.LIVE),)
    assert latest.step(_ev(5, 500, 50)).emitted == (Envelope(_ev(5, 500, 50), EmissionMode.LIVE),)
    assert latest.step(_ev(3, 300, 30)).emitted == ()
    gap_step = latest.step(_ev(6, 400, 60))
    assert gap_step.action == Err(StreamGap(1, TOPIC_SZ, 6, GapReason.NON_MONOTONE_TIME))

    unordered = TopicClient[int](TOPIC_SZ, Policy.UNORDERED)
    s1 = unordered.step(_ev(5, 500, 50))
    s2 = unordered.step(_ev(2, 200, 20))
    assert s1.emitted == (Envelope(_ev(5, 500, 50), EmissionMode.LIVE),)
    assert s2.emitted == (Envelope(_ev(2, 200, 20), EmissionMode.LIVE),)
    assert unordered.last_seq == 5


def test_policy_ordered_replay_modes_heartbeat_and_faults() -> None:
    client = TopicClient[int](TOPIC_SZ, Policy.ORDERED)
    assert client.step(_ev(1, 100, 10)).emitted == (Envelope(_ev(1, 100, 10), EmissionMode.LIVE),)
    step_gap = client.step(_ev(4, 400, 40))
    assert step_gap.action == Ok(Some(FetchRange(1, TOPIC_SZ, 2, 3)))
    assert client.pending == (_ev(4, 400, 40),)

    reply = FetchReply(FetchRange(1, TOPIC_SZ, 2, 3), (_ev(2, 200, 20), _ev(3, 300, 30)))
    replayed = client.step(reply)
    assert replayed.action == Ok(None)
    assert replayed.emitted == (
        Envelope(_ev(2, 200, 20), EmissionMode.REPLAY_HISTORICAL),
        Envelope(_ev(3, 300, 30), EmissionMode.REPLAY_HISTORICAL),
        Envelope(_ev(4, 400, 40), EmissionMode.REPLAY_FRONTIER),
    )

    hb_step = client.step(Heartbeat(1, TOPIC_SZ, 6, 600))
    assert hb_step.action == Ok(Some(FetchRange(1, TOPIC_SZ, 5, 6)))
    tail_reply = FetchReply(FetchRange(1, TOPIC_SZ, 5, 6), (_ev(5, 500, 50), _ev(6, 600, 60)))
    assert client.step(tail_reply).emitted == (
        Envelope(_ev(5, 500, 50), EmissionMode.REPLAY_HISTORICAL),
        Envelope(_ev(6, 600, 60), EmissionMode.REPLAY_HISTORICAL),
    )

    epoch_err = client.step(_ev(7, 700, 70, epoch=2))
    assert epoch_err.action == Err(StreamGap(2, TOPIC_SZ, 7, GapReason.EPOCH_MISMATCH))

    with pytest.raises(TopicMismatchError):
        _ = client.step(_ev(8, 800, 80, topic=TOPIC_OTHER))


class _InMemoryWarmStore:
    def __init__(self) -> None:
        self._events: dict[tuple[int, TopicKey, int], StreamEvent[int]] = {}
        self._cov: dict[tuple[int, TopicKey], IntervalSet] = {}

    def put(self, event: StreamEvent[int]) -> None:
        key = (event.id.epoch, event.id.topic)
        self._events[(event.id.epoch, event.id.topic, event.id.seqnum)] = event
        if key not in self._cov:
            self._cov[key] = IntervalSet()
        self._cov[key].insert(event.id.seqnum, event.id.seqnum)

    def read_range(self, request: FetchRange) -> tuple[StreamEvent[int], ...]:
        out: list[StreamEvent[int]] = []
        for seq in range(request.start, request.end + 1):
            ev = self._events.get((request.epoch, request.topic, seq))
            if ev is not None:
                out.append(ev)
        return tuple(out)

    def coverage(self, epoch: int, topic: TopicKey) -> IntervalSet:
        return self._cov.get((epoch, topic), IntervalSet())

    def reclaim_verified(self, ack: SyncAck) -> int:
        return 0


def test_ram_eviction_vs_warm_store_two_tier_recovery() -> None:
    ram_only: ServerNode[int] = ServerNode(1, TOPIC_SZ, page_size=4, max_pages=2)
    warm = _InMemoryWarmStore()
    two_tier: ServerNode[int] = ServerNode(1, TOPIC_SZ, page_size=4, max_pages=2, warm_store=warm)

    for i in range(1, 21):
        ev1 = ram_only.publish(i * 100, i)
        ev2 = two_tier.publish(i * 100, i)
        warm.put(ev2)
        assert ev1 == ev2

    assert ram_only.cache.first == 13
    req = FetchRange(1, TOPIC_SZ, 1, 20)

    c_ram = TopicClient[int](TOPIC_SZ, Policy.ORDERED)
    _ = c_ram.step(_ev(1, 100, 1))
    gap_req = c_ram.step(_ev(20, 2000, 20)).action
    assert gap_req == Ok(Some(FetchRange(1, TOPIC_SZ, 2, 19)))
    ram_reply = ram_only.fetch(FetchRange(1, TOPIC_SZ, 2, 19))
    assert c_ram.step(ram_reply).action == Err(StreamGap(1, TOPIC_SZ, 2, GapReason.EVICTED))

    full_reply = two_tier.fetch(req)
    assert [e.id.seqnum for e in full_reply.events] == list(range(1, 21))
    assert two_tier.warm_fetches == 1
    assert ram_only.warm_fetches == 0

    c_warm = TopicClient[int](TOPIC_SZ, Policy.ORDERED)
    _ = c_warm.step(_ev(1, 100, 1))
    _ = c_warm.step(_ev(20, 2000, 20))
    warm_reply = two_tier.fetch(FetchRange(1, TOPIC_SZ, 2, 19))
    assert two_tier.warm_fetches == 2
    healed = c_warm.step(warm_reply)
    assert healed.action == Ok(None)
    assert [env.event.id.seqnum for env in healed.emitted] == list(range(2, 21))


def test_two_hop_relay_preserves_event_id() -> None:
    sz_server: ServerNode[int] = ServerNode(epoch=7, topic=TOPIC_SZ, page_size=8, max_pages=4)
    sgp_relay: ServerNode[int] = ServerNode(epoch=7, topic=TOPIC_SZ, page_size=8, max_pages=4)

    sz_events = [sz_server.publish(i * 1000, i * 10) for i in range(1, 6)]
    for ev in sz_events:
        _ = sgp_relay.ingest_forwarded(ev)

    downstream_reply = sgp_relay.fetch(FetchRange(7, TOPIC_SZ, 1, 5))
    assert downstream_reply.events == tuple(sz_events)
    assert all(ev.id.topic.origin == "SZ" and ev.id.epoch == 7 for ev in downstream_reply.events)
