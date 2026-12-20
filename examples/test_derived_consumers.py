"""Tests for external derived consumers importing only public foundation_model APIs."""

import math

import pytest

from foundation_model import (
    AdversarialNetwork,
    ChaosConfig,
    ConnOpened,
    EventId,
    FetchRange,
    NetConfig,
    NetServerNode,
    OpenSocket,
    Policy,
    ProdNetNode,
    RxWire,
    ServerNode,
    SplitMix64,
    StreamEvent,
    StreamHealth,
    SubAck,
    SyncAck,
    Tick,
    TopicClient,
    TopicKey,
    WireEvent,
)

from .derived_consumers import (
    DerivedBilegFactorConsumer,
    MockClickHouseWarmStore,
    RegionalRelayPipeline,
)


def _topic(symbol: str, *, origin: str = "SZ", exchange: str = "SZSE") -> TopicKey:
    return TopicKey(origin, exchange, symbol, "TICK")


def _ev(topic: TopicKey, seq: int, ts_ns: int, payload: int, *, epoch: int = 1) -> StreamEvent[int]:
    return StreamEvent(EventId(epoch, topic, seq), ts_ns, payload)


def test_mock_clickhouse_warm_store_dedup_tier2_fallback_and_ack_before_drop() -> None:
    topic = _topic("000001")
    store: MockClickHouseWarmStore[int] = MockClickHouseWarmStore()
    unordered_client: TopicClient[int] = TopicClient(topic, Policy.UNORDERED)

    # Out-of-order + duplicate capture (ReplacingMergeTree semantics).
    raw = [
        _ev(topic, 3, 300, 30),
        _ev(topic, 1, 100, 10),
        _ev(topic, 2, 200, 20),
        _ev(topic, 2, 200, 20),
        _ev(topic, 5, 500, 50),
    ]
    assert store.flush_from_unordered(unordered_client, raw) == 4
    assert store.coverage(1, topic).intervals == ((1, 3), (5, 5))

    # EOD differential sync only asks for missing seqnum 4 and 6..8.
    missing = store.compute_eod_missing_ranges(1, topic, 1, 8)
    assert missing == (FetchRange(1, topic, 4, 4), FetchRange(1, topic, 6, 8))

    # Tier-2 fallback on ServerNode after RAM eviction.
    srv: ServerNode[int] = ServerNode(1, topic, page_size=2, max_pages=2, warm_store=store)
    for seq in range(1, 10):
        ev = srv.publish(seq * 100, seq * 10)
        _ = store.insert_batch((ev,))
    assert srv.cache.first == 7
    reply = srv.fetch(FetchRange(1, topic, 1, 9))
    assert [e.id.seqnum for e in reply.events] == list(range(1, 10))

    # Ack-Before-Drop cleanup.
    reclaimed = store.reclaim_verified(SyncAck(1, topic, 5, 999))
    assert reclaimed == 5
    assert store.coverage(1, topic).intervals == ((6, 9),)


def test_regional_relay_pipeline_10_symbols_live_2_and_eod_sync_all() -> None:
    all_topics = tuple(_topic(f"{i:06d}") for i in range(1, 11))
    live_topics = all_topics[:2]
    pipeline: RegionalRelayPipeline[int] = RegionalRelayPipeline(1, all_topics, live_topics)

    # SZ captures 10 symbols (5 events each).
    events_by_topic: dict[TopicKey, list[StreamEvent[int]]] = {}
    for topic in all_topics:
        events_by_topic[topic] = [
            pipeline.capture_sz_event(topic, seq * 100, seq * 10) for seq in range(1, 6)
        ]

    # SGP streams only the 2 live topics over NetTopicMux.
    _ = pipeline.sgp_mux.step(Tick(0))
    _ = pipeline.sgp_mux.step(ConnOpened(1, 10))
    for topic in live_topics:
        _ = pipeline.sgp_mux.step(RxWire(1, SubAck(1, topic, 0), 20))
        for ev in events_by_topic[topic]:
            step = pipeline.sgp_mux.step(RxWire(1, WireEvent(ev), 30 + ev.id.seqnum))
            for env in step.emitted:
                pipeline.ingest_sgp_live(env)

    # Before EOD sync, SGP has 2*5 = 10 events, missing all 8 non-live symbols (40 events).
    expected_end = dict.fromkeys(all_topics, 5)
    pulled = pipeline.eod_differential_sync(expected_end)
    assert pulled == 40
    for topic in all_topics:
        assert pipeline.sgp_store.coverage(1, topic).intervals == ((1, 5),)

    reclaimed = pipeline.ack_and_reclaim_sz(5, 10_000)
    assert reclaimed == 50


def _drive_pair_step(
    node_a: ProdNetNode[int],
    node_b: ProdNetNode[int],
    net_a: AdversarialNetwork[int],
    net_b: AdversarialNetwork[int],
    consumer: DerivedBilegFactorConsumer,
    now_ns: int,
) -> None:
    events_a = [*net_a.step_network(now_ns), Tick(now_ns)]
    events_b = [*net_b.step_network(now_ns), Tick(now_ns)]
    for ev_a in events_a:
        step_a = node_a.step(ev_a)
        net_a.apply_cmds(step_a.socket_cmds, now_ns)
        for env in step_a.emitted:
            _ = consumer.on_leg_a_envelope(env, node_a.health, node_b.health)
    for ev_b in events_b:
        step_b = node_b.step(ev_b)
        net_b.apply_cmds(step_b.socket_cmds, now_ns)
        for env in step_b.emitted:
            _ = consumer.on_leg_b_envelope(env, node_a.health, node_b.health)


def _open_direct(node: ProdNetNode[int], net: AdversarialNetwork[int], topic: TopicKey) -> None:
    open_cmds = node.step(Tick(0)).socket_cmds
    assert isinstance(open_cmds[0], OpenSocket)
    gen = open_cmds[0].conn_gen
    net.apply_cmds(open_cmds, 0)
    net.active_gen = gen
    cmds = node.step(ConnOpened(gen, 1)).socket_cmds
    net.apply_cmds(cmds, 1)
    _ = node.step(RxWire(gen, SubAck(1, topic, 0), 2))


def test_derived_bileg_factor_9_tick_uninterrupted_vs_chaos_healed_equivalence() -> None:
    topic_a = _topic("CU_A", origin="SHFE", exchange="SHFE")
    topic_b = _topic("CU_B", origin="LME", exchange="LME")
    spreads = [9, 10, 10, 11, 9, 10, 10, 11, 14]
    cfg = NetConfig(
        connect_timeout_ns=50_000_000,
        liveness_ttl_ns=300_000_000,
        fetch_timeout_ns=50_000_000,
        max_fetch_retries=3,
        max_fetch_chunk=16,
        backoff_base_ns=10_000_000,
        backoff_max_ns=50_000_000,
    )

    # 1. Uninterrupted baseline.
    srv_a0: NetServerNode[int] = NetServerNode(1)
    srv_b0: NetServerNode[int] = NetServerNode(1)
    _ = srv_a0.register(topic_a)
    _ = srv_b0.register(topic_b)
    node_a0: ProdNetNode[int] = ProdNetNode(topic_a, Policy.ORDERED, cfg)
    node_b0: ProdNetNode[int] = ProdNetNode(topic_b, Policy.ORDERED, cfg)
    clean = ChaosConfig(
        drop_prob=0.0,
        dup_prob=0.0,
        reorder_prob=0.0,
        disconnect_prob=0.0,
        blackhole_prob=0.0,
        fetch_drop_prob=0.0,
        min_delay_ns=1_000_000,
        max_delay_ns=1_000_000,
    )
    net_a0: AdversarialNetwork[int] = AdversarialNetwork(SplitMix64(1), clean, srv_a0)
    net_b0: AdversarialNetwork[int] = AdversarialNetwork(SplitMix64(2), clean, srv_b0)
    _open_direct(node_a0, net_a0, topic_a)
    _open_direct(node_b0, net_b0, topic_b)
    cons_clean = DerivedBilegFactorConsumer(window=8)

    for idx, spread in enumerate(spreads, start=1):
        ts = idx * 100_000_000
        ev_a = srv_a0.publish(topic_a, ts, 1000 + spread)
        ev_b = srv_b0.publish(topic_b, ts, 1000)
        net_a0.broadcast_wire(WireEvent(ev_a), ts)
        net_b0.broadcast_wire(WireEvent(ev_b), ts)
        for sub in range(5):
            _drive_pair_step(node_a0, node_b0, net_a0, net_b0, cons_clean, ts + sub * 10_000_000)

    assert len(cons_clean.outputs) == 9
    expected_z9 = 4.0 * math.sqrt(2.0)
    assert cons_clean.outputs[-1].z_score == pytest.approx(expected_z9)
    assert cons_clean.outputs[-1].gated_signal == pytest.approx(expected_z9)

    # 2. Chaos-healed run: Leg A drops ticks 3..5 while Leg B stays 0ns-unfrozen, then heals.
    srv_a1: NetServerNode[int] = NetServerNode(1)
    srv_b1: NetServerNode[int] = NetServerNode(1)
    _ = srv_a1.register(topic_a)
    _ = srv_b1.register(topic_b)
    node_a1: ProdNetNode[int] = ProdNetNode(topic_a, Policy.ORDERED, cfg)
    node_b1: ProdNetNode[int] = ProdNetNode(topic_b, Policy.ORDERED, cfg)
    net_a1: AdversarialNetwork[int] = AdversarialNetwork(SplitMix64(10), clean, srv_a1)
    net_b1: AdversarialNetwork[int] = AdversarialNetwork(SplitMix64(20), clean, srv_b1)
    _open_direct(node_a1, net_a1, topic_a)
    _open_direct(node_b1, net_b1, topic_b)
    cons_chaos = DerivedBilegFactorConsumer(window=8)

    for idx, spread in enumerate(spreads, start=1):
        ts = idx * 100_000_000
        ev_a = srv_a1.publish(topic_a, ts, 1000 + spread)
        ev_b = srv_b1.publish(topic_b, ts, 1000)
        if idx not in (3, 4, 5):
            net_a1.broadcast_wire(WireEvent(ev_a), ts)
        net_b1.broadcast_wire(WireEvent(ev_b), ts)
        for sub in range(5):
            _drive_pair_step(node_a1, node_b1, net_a1, net_b1, cons_chaos, ts + sub * 10_000_000)
        if idx == 5:
            # Leg B was never frozen during Leg A's gap!
            assert node_b1.last_seq == 5
            assert node_b1.health is StreamHealth.HEALTHY

    assert len(cons_chaos.outputs) == 9
    assert node_a1.health is StreamHealth.HEALTHY
    assert node_b1.health is StreamHealth.HEALTHY
    assert cons_chaos.outputs[-1].z_score == pytest.approx(expected_z9)
    assert cons_chaos.outputs[-1].gated_signal == pytest.approx(expected_z9)
