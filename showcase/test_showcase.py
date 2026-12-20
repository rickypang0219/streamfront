"""End-to-end tests for BTC perps adaptor, ClickHouse WarmStore, MM engine, and M1-M7."""

import json
import math

import pytest

from foundation_model import (
    EmissionMode,
    Envelope,
    EventId,
    FetchRange,
    NetServerNode,
    Policy,
    ServerNode,
    StreamEvent,
    StreamHealth,
    SyncAck,
    TopicClient,
)

from .clickhouse_store import CLICKHOUSE_DDL, ClickHouseWarmStore
from .crypto_adaptor import (
    DEFAULT_CAPTURE_PATH,
    CryptoFeedPublisher,
    DepthSnapshot,
    MarketTick,
    TradeTick,
    UnsupportedWireMessageError,
    load_live_capture,
    normalize_wire_message,
    topic_for_tick,
)
from .evaluate_scorecard import DEFAULT_SCORECARD_PATH, run_all_scorecards
from .quant_mm import (
    MicrostructureMMEngine,
    MMConfig,
    QuoteStatus,
    compute_avellaneda_stoikov,
    compute_microprice,
    compute_obi5,
)


def test_crypto_market_aggregator_normalization_and_live_capture() -> None:
    agg_trade = normalize_wire_message(
        {
            "type": "trade",
            "event_ts": 1_700_000_000_000,
            "recv_ts": 1_700_000_000_005,
            "symbol": "BTC/USDT",
            "exchange_code": "BINANCE",
            "px": 46788.9,
            "qx": 0.05,
            "side": "buy",
        }
    )
    assert isinstance(agg_trade, TradeTick)
    assert agg_trade.event_ts_ns == 1_700_000_000_000_000_000
    assert agg_trade.recv_ts_ns == 1_700_000_000_005_000_000

    agg_depth1 = normalize_wire_message(
        {
            "type": "depth1",
            "event_ts": 1_700_000_000_010,
            "recv_ts": 1_700_000_000_012,
            "symbol": "BTC/USDC:USDC",
            "exchange_code": "HYPERLIQUID",
            "px_bid": 46796.2,
            "qx_bid": 2.5,
            "px_ask": 46796.3,
            "qx_ask": 5.0,
        }
    )
    assert isinstance(agg_depth1, DepthSnapshot)
    assert agg_depth1.bids == ((46796.2, 2.5),)
    assert agg_depth1.asks == ((46796.3, 5.0),)

    with pytest.raises(UnsupportedWireMessageError):
        _ = normalize_wire_message({"type": "funding"})

    ticks = load_live_capture(DEFAULT_CAPTURE_PATH)
    assert len(ticks) == 230
    depths = [t for t in ticks if isinstance(t, DepthSnapshot)]
    trades = [t for t in ticks if isinstance(t, TradeTick)]
    assert len(depths) == 80
    assert len(trades) == 150

    server: NetServerNode[MarketTick] = NetServerNode(epoch=1, page_size=64, max_pages=16)
    publisher = CryptoFeedPublisher(server)
    published = publisher.publish_batch(ticks)
    assert len(published) == 230


def test_clickhouse_warm_store_dedup_tier2_fallback_and_sync_ack() -> None:
    assert "ReplacingMergeTree(ingested_ns)" in CLICKHOUSE_DDL
    assert "ORDER BY (origin, exchange, symbol, kind, epoch, seqnum)" in CLICKHOUSE_DDL

    ticks = load_live_capture(DEFAULT_CAPTURE_PATH)
    depths = [t for t in ticks if isinstance(t, DepthSnapshot)]
    topic = topic_for_tick(depths[0])

    store = ClickHouseWarmStore(use_http=False)
    assert store.backend == "in_memory_replacing_merge_tree"

    server: ServerNode[MarketTick] = ServerNode(
        epoch=1, topic=topic, page_size=4, max_pages=2, warm_store=store
    )
    unordered = TopicClient[MarketTick](topic, Policy.UNORDERED)
    events = [server.publish(t.event_ts_ns, t) for t in depths]

    inserted = store.ingest_unordered(unordered, events, ingested_ns=100)
    assert inserted == len(depths)
    # Duplicate re-ingest with higher ingested_ns replaces in place without growing row count.
    assert store.ingest_unordered(unordered, events[:10], ingested_ns=200) == 0
    assert store.row_count(1, topic) == len(depths)

    # RAM only holds last 8 events; fetching 1..80 must trigger Tier-2 WarmStore read_range.
    assert server.cache.first == len(depths) - 7
    reply = server.fetch(FetchRange(1, topic, 1, len(depths)))
    assert server.warm_fetches == 1
    assert [ev.id.seqnum for ev in reply.events] == list(range(1, len(depths) + 1))

    # Ack-Before-Drop partition reclamation and IntervalSet uncovered_within EOD check.
    peer = ClickHouseWarmStore(use_http=False)
    ack = SyncAck(1, topic, 30, 5_000)
    assert store.reclaim_verified(ack) == 0
    assert peer.reconcile_from(store, FetchRange(1, topic, 1, 30), ingested_ns=201) == 30
    reclaimed = store.reclaim_verified(ack, destination=peer)
    assert reclaimed == 30
    assert store.missing_ranges(1, topic, 1, len(depths)) == (FetchRange(1, topic, 1, 30),)


def test_clickhouse_stateless_restart_tier2_recovery_and_reclaim() -> None:
    writer_store = ClickHouseWarmStore()
    if writer_store.backend != "clickhouse_http":
        pytest.skip("Live ClickHouse HTTP container unavailable")

    ticks = load_live_capture(DEFAULT_CAPTURE_PATH)
    depths = [t for t in ticks if isinstance(t, DepthSnapshot)]
    topic = topic_for_tick(depths[0])
    total = len(depths)
    assert total == 80

    writer_store.truncate()
    events: list[StreamEvent[MarketTick]] = [
        StreamEvent(EventId(1, topic, seq), tick.event_ts_ns, tick)
        for seq, tick in enumerate(depths, start=1)
    ]
    assert writer_store.insert_batch(events, ingested_ns=1_000) == total

    # Brand-new stateless ClickHouseWarmStore with zero shared Python memory.
    reader_store = ClickHouseWarmStore()
    assert reader_store.backend == "clickhouse_http"
    assert reader_store.row_count(1, topic) == total
    assert reader_store.coverage(1, topic).intervals == ((1, total),)

    direct = reader_store.read_range(FetchRange(1, topic, 1, total))
    assert [ev.id.seqnum for ev in direct] == list(range(1, total + 1))

    reader_server: ServerNode[MarketTick] = ServerNode(
        epoch=1, topic=topic, page_size=4, max_pages=2, warm_store=reader_store
    )
    _ = reader_server.ingest_forwarded(events[-1])
    assert reader_server.cache.first == total
    reply = reader_server.fetch(FetchRange(1, topic, 1, total))
    assert reader_server.warm_fetches == 1
    assert [ev.id.seqnum for ev in reply.events] == list(range(1, total + 1))

    peer = ClickHouseWarmStore(table="test_streamfront_verified_copy")
    peer.truncate()
    ack = SyncAck(1, topic, 40, 9_999)
    assert reader_store.reclaim_verified(ack) == 0
    assert reader_store.reclaim_verified(ack, destination=writer_store) == 0
    assert peer.reconcile_from(reader_store, FetchRange(1, topic, 1, 40), ingested_ns=2000) == 40
    reclaimed = reader_store.reclaim_verified(ack, destination=peer)
    assert reclaimed == 40
    assert reader_store.row_count(1, topic) == total - 40
    assert reader_store.missing_ranges(1, topic, 1, total) == (FetchRange(1, topic, 1, 40),)


def test_microstructure_mm_obi_microprice_as_invariants_and_zero_ns_pull() -> None:
    bids = ((100.0, 4.0), (99.9, 2.0), (99.8, 1.0), (99.7, 1.0), (99.6, 1.0))
    asks = ((100.1, 1.0), (100.2, 1.0), (100.3, 1.0), (100.4, 1.0), (100.5, 1.0))
    obi = compute_obi5(bids, asks)
    assert 0.0 < obi <= 1.0

    mp = compute_microprice(100.0, 4.0, 100.1, 1.0)
    assert math.isclose(mp, (4.0 * 100.1 + 1.0 * 100.0) / 5.0)
    assert 100.0 < mp < 100.1

    r_long, bid_l, ask_l = compute_avellaneda_stoikov(
        mp, 2.0, 1.0, gamma=0.1, kappa=1.5, horizon_s=1.0
    )
    r_flat, bid_f, ask_f = compute_avellaneda_stoikov(
        mp, 0.0, 1.0, gamma=0.1, kappa=1.5, horizon_s=1.0
    )
    assert r_long < r_flat
    assert bid_l < r_long < ask_l
    assert bid_f < r_flat < ask_f

    ticks = load_live_capture(DEFAULT_CAPTURE_PATH)
    first_depth = next(t for t in ticks if isinstance(t, DepthSnapshot))
    topic = topic_for_tick(first_depth)
    ev: StreamEvent[MarketTick] = StreamEvent(
        EventId(1, topic, 1), first_depth.event_ts_ns, first_depth
    )

    mm = MicrostructureMMEngine(MMConfig())
    live_dec = mm.on_envelope(Envelope(ev, EmissionMode.LIVE), StreamHealth.HEALTHY)
    assert live_dec.status is QuoteStatus.ACTIVE
    assert live_dec.bid_px is not None
    assert live_dec.ask_px is not None
    assert live_dec.bid_px < live_dec.reservation_price < live_dec.ask_px

    replay_dec = mm.on_envelope(Envelope(ev, EmissionMode.REPLAY_HISTORICAL), StreamHealth.HEALTHY)
    assert replay_dec.status is QuoteStatus.PULLED
    assert replay_dec.bid_px is None
    assert replay_dec.ask_px is None

    offline_dec = mm.on_health_change(ev.ts_ns, StreamHealth.OFFLINE)
    assert offline_dec.status is QuoteStatus.PULLED
    assert offline_dec.ts_ns == ev.ts_ns


def test_full_m1_to_m7_scorecard_passes_and_writes_json() -> None:
    scorecard = run_all_scorecards(
        capture_path=DEFAULT_CAPTURE_PATH,
        output_path=DEFAULT_SCORECARD_PATH,
        m1_frames=20_000,
        m2_seeds=50,
    )
    assert scorecard["all_passed"] is True
    assert DEFAULT_SCORECARD_PATH.exists()

    persisted = json.loads(DEFAULT_SCORECARD_PATH.read_text(encoding="utf-8"))
    assert persisted["all_passed"] is True
    metrics = persisted["metrics"]
    for key in (
        "M1_steady_state_throughput",
        "M2_chaos_dst_convergence",
        "M3_burst_memory_bound",
        "M4_hol_isolation",
        "M5_clickhouse_tier2_warm_store",
        "M6_zero_ns_quote_pull",
        "M7_replay_equivalence",
    ):
        assert metrics[key]["passed"] is True
