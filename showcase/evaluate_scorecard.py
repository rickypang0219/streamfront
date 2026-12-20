"""Measure ordered recovery and example strategy behaviour on a supplied fixture."""

import json
import os
import time
from collections.abc import Callable
from dataclasses import asdict
from pathlib import Path

from foundation_model import (
    AdversarialNetwork,
    ChaosConfig,
    ConnClosed,
    ConnOpened,
    EmissionMode,
    Envelope,
    EventId,
    FetchRange,
    FetchReply,
    FetchReplyMsg,
    FetchRpcReq,
    NetConfig,
    NetServerNode,
    NetTopicMux,
    NodeStep,
    Policy,
    ProdNetNode,
    RxWire,
    SendWire,
    ServerNode,
    SignalProcessor,
    SplitMix64,
    StreamEvent,
    StreamHealth,
    SubAck,
    SyncAck,
    Tick,
    TopicClient,
    WireEvent,
    WireHeartbeat,
)

from .clickhouse_store import ClickHouseWarmStore
from .crypto_adaptor import (
    DEFAULT_CAPTURE_PATH,
    DepthSnapshot,
    MarketTick,
    TradeTick,
    load_live_capture,
    topic_for_tick,
)
from .quant_mm import MicrostructureMMEngine, MMConfig, QuoteDecision, QuoteStatus

DEFAULT_SCORECARD_PATH = Path(__file__).resolve().parent / "scorecard_python.json"


def _split_capture(
    ticks: tuple[MarketTick, ...],
) -> tuple[tuple[DepthSnapshot, ...], tuple[TradeTick, ...]]:
    depths = tuple(t for t in ticks if isinstance(t, DepthSnapshot))
    trades = tuple(t for t in ticks if isinstance(t, TradeTick))
    return depths, trades


def _chaos_net_config() -> NetConfig:
    return NetConfig(
        connect_timeout_ns=200_000_000,
        liveness_ttl_ns=600_000_000,
        fetch_timeout_ns=150_000_000,
        max_fetch_retries=2,
        max_fetch_chunk=32,
        max_pending_window=512,
        backoff_base_ns=20_000_000,
        backoff_max_ns=200_000_000,
    )


def evaluate_m1_throughput(
    depths: tuple[DepthSnapshot, ...],
    *,
    num_frames: int = 20_000,
) -> dict[str, object]:
    """M1: Steady-state LIVE throughput and latency over real BTC perps ticks."""
    topic = topic_for_tick(depths[0])
    node: ProdNetNode[MarketTick] = ProdNetNode(topic, Policy.ORDERED)
    _ = node.step(Tick(0))
    _ = node.step(ConnOpened(1, 10))
    _ = node.step(RxWire(1, SubAck(1, topic, 0), 20))

    n_depths = len(depths)
    base_ts = depths[0].event_ts_ns
    samples_ns: list[int] = []
    t_start = time.perf_counter_ns()
    for seq in range(1, num_frames + 1):
        tick: MarketTick = depths[(seq - 1) % n_depths]
        ev: StreamEvent[MarketTick] = StreamEvent(
            EventId(1, topic, seq), base_ts + seq * 1_000, tick
        )
        msg: RxWire[MarketTick] = RxWire(1, WireEvent(ev), base_ts + seq * 1_000)
        if seq % 20 == 0:
            t0 = time.perf_counter_ns()
            _ = node.step(msg)
            samples_ns.append(time.perf_counter_ns() - t0)
        else:
            _ = node.step(msg)
    elapsed_ns = max(1, time.perf_counter_ns() - t_start)

    samples_ns.sort()
    p99_idx = min(len(samples_ns) - 1, int(0.99 * len(samples_ns)))
    tel = node.telemetry
    elapsed_s = elapsed_ns / 1_000_000_000.0
    throughput_fps = num_frames / elapsed_s
    passed = tel.frames_emitted_live == num_frames and tel.duplicates_dropped == 0
    return {
        "frames_processed": num_frames,
        "elapsed_s": round(elapsed_s, 6),
        "throughput_fps": round(throughput_fps, 2),
        "avg_latency_us": round((elapsed_ns / num_frames) / 1_000.0, 3),
        "p99_latency_us": round(samples_ns[p99_idx] / 1_000.0, 3),
        "telemetry": asdict(tel),
        "passed": passed,
    }


def _connect_before_publish(
    node: ProdNetNode[MarketTick], net: AdversarialNetwork[MarketTick], tick_ns: int
) -> int | None:
    net.apply_cmds(node.step(Tick(0)).socket_cmds, 0)
    for now_ns in range(tick_ns, 30_000_000_000 + 1, tick_ns):
        for net_ev in [*net.step_network(now_ns), Tick(now_ns)]:
            step = node.step(net_ev)
            net.apply_cmds(step.socket_cmds, now_ns)
        if node.health is StreamHealth.HEALTHY:
            return now_ns
    return None


def _run_single_btc_chaos_seed(
    seed: int,
    depths: tuple[DepthSnapshot, ...],
    chaos: ChaosConfig,
    *,
    pre_connect: bool = False,
    observe: Callable[[NodeStep[MarketTick], ProdNetNode[MarketTick]], None] | None = None,
) -> tuple[bool, ProdNetNode[MarketTick], tuple[Envelope[MarketTick], ...]]:
    topic = topic_for_tick(depths[0])
    server: NetServerNode[MarketTick] = NetServerNode(epoch=1, page_size=64, max_pages=64)
    _ = server.register(topic)
    node: ProdNetNode[MarketTick] = ProdNetNode(topic, Policy.ORDERED, _chaos_net_config())
    net: AdversarialNetwork[MarketTick] = AdversarialNetwork(SplitMix64(seed), chaos, server)

    delivered: list[Envelope[MarketTick]] = []
    gap_seen = False
    tick_ns = 50_000_000
    now_ns = 0
    total = len(depths)

    if pre_connect:
        connected = _connect_before_publish(node, net, tick_ns)
        if connected is None:
            return False, node, ()
        now_ns = connected
        ev1 = server.publish(topic, depths[0].event_ts_ns, depths[0])
        s1 = node.step(RxWire(node.transport.conn_gen or 1, WireEvent(ev1), now_ns))
        delivered.extend(s1.emitted)
        if observe is not None:
            observe(s1, node)
        start_idx = 1
    else:
        start_idx = 0

    for idx in range(start_idx, total + 160):
        now_ns += tick_ns
        if idx == total:
            net.chaos = ChaosConfig(0.0, 0.0, 0.0, 0.0, 0.0, 0.0)
        if idx < total:
            ev = server.publish(topic, depths[idx].event_ts_ns, depths[idx])
            net.broadcast_wire(WireEvent(ev), now_ns)
        elif idx % 4 == 0:
            hb = server.heartbeat(topic, now_ns)
            net.broadcast_wire(WireHeartbeat(hb), now_ns)

        for net_ev in [*net.step_network(now_ns), Tick(now_ns)]:
            step = node.step(net_ev)
            net.apply_cmds(step.socket_cmds, now_ns)
            delivered.extend(step.emitted)
            if observe is not None:
                observe(step, node)
            gap_seen |= step.gap is not None

    seqs = [env.event.id.seqnum for env in delivered]
    contiguous = seqs == list(range(1, total + 1))
    healthy_end = node.health is StreamHealth.HEALTHY
    return (not gap_seen and contiguous and healthy_end), node, tuple(delivered)


def evaluate_m2_chaos_dst(
    depths: tuple[DepthSnapshot, ...],
    *,
    num_seeds: int = 50,
) -> dict[str, object]:
    """M2: 50-seed adversarial chaos DST zero-loss convergence on BTC perpetual fixtures."""
    chaos = ChaosConfig(
        drop_prob=0.10,
        dup_prob=0.06,
        reorder_prob=0.15,
        disconnect_prob=0.02,
        blackhole_prob=0.01,
        fetch_drop_prob=0.08,
    )
    seeds_passed = 0
    total_dups = 0
    total_chunks = 0
    total_retries = 0
    total_reconnects = 0

    for seed in range(1, num_seeds + 1):
        ok, node, _ = _run_single_btc_chaos_seed(seed, depths, chaos)
        if ok:
            seeds_passed += 1
        tel = node.telemetry
        total_dups += tel.duplicates_dropped
        total_chunks += tel.fetch_chunks_sent
        total_retries += tel.fetch_retries
        total_reconnects += tel.reconnects

    return {
        "seeds_run": num_seeds,
        "seeds_passed": seeds_passed,
        "ticks_per_seed": len(depths),
        "zero_loss_rate": round(seeds_passed / num_seeds, 4),
        "total_duplicates_dropped": total_dups,
        "total_fetch_chunks_sent": total_chunks,
        "total_fetch_retries": total_retries,
        "total_reconnects": total_reconnects,
        "passed": seeds_passed == num_seeds,
    }


def evaluate_m3_burst_memory_bound(
    depths: tuple[DepthSnapshot, ...],
    *,
    burst_frames: int = 2_000,
    max_pending_window: int = 64,
) -> dict[str, object]:
    """M3: Burst flood pending window stays strictly bounded by max_pending_window."""
    topic = topic_for_tick(depths[0])
    cfg = NetConfig(max_pending_window=max_pending_window)
    node: ProdNetNode[MarketTick] = ProdNetNode(topic, Policy.ORDERED, cfg)
    _ = node.step(Tick(0))
    _ = node.step(ConnOpened(1, 10))
    _ = node.step(RxWire(1, SubAck(1, topic, 0), 20))
    base_ts = depths[0].event_ts_ns
    _ = node.step(RxWire(1, WireEvent(StreamEvent(EventId(1, topic, 1), base_ts, depths[0])), 30))

    n_depths = len(depths)
    for seq in range(3, burst_frames + 3):
        tick: MarketTick = depths[(seq - 1) % n_depths]
        ev: StreamEvent[MarketTick] = StreamEvent(
            EventId(1, topic, seq), base_ts + seq * 1_000, tick
        )
        _ = node.step(RxWire(1, WireEvent(ev), 30 + seq))

    peak = node.telemetry.peak_pending_len
    return {
        "burst_frames": burst_frames,
        "max_pending_window": max_pending_window,
        "peak_pending_len": peak,
        "final_pending_len": node.pending_len,
        "passed": peak == max_pending_window and node.pending_len == max_pending_window,
    }


def evaluate_m4_hol_isolation(
    depths: tuple[DepthSnapshot, ...],
    trades: tuple[TradeTick, ...],
) -> dict[str, object]:
    """M4: Multi-topic head-of-line isolation over a shared NetTopicMux."""
    depth_topic = topic_for_tick(depths[0])
    trade_topic = topic_for_tick(trades[0])
    mux: NetTopicMux[MarketTick] = NetTopicMux()
    _ = mux.register(depth_topic, Policy.ORDERED)
    _ = mux.register(trade_topic, Policy.ORDERED)

    _ = mux.step(Tick(0))
    _ = mux.step(ConnOpened(1, 10))
    _ = mux.step(RxWire(1, SubAck(1, depth_topic, 0), 20))
    _ = mux.step(RxWire(1, SubAck(1, trade_topic, 0), 20))
    _ = mux.step(
        RxWire(
            1,
            WireEvent(StreamEvent(EventId(1, depth_topic, 1), depths[0].event_ts_ns, depths[0])),
            25,
        )
    )
    _ = mux.step(
        RxWire(
            1,
            WireEvent(StreamEvent(EventId(1, trade_topic, 1), trades[0].event_ts_ns, trades[0])),
            25,
        )
    )

    gap_step = mux.step(
        RxWire(
            1,
            WireEvent(StreamEvent(EventId(1, trade_topic, 5), trades[4].event_ts_ns, trades[4])),
            30,
        )
    )
    cmd = gap_step.socket_cmds[0]
    if isinstance(cmd, SendWire) and isinstance(cmd.req, FetchRpcReq):
        evicted = FetchReplyMsg(cmd.req.req_id, FetchReply(cmd.req.range, ()))
        fault_step = mux.step(RxWire(1, evicted, 40))
    else:
        fault_step = gap_step

    live_emitted = 0
    for idx in range(1, 11):
        ev: StreamEvent[MarketTick] = StreamEvent(
            EventId(1, depth_topic, idx + 1), depths[idx].event_ts_ns, depths[idx]
        )
        step = mux.step(RxWire(1, WireEvent(ev), 50 + idx))
        live_emitted += len(step.emitted)

    trade_health = fault_step.health_by_topic[trade_topic]
    depth_health = mux.topic_fsm(depth_topic).health
    passed = (
        trade_health is StreamHealth.FAULTED
        and depth_health is StreamHealth.HEALTHY
        and live_emitted == 10
    )
    return {
        "isolated_live_emitted": live_emitted,
        "faulted_topic_health": trade_health.name,
        "healthy_topic_health": depth_health.name,
        "passed": passed,
    }


def evaluate_m5_clickhouse_tier2(
    depths: tuple[DepthSnapshot, ...],
    *,
    endpoint: str | None = None,
) -> dict[str, object]:
    """M5: ClickHouse WarmStore dedup, Tier-2 eviction recovery, EOD sync, and SyncAck reclaim."""
    topic = topic_for_tick(depths[0])
    store = ClickHouseWarmStore(endpoint=endpoint, timeout_s=2.0)
    if os.environ.get("REQUIRE_CLICKHOUSE_HTTP") == "1" and store.backend != "clickhouse_http":
        msg = f"REQUIRE_CLICKHOUSE_HTTP=1 but ClickHouse backend is {store.backend}"
        raise RuntimeError(msg)
    store.truncate()
    server: ServerNode[MarketTick] = ServerNode(
        epoch=1, topic=topic, page_size=4, max_pages=2, warm_store=store
    )
    unordered = TopicClient[MarketTick](topic, Policy.UNORDERED)

    published = [server.publish(t.event_ts_ns, t) for t in depths]
    _ = store.ingest_unordered(unordered, published, ingested_ns=1_000)
    # Re-ingest first 10 with newer ingested_ns to verify ReplacingMergeTree dedup.
    dup_inserted = store.ingest_unordered(unordered, published[:10], ingested_ns=2_000)

    ram_evicted = server.cache.first - 1
    reply = server.fetch(FetchRange(1, topic, 1, len(depths)))
    recovered = len(reply.events)

    peer = ClickHouseWarmStore(endpoint=endpoint, table="test_streamfront_recovery_peer")
    peer.truncate()
    prefix = FetchRange(1, topic, 1, 40)
    copied = peer.reconcile_from(store, prefix, ingested_ns=3_000)
    reclaimed = store.reclaim_after_verification(SyncAck(1, topic, 40, 9_999), destination=peer)
    missing_after_reclaim = store.missing_ranges(1, topic, 1, len(depths))
    passed = (
        dup_inserted == 0
        and ram_evicted > 0
        and server.warm_fetches >= 1
        and recovered == len(depths)
        and copied == reclaimed == 40
        and missing_after_reclaim == (FetchRange(1, topic, 1, 40),)
    )
    return {
        "backend": store.backend,
        "total_ticks": len(depths),
        "ram_evicted_ticks": ram_evicted,
        "warm_fetches": server.warm_fetches,
        "recovered_ticks": recovered,
        "verified_peer_rows": copied,
        "reclaimed_rows": reclaimed,
        "passed": passed,
    }


def evaluate_m6_zero_ns_quote_pull(
    depths: tuple[DepthSnapshot, ...],
) -> dict[str, object]:
    """M6 checks synchronous withdrawal and one decision at the recovered head."""
    topic = topic_for_tick(depths[0])
    node: ProdNetNode[MarketTick] = ProdNetNode(topic, Policy.ORDERED)
    mm = MicrostructureMMEngine(MMConfig(), initial_inventory=0.25)

    _ = node.step(Tick(0))
    _ = node.step(ConnOpened(1, 10))
    _ = node.step(RxWire(1, SubAck(1, topic, 0), 20))

    processor: SignalProcessor[MarketTick, QuoteDecision] = SignalProcessor(mm)
    decisions: list[QuoteDecision] = []
    for seq in range(1, 11):
        ev: StreamEvent[MarketTick] = StreamEvent(
            EventId(1, topic, seq), depths[seq - 1].event_ts_ns, depths[seq - 1]
        )
        step = node.step(RxWire(1, WireEvent(ev), 100 + seq))
        if (decision := processor.on_step(step, node, fresh=True)) is not None:
            decisions.append(decision)

    # The transition is synchronous. The supplied logical time cannot measure latency.
    disconnect_ts = 500
    disc_step = node.step(ConnClosed(1, disconnect_ts))
    halt_decision = mm.on_health_change(disconnect_ts, disc_step.health)
    before_repair = mm.evaluation_count

    # Recover 11..15, with 15 the only eligible state.
    _ = node.step(Tick(200_000_000))
    _ = node.step(ConnOpened(2, 200_000_010))
    sub_step = node.step(RxWire(2, SubAck(1, topic, 15), 200_000_020))
    cmd = sub_step.socket_cmds[0]
    if isinstance(cmd, SendWire) and isinstance(cmd.req, FetchRpcReq):
        replay_evs: tuple[StreamEvent[MarketTick], ...] = tuple(
            StreamEvent[MarketTick](EventId(1, topic, s), depths[s - 1].event_ts_ns, depths[s - 1])
            for s in range(11, 16)
        )
        rep_step = node.step(
            RxWire(
                2,
                FetchReplyMsg(cmd.req.req_id, FetchReply(cmd.req.range, replay_evs)),
                200_000_050,
            )
        )
        if (decision := processor.on_step(rep_step, node, fresh=True)) is not None:
            decisions.append(decision)

    unsafe_active = sum(
        1
        for d in decisions
        if d.status is QuoteStatus.ACTIVE
        and (d.health is not StreamHealth.HEALTHY or d.mode is EmissionMode.REPLAY_HISTORICAL)
    )
    first_active = next(d for d in decisions if d.status is QuoteStatus.ACTIVE)
    spread = (first_active.ask_px or 0.0) - (first_active.bid_px or 0.0)
    passed = (
        unsafe_active == 0
        and halt_decision.status is QuoteStatus.PULLED
        and mm.update_count == 15
        and mm.evaluation_count - before_repair == 1
        and decisions[-1].seqnum == 15
        and mm.active_count == 11
        and mm.pulled_count == 1
        and spread > 0.0
    )
    return {
        "total_decisions": len(decisions),
        "active_quotes": mm.active_count,
        "pulled_quotes": mm.pulled_count,
        "unsafe_active_quotes": unsafe_active,
        "timing_scope": "synchronous state transition only, no latency measurement",
        "withdrawal_in_same_step": halt_decision.status is QuoteStatus.PULLED,
        "state_updates": mm.update_count,
        "recovery_evaluations": mm.evaluation_count - before_repair,
        "recovery_head": decisions[-1].seqnum,
        "sample_obi5": round(first_active.obi5, 6),
        "sample_microprice": round(first_active.microprice, 6),
        "sample_spread": round(spread, 6),
        "passed": passed,
    }


def evaluate_m7_replay_equivalence(
    depths: tuple[DepthSnapshot, ...],
) -> dict[str, object]:
    """M7: Uninterrupted LIVE vs chaos-healed replay bit-exact MM state equivalence."""
    topic = topic_for_tick(depths[0])
    mm_clean = MicrostructureMMEngine(MMConfig(), initial_inventory=-0.5)
    clean_decisions: list[QuoteDecision] = []
    for seq, tick in enumerate(depths, start=1):
        ev: StreamEvent[MarketTick] = StreamEvent(EventId(1, topic, seq), tick.event_ts_ns, tick)
        env = Envelope(ev, EmissionMode.LIVE)
        if mm_clean.update_state(env):
            clean_decisions.append(mm_clean.evaluate_signal(env))

    chaos = ChaosConfig(
        drop_prob=0.10,
        dup_prob=0.06,
        reorder_prob=0.15,
        disconnect_prob=0.02,
        blackhole_prob=0.01,
        fetch_drop_prob=0.08,
    )
    mm_chaos = MicrostructureMMEngine(MMConfig(), initial_inventory=-0.5)
    processor: SignalProcessor[MarketTick, QuoteDecision] = SignalProcessor(mm_chaos)
    chaos_decisions: list[QuoteDecision] = []

    def observe(step: NodeStep[MarketTick], node: ProdNetNode[MarketTick]) -> None:
        if (decision := processor.on_step(step, node, fresh=True)) is not None:
            chaos_decisions.append(decision)

    ok, _, delivered = _run_single_btc_chaos_seed(
        7, depths, chaos, pre_connect=True, observe=observe
    )
    clean_by_seq = {d.seqnum: d for d in clean_decisions}
    max_mp_diff = 0.0
    max_obi_diff = 0.0
    max_res_diff = 0.0
    for d in chaos_decisions:
        ref = clean_by_seq[d.seqnum]
        max_mp_diff = max(max_mp_diff, abs(d.microprice - ref.microprice))
        max_obi_diff = max(max_obi_diff, abs(d.obi5 - ref.obi5))
        max_res_diff = max(max_res_diff, abs(d.reservation_price - ref.reservation_price))

    bit_exact = max_mp_diff == 0.0 and max_obi_diff == 0.0 and max_res_diff == 0.0
    passed = (
        ok
        and len(delivered) == mm_chaos.update_count == len(depths)
        and bool(chaos_decisions)
        and chaos_decisions[-1].seqnum == len(depths)
        and mm_chaos.sigma == mm_clean.sigma
        and bit_exact
    )
    return {
        "state_updates": mm_chaos.update_count,
        "decisions_compared": len(chaos_decisions),
        "max_microprice_diff": max_mp_diff,
        "max_obi5_diff": max_obi_diff,
        "max_reservation_diff": max_res_diff,
        "bit_exact_match": bit_exact,
        "passed": passed,
    }


def _persist_live_capture_to_clickhouse(
    depths: tuple[DepthSnapshot, ...],
    trades: tuple[TradeTick, ...],
    *,
    endpoint: str | None = None,
) -> None:
    store = ClickHouseWarmStore(endpoint=endpoint, timeout_s=2.0)
    store.truncate()
    depth_topic = topic_for_tick(depths[0])
    trade_topic = topic_for_tick(trades[0])
    depth_events: list[StreamEvent[MarketTick]] = [
        StreamEvent(EventId(1, depth_topic, seq), tick.event_ts_ns, tick)
        for seq, tick in enumerate(depths, start=1)
    ]
    trade_events: list[StreamEvent[MarketTick]] = [
        StreamEvent(EventId(1, trade_topic, seq), tick.event_ts_ns, tick)
        for seq, tick in enumerate(trades, start=1)
    ]
    _ = store.insert_batch(depth_events, ingested_ns=1_000)
    _ = store.insert_batch(trade_events, ingested_ns=1_000)


def run_all_scorecards(
    *,
    capture_path: Path = DEFAULT_CAPTURE_PATH,
    output_path: Path = DEFAULT_SCORECARD_PATH,
    m1_frames: int = 20_000,
    m2_seeds: int = 50,
    clickhouse_endpoint: str | None = None,
) -> dict[str, object]:
    """Run all M1-M7 evaluations and persist scorecard_python.json."""
    ticks = load_live_capture(capture_path)
    depths, trades = _split_capture(ticks)
    metrics: dict[str, dict[str, object]] = {
        "M1_steady_state_throughput": evaluate_m1_throughput(depths, num_frames=m1_frames),
        "M2_chaos_dst_convergence": evaluate_m2_chaos_dst(depths, num_seeds=m2_seeds),
        "M3_burst_memory_bound": evaluate_m3_burst_memory_bound(depths),
        "M4_hol_isolation": evaluate_m4_hol_isolation(depths, trades),
        "M5_clickhouse_tier2_warm_store": evaluate_m5_clickhouse_tier2(
            depths, endpoint=clickhouse_endpoint
        ),
        "M6_zero_ns_quote_pull": evaluate_m6_zero_ns_quote_pull(depths),
        "M7_replay_equivalence": evaluate_m7_replay_equivalence(depths),
    }
    _persist_live_capture_to_clickhouse(depths, trades, endpoint=clickhouse_endpoint)
    all_passed = all(bool(m["passed"]) for m in metrics.values())
    scorecard: dict[str, object] = {
        "language": "python",
        "dataset": capture_path.name,
        "dataset_records": len(ticks),
        "dataset_depths": len(depths),
        "dataset_trades": len(trades),
        "all_passed": all_passed,
        "metrics": metrics,
    }
    _ = output_path.write_text(json.dumps(scorecard, indent=2) + "\n", encoding="utf-8")
    return scorecard


if __name__ == "__main__":
    scorecard = run_all_scorecards()
    if not scorecard["all_passed"]:
        raise SystemExit(1)
