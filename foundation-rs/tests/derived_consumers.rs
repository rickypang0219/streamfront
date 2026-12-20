use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use foundation_rs::{
    AdversarialNetwork, ChaosConfig, Epoch, FetchRange, IntervalSet, NetConfig, NetServerNode,
    NetTopicMux, NodeInput, Policy, ProdNetNode, SeqNum, ServerNode, StreamEvent, StreamHealth,
    SyncAck, TimestampNs, TopicClient, TopicKey, WarmStore,
};

const fn make_topic(origin: &'static str, symbol: &'static str) -> TopicKey {
    TopicKey {
        origin,
        exchange: "SHFE",
        symbol,
        kind: "tick",
    }
}

type WarmRowMap = BTreeMap<(Epoch, TopicKey, SeqNum), StreamEvent<i64>>;

/// Models `vicuna-bloomberg`'s `ReplacingMergeTree` keyed by `(epoch, topic, seqnum)`.
#[derive(Clone, Default)]
struct MockClickHouseWarmStore {
    inner: Arc<Mutex<WarmRowMap>>,
}

impl MockClickHouseWarmStore {
    fn new() -> Self {
        Self::default()
    }

    fn flush_batch(&self, events: impl IntoIterator<Item = StreamEvent<i64>>) {
        let mut guard = self.inner.lock().expect("lock poisoned");
        for ev in events {
            guard.insert((ev.id.epoch, ev.id.topic, ev.id.seqnum), ev);
        }
    }

    fn len(&self) -> usize {
        self.inner.lock().expect("lock poisoned").len()
    }
}

impl WarmStore<i64> for MockClickHouseWarmStore {
    fn read_range(&self, request: FetchRange) -> Vec<StreamEvent<i64>> {
        let guard = self.inner.lock().expect("lock poisoned");
        let mut out = Vec::new();
        for s in request.start.0..=request.end.0 {
            if let Some(ev) = guard.get(&(request.epoch, request.topic, SeqNum(s))) {
                out.push(ev.clone());
            }
        }
        out
    }

    fn coverage(&self, epoch: Epoch, topic: TopicKey) -> IntervalSet {
        let guard = self.inner.lock().expect("lock poisoned");
        let mut set = IntervalSet::new();
        for (e, t, seq) in guard.keys() {
            if *e == epoch && *t == topic {
                set.insert(*seq, *seq);
            }
        }
        set
    }

    fn reclaim_verified(&mut self, ack: SyncAck) -> u64 {
        let mut guard = self.inner.lock().expect("lock poisoned");
        let to_remove: Vec<_> = guard
            .keys()
            .filter(|(e, t, s)| *e == ack.epoch && *t == ack.topic && *s <= ack.verified_up_to)
            .copied()
            .collect();
        let count = u64::try_from(to_remove.len()).unwrap_or(0);
        for key in to_remove {
            guard.remove(&key);
        }
        count
    }
}

#[test]
fn clickhouse_warm_store_batch_flush_tiered_fetch_and_ack_before_drop() {
    let t = make_topic("SZ", "CU2505");
    let store = MockClickHouseWarmStore::new();
    let mut capture_client = TopicClient::new(t, Policy::Unordered);
    let mut server = ServerNode::new(Epoch(1), t, 2, 2); // RAM capacity = 4

    // Publish 10 events; evict 1..=6 from RAM while flushing 1..=8 via Unordered TopicClient
    let mut batch = Vec::new();
    for i in 1..=10_i64 {
        let ev = server.publish(TimestampNs(i * 100), i * 10);
        if i <= 8 {
            let step = capture_client.on_event(ev);
            assert!(step.action.is_ok());
            batch.extend(step.emitted.into_iter().map(|env| env.event));
        }
    }
    // Simulate out-of-order duplicate flush into ReplacingMergeTree
    if let Some(first) = batch.first().cloned() {
        batch.push(first);
    }
    store.flush_batch(batch);
    assert_eq!(store.len(), 8);

    server.attach_warm_store(Box::new(store.clone()));

    // Tier-2 fetch seamlessly glues warm store (1..=6) + RAM (7..=10)
    let reply = server.fetch(FetchRange {
        epoch: Epoch(1),
        topic: t,
        start: SeqNum(1),
        end: SeqNum(10),
    });
    let payloads: Vec<i64> = reply.events.iter().map(|e| e.payload).collect();
    assert_eq!(payloads, vec![10, 20, 30, 40, 50, 60, 70, 80, 90, 100]);

    // EOD uncovered_within check + Ack-Before-Drop cleanup
    let cov = store.coverage(Epoch(1), t);
    assert_eq!(
        cov.uncovered_within(SeqNum(1), SeqNum(10)),
        vec![(SeqNum(9), SeqNum(10))]
    );

    let mut store_mut = store;
    let reclaimed = store_mut.reclaim_verified(SyncAck {
        epoch: Epoch(1),
        topic: t,
        verified_up_to: SeqNum(6),
        verified_at_ns: TimestampNs(1_000),
    });
    assert_eq!(reclaimed, 6);
    assert_eq!(store_mut.len(), 2);
}

fn drive_mux_step(
    mux: &mut NetTopicMux<i64>,
    wan: &mut AdversarialNetwork<i64>,
    server: &NetServerNode<i64>,
    store: &MockClickHouseWarmStore,
    now_ns: i64,
) {
    for inp in wan.poll_deliveries(now_ns) {
        let step = mux.step(now_ns, inp);
        store.flush_batch(step.emitted.into_iter().map(|e| e.event));
        wan.process_cmds(now_ns, step.cmds, server);
    }
    let tick = mux.step(now_ns, NodeInput::Tick);
    store.flush_batch(tick.emitted.into_iter().map(|e| e.event));
    wan.process_cmds(now_ns, tick.cmds, server);
}

#[test]
fn multi_region_sz_to_sgp_selective_subscription_and_eod_sync() {
    const SYMBOLS: [&str; 20] = [
        "SYM01", "SYM02", "SYM03", "SYM04", "SYM05", "SYM06", "SYM07", "SYM08", "SYM09", "SYM10",
        "SYM11", "SYM12", "SYM13", "SYM14", "SYM15", "SYM16", "SYM17", "SYM18", "SYM19", "SYM20",
    ];

    let sz_store = MockClickHouseWarmStore::new();
    let mut sz_server = NetServerNode::new();
    let mut topics = Vec::with_capacity(20);

    for sym in SYMBOLS {
        let t = make_topic("SZ", sym);
        topics.push(t);
        let srv = ServerNode::new(Epoch(1), t, 2, 2).with_warm_store(Box::new(sz_store.clone()));
        sz_server.register_topic(srv);
    }

    // SGP subscribes live only to 2 active symbols over NetTopicMux across an unstable WAN
    let active_a = topics[0];
    let active_b = topics[1];
    let cfg = NetConfig {
        connect_timeout_ns: 50_000_000,
        liveness_ttl_ns: 400_000_000,
        base_backoff_ns: 10_000_000,
        max_backoff_ns: 50_000_000,
        fetch_timeout_ns: 60_000_000,
        max_fetch_retries: 2,
        max_fetch_chunk: 5,
        max_pending_events: 16,
    };
    let mut mux = NetTopicMux::new(cfg);
    mux.register(active_a, Policy::Ordered, None);
    mux.register(active_b, Policy::Ordered, None);

    let mut wan = AdversarialNetwork::new(42, ChaosConfig::default());
    let sgp_store = MockClickHouseWarmStore::new();
    let mut now_ns = 0_i64;

    // SZ captures 10 events per symbol locally into MockClickHouseWarmStore,
    // while streaming the 2 active symbols live over the unstable WAN.
    for seq in 1..=10_i64 {
        now_ns += 20_000_000;
        let mut local_batch = Vec::new();
        for &t in &topics {
            let ev = sz_server
                .publish(t, TimestampNs(seq * 100), seq * 10)
                .expect("topic registered");
            local_batch.push(ev.clone());
            if t == active_a || t == active_b {
                wan.broadcast_event(now_ns, ev);
            }
        }
        sz_store.flush_batch(local_batch);
        drive_mux_step(&mut mux, &mut wan, &sz_server, &sgp_store, now_ns);
    }

    // Heal WAN so active symbols finish live catchup
    wan.set_chaos(ChaosConfig::lossless());
    for _ in 0..40 {
        now_ns += 20_000_000;
        for t in [active_a, active_b] {
            if let Some(hb) = sz_server.heartbeat(t, TimestampNs(now_ns)) {
                wan.broadcast_heartbeat(now_ns, hb);
            }
        }
        drive_mux_step(&mut mux, &mut wan, &sz_server, &sgp_store, now_ns);
        if mux.overall_health() == StreamHealth::Healthy
            && mux.delivered_up_to(active_a) == Some(SeqNum(10))
            && mux.delivered_up_to(active_b) == Some(SeqNum(10))
        {
            break;
        }
    }

    // EOD sync pulls ONLY uncovered ranges across all 20 symbols
    let mut eod_pulled_events = 0_usize;
    for &t in &topics {
        let cov = sgp_store.coverage(Epoch(1), t);
        let uncovered = cov.uncovered_within(SeqNum(1), SeqNum(10));
        if t == active_a || t == active_b {
            assert!(
                uncovered.is_empty(),
                "active symbol {t:?} should already be 100% covered"
            );
        } else {
            assert_eq!(uncovered, vec![(SeqNum(1), SeqNum(10))]);
        }
        let sz_node = sz_server.topic(t).expect("sz topic");
        for (start, end) in uncovered {
            let reply = sz_node.fetch(FetchRange {
                epoch: Epoch(1),
                topic: t,
                start,
                end,
            });
            eod_pulled_events += reply.events.len();
            sgp_store.flush_batch(reply.events);
        }
    }

    assert_eq!(eod_pulled_events, 18 * 10);
    assert_eq!(sgp_store.len(), 20 * 10);
}

/// External derived application: `GaloisAsOfLog` + `CopperSpread` + `RollingZScore` + `SignalGate`.
struct DerivedFactorApp {
    cn_prices: BTreeMap<TimestampNs, i64>,
    us_prices: BTreeMap<TimestampNs, i64>,
    last_joined_ts: Option<TimestampNs>,
    spread_history: Vec<i64>,
    z_scores: Vec<f64>,
}

impl DerivedFactorApp {
    fn new() -> Self {
        Self {
            cn_prices: BTreeMap::new(),
            us_prices: BTreeMap::new(),
            last_joined_ts: None,
            spread_history: Vec::new(),
            z_scores: Vec::new(),
        }
    }

    fn ingest(&mut self, is_cn: bool, ev: &StreamEvent<i64>) {
        if is_cn {
            self.cn_prices.insert(ev.ts_ns, ev.payload);
        } else {
            self.us_prices.insert(ev.ts_ns, ev.payload);
        }
    }

    /// `SignalGate`: freezes at `0ns` advance when `health_a.meet(health_b) != Healthy`.
    fn try_advance(&mut self, health_a: StreamHealth, health_b: StreamHealth) {
        if health_a.meet(health_b) != StreamHealth::Healthy {
            return;
        }
        let mut ready_ts: Vec<TimestampNs> = self
            .cn_prices
            .keys()
            .filter(|ts| self.us_prices.contains_key(ts))
            .filter(|ts| self.last_joined_ts.is_none_or(|prev| **ts > prev))
            .copied()
            .collect();
        ready_ts.sort();

        for ts in ready_ts {
            let cn = self.cn_prices[&ts];
            let us = self.us_prices[&ts];
            let spread = cn - us;
            self.last_joined_ts = Some(ts);

            if self.spread_history.len() >= 8 {
                let window = &self.spread_history[self.spread_history.len() - 8..];
                let n = 8.0_f64;
                let mean = window
                    .iter()
                    .map(|&x| f64::from(i32::try_from(x).unwrap_or(0)))
                    .sum::<f64>()
                    / n;
                let var = window
                    .iter()
                    .map(|&x| {
                        let d = f64::from(i32::try_from(x).unwrap_or(0)) - mean;
                        d * d
                    })
                    .sum::<f64>()
                    / n;
                let std = var.sqrt();
                let z = (f64::from(i32::try_from(spread).unwrap_or(0)) - mean) / std;
                self.z_scores.push(z);
            }
            self.spread_history.push(spread);
        }
    }
}

fn drive_leg(
    node: &mut ProdNetNode<i64>,
    net: &mut AdversarialNetwork<i64>,
    server: &NetServerNode<i64>,
    now_ns: i64,
    is_cn: bool,
    app: &mut DerivedFactorApp,
) {
    for inp in net.poll_deliveries(now_ns) {
        let step = node.step(now_ns, inp);
        for env in &step.emitted {
            app.ingest(is_cn, &env.event);
        }
        net.process_cmds(now_ns, step.cmds, server);
    }
    let tick = node.step(now_ns, NodeInput::Tick);
    for env in &tick.emitted {
        app.ingest(is_cn, &env.event);
    }
    net.process_cmds(now_ns, tick.cmds, server);
}

fn run_dual_wan_seed(
    seed: u64,
    cfg: NetConfig,
    cn_ticks: &[i64; 9],
    us_ticks: &[i64; 9],
    baseline: &DerivedFactorApp,
    expected_z: f64,
) {
    let cn_topic = make_topic("SZ", "CU_CN");
    let us_topic = make_topic("NY", "HG_US");
    let mut srv_cn = NetServerNode::new();
    srv_cn.register_topic(ServerNode::new(Epoch(1), cn_topic, 16, 16));
    let mut srv_us = NetServerNode::new();
    srv_us.register_topic(ServerNode::new(Epoch(1), us_topic, 16, 16));

    let mut net_cn = AdversarialNetwork::new(seed, ChaosConfig::default());
    let mut net_us = AdversarialNetwork::new(seed.wrapping_add(10_000), ChaosConfig::default());
    let mut node_cn = ProdNetNode::new(cfg, cn_topic, Policy::Ordered);
    let mut node_us = ProdNetNode::new(cfg, us_topic, Policy::Ordered);
    let mut app = DerivedFactorApp::new();
    let mut now_ns = 0_i64;

    for idx in 0..9 {
        now_ns += 20_000_000;
        let ts = TimestampNs(i64::try_from(idx + 1).unwrap_or(0) * 1_000);
        let ev_cn = srv_cn.publish(cn_topic, ts, cn_ticks[idx]).unwrap();
        let ev_us = srv_us.publish(us_topic, ts, us_ticks[idx]).unwrap();
        net_cn.broadcast_event(now_ns, ev_cn);
        net_us.broadcast_event(now_ns, ev_us);

        drive_leg(&mut node_cn, &mut net_cn, &srv_cn, now_ns, true, &mut app);
        drive_leg(&mut node_us, &mut net_us, &srv_us, now_ns, false, &mut app);
        app.try_advance(node_cn.health(), node_us.health());
    }

    net_cn.set_chaos(ChaosConfig::lossless());
    net_us.set_chaos(ChaosConfig::lossless());
    for _ in 0..80 {
        now_ns += 25_000_000;
        if let Some(hb) = srv_cn.heartbeat(cn_topic, TimestampNs(now_ns)) {
            net_cn.broadcast_heartbeat(now_ns, hb);
        }
        if let Some(hb) = srv_us.heartbeat(us_topic, TimestampNs(now_ns)) {
            net_us.broadcast_heartbeat(now_ns, hb);
        }
        drive_leg(&mut node_cn, &mut net_cn, &srv_cn, now_ns, true, &mut app);
        drive_leg(&mut node_us, &mut net_us, &srv_us, now_ns, false, &mut app);
        app.try_advance(node_cn.health(), node_us.health());
        if app.z_scores.len() == 1
            && node_cn.health().meet(node_us.health()) == StreamHealth::Healthy
        {
            break;
        }
    }

    assert_eq!(
        app.spread_history, baseline.spread_history,
        "seed {seed} spread mismatch"
    );
    assert_eq!(app.z_scores.len(), 1, "seed {seed} missing Z(#9)");
    assert!(
        (app.z_scores[0] - expected_z).abs() < 1e-12,
        "seed {seed} Z(#9) mismatch: {} vs {}",
        app.z_scores[0],
        expected_z
    );
}

#[test]
fn dual_wan_cn_us_derived_factor_100_seed_equivalence() {
    let cn_topic = make_topic("SZ", "CU_CN");
    let us_topic = make_topic("NY", "HG_US");

    // 9-tick CopperSpread: [1, -1, 0, 0, 1, -1, 0, 0, 4] -> Z(#9) = 4*sqrt(2)
    let cn_ticks: [i64; 9] = [101, 99, 100, 100, 101, 99, 100, 100, 104];
    let us_ticks: [i64; 9] = [100, 100, 100, 100, 100, 100, 100, 100, 100];

    let cfg = NetConfig {
        connect_timeout_ns: 50_000_000,
        liveness_ttl_ns: 300_000_000,
        base_backoff_ns: 10_000_000,
        max_backoff_ns: 50_000_000,
        fetch_timeout_ns: 60_000_000,
        max_fetch_retries: 2,
        max_fetch_chunk: 4,
        max_pending_events: 16,
    };

    // Uninterrupted baseline
    let mut baseline = DerivedFactorApp::new();
    let mut cn_base = ServerNode::new(Epoch(1), cn_topic, 16, 16);
    let mut us_base = ServerNode::new(Epoch(1), us_topic, 16, 16);
    for idx in 0..9 {
        let ts = TimestampNs(i64::try_from(idx + 1).unwrap_or(0) * 1_000);
        let ev_cn = cn_base.publish(ts, cn_ticks[idx]);
        let ev_us = us_base.publish(ts, us_ticks[idx]);
        baseline.ingest(true, &ev_cn);
        baseline.ingest(false, &ev_us);
        baseline.try_advance(StreamHealth::Healthy, StreamHealth::Healthy);
    }
    assert_eq!(baseline.z_scores.len(), 1);
    let expected_z = 4.0_f64 * 2.0_f64.sqrt();
    assert!((baseline.z_scores[0] - expected_z).abs() < 1e-12);

    // Verify 0ns freeze when health_a.meet(health_b) != Healthy
    let mut frozen_check = DerivedFactorApp::new();
    let ev_a = StreamEvent {
        id: foundation_rs::EventId {
            epoch: Epoch(1),
            topic: cn_topic,
            seqnum: SeqNum(1),
        },
        ts_ns: TimestampNs(1_000),
        payload: 101,
    };
    let ev_b = StreamEvent {
        id: foundation_rs::EventId {
            epoch: Epoch(1),
            topic: us_topic,
            seqnum: SeqNum(1),
        },
        ts_ns: TimestampNs(1_000),
        payload: 100,
    };
    frozen_check.ingest(true, &ev_a);
    frozen_check.ingest(false, &ev_b);
    frozen_check.try_advance(StreamHealth::Healthy, StreamHealth::Syncing);
    assert_eq!(frozen_check.last_joined_ts, None);

    // 100-seed dual-WAN chaos-healed equivalence
    for seed in 1..=100_u64 {
        run_dual_wan_seed(seed, cfg, &cn_ticks, &us_ticks, &baseline, expected_z);
    }
}
