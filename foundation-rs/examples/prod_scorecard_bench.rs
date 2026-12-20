use std::collections::BTreeMap;
use std::fs;
use std::hint::black_box;
use std::path::Path;
use std::time::Instant;

use foundation_rs::{
    AdversarialNetwork, ChaosConfig, ConnGen, EmissionMode, Envelope, Epoch, EventId, FetchRange,
    IntervalSet, NetConfig, NetServerNode, NetTopicMux, NodeInput, NodeStep, Policy, ProdNetNode,
    SeqNum, ServerNode, SignalModel, SignalProcessor, SocketCmd, SplitMix64, StreamEvent,
    StreamHealth, SyncAck, TimestampNs, TopicKey, WarmStore, WireMsg, WireReq,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Side {
    Buy,
    Sell,
}

#[derive(Debug, Clone, Copy, PartialEq)]
struct DepthLevel {
    px: f64,
    qx: f64,
}

#[derive(Debug, Clone, PartialEq)]
struct TradeTick {
    event_ts_ns: i64,
    recv_ts_ns: i64,
    px: f64,
    qx: f64,
    side: Side,
}

#[derive(Debug, Clone, PartialEq)]
struct DepthTick {
    event_ts_ns: i64,
    recv_ts_ns: i64,
    px_bid: f64,
    qx_bid: f64,
    px_ask: f64,
    qx_ask: f64,
    bids: Vec<DepthLevel>,
    asks: Vec<DepthLevel>,
}

#[derive(Debug, Clone, PartialEq)]
enum MarketTick {
    Trade(TradeTick),
    Depth(DepthTick),
}

struct ParsedDataset {
    venue: String,
    total_records: usize,
    trades: Vec<TradeTick>,
    depths: Vec<DepthTick>,
}

fn find_json_value_start<'a>(line: &'a str, key: &str) -> Option<&'a str> {
    let needle = format!("\"{key}\"");
    let pos = line.find(&needle)?;
    let rest = &line[pos + needle.len()..];
    let colon = rest.find(':')?;
    Some(rest[colon + 1..].trim_start())
}

fn extract_str<'a>(line: &'a str, key: &str) -> Option<&'a str> {
    let rest = find_json_value_start(line, key)?;
    let rest = rest.strip_prefix('"')?;
    let end = rest.find('"')?;
    Some(&rest[..end])
}

fn extract_number_token<'a>(line: &'a str, key: &str) -> Option<&'a str> {
    let rest = find_json_value_start(line, key)?;
    let end = rest
        .find(|c: char| !matches!(c, '0'..='9' | '.' | '-' | '+' | 'e' | 'E'))
        .unwrap_or(rest.len());
    if end == 0 { None } else { Some(&rest[..end]) }
}

fn extract_i64(line: &str, key: &str) -> Option<i64> {
    extract_number_token(line, key)?.parse::<i64>().ok()
}

fn extract_f64(line: &str, key: &str) -> Option<f64> {
    extract_number_token(line, key)?.parse::<f64>().ok()
}

fn extract_levels(line: &str, key: &str) -> Vec<DepthLevel> {
    let Some(rest) = find_json_value_start(line, key) else {
        return Vec::new();
    };
    let Some(after_open) = rest.strip_prefix('[') else {
        return Vec::new();
    };
    let mut depth = 1_u32;
    let mut end_idx = 0_usize;
    for (idx, ch) in after_open.char_indices() {
        match ch {
            '[' => depth += 1,
            ']' => {
                depth -= 1;
                if depth == 0 {
                    end_idx = idx;
                    break;
                }
            }
            _ => {}
        }
    }
    let body = &after_open[..end_idx];
    let mut levels = Vec::new();
    let mut cursor = body;
    while let Some(open) = cursor.find('[') {
        let inside = &cursor[open + 1..];
        let Some(close) = inside.find(']') else {
            break;
        };
        let pair = &inside[..close];
        if let Some((px_s, qx_s)) = pair.split_once(',')
            && let (Ok(px), Ok(qx)) = (px_s.trim().parse::<f64>(), qx_s.trim().parse::<f64>())
        {
            levels.push(DepthLevel { px, qx });
        }
        cursor = &inside[close + 1..];
    }
    levels
}

fn load_btc_dataset(path: &Path) -> ParsedDataset {
    let raw = fs::read_to_string(path).expect("failed to read the configured BTC fixture");
    let mut venue = String::from("BINANCE");
    let mut trades = Vec::new();
    let mut depths = Vec::new();
    let mut total_records = 0_usize;

    for line in raw.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        total_records += 1;
        if let Some(ex) = extract_str(trimmed, "exchange_code") {
            venue = ex.to_string();
        }
        match extract_str(trimmed, "type") {
            Some("trade") => {
                let side = match extract_str(trimmed, "side") {
                    Some("buy") => Side::Buy,
                    _ => Side::Sell,
                };
                trades.push(TradeTick {
                    event_ts_ns: extract_i64(trimmed, "event_ts_ns").unwrap_or(0),
                    recv_ts_ns: extract_i64(trimmed, "recv_ts_ns").unwrap_or(0),
                    px: extract_f64(trimmed, "px").unwrap_or(0.0),
                    qx: extract_f64(trimmed, "qx").unwrap_or(0.0),
                    side,
                });
            }
            Some("depth") => {
                depths.push(DepthTick {
                    event_ts_ns: extract_i64(trimmed, "event_ts_ns").unwrap_or(0),
                    recv_ts_ns: extract_i64(trimmed, "recv_ts_ns").unwrap_or(0),
                    px_bid: extract_f64(trimmed, "px_bid").unwrap_or(0.0),
                    qx_bid: extract_f64(trimmed, "qx_bid").unwrap_or(0.0),
                    px_ask: extract_f64(trimmed, "px_ask").unwrap_or(0.0),
                    qx_ask: extract_f64(trimmed, "qx_ask").unwrap_or(0.0),
                    bids: extract_levels(trimmed, "bids"),
                    asks: extract_levels(trimmed, "asks"),
                });
            }
            _ => {}
        }
    }

    assert_eq!(total_records, 230, "expected 230 fixture records");
    assert_eq!(depths.len(), 80, "expected 80 depth5 snapshots");
    assert_eq!(trades.len(), 150, "expected 150 trades");

    let buy_trades = trades
        .iter()
        .filter(|t| {
            assert!(t.event_ts_ns > 0 && t.recv_ts_ns > 0 && t.px > 0.0 && t.qx > 0.0);
            t.side == Side::Buy
        })
        .count();
    assert!(buy_trades > 0 && buy_trades < trades.len());
    for d in &depths {
        assert!(d.event_ts_ns > 0 && d.recv_ts_ns > 0);
        for lvl in d.bids.iter().chain(d.asks.iter()) {
            assert!(lvl.px > 0.0 && lvl.qx > 0.0);
        }
    }

    ParsedDataset {
        venue,
        total_records,
        trades,
        depths,
    }
}

/// `ClickHouse` `ReplacingMergeTree`-style warm store deduplicating by `(source_ref=epoch, row_num=seqnum)`.
struct ClickHouseStyleWarmStore {
    rows: BTreeMap<(Epoch, TopicKey, SeqNum), StreamEvent<MarketTick>>,
}

impl ClickHouseStyleWarmStore {
    const fn new() -> Self {
        Self {
            rows: BTreeMap::new(),
        }
    }

    fn upsert(&mut self, event: StreamEvent<MarketTick>) {
        self.rows
            .insert((event.id.epoch, event.id.topic, event.id.seqnum), event);
    }
}

impl WarmStore<MarketTick> for ClickHouseStyleWarmStore {
    fn read_range(&self, request: FetchRange) -> Vec<StreamEvent<MarketTick>> {
        let mut out = Vec::new();
        for seq in request.start.0..=request.end.0 {
            if let Some(ev) = self.rows.get(&(request.epoch, request.topic, SeqNum(seq))) {
                out.push(ev.clone());
            }
        }
        out
    }

    fn coverage(&self, epoch: Epoch, topic: TopicKey) -> IntervalSet {
        let mut covered = IntervalSet::new();
        for (e, t, seq) in self.rows.keys() {
            if *e == epoch && *t == topic {
                covered.insert(*seq, *seq);
            }
        }
        covered
    }

    fn reclaim_verified(&mut self, ack: SyncAck) -> u64 {
        let to_drop: Vec<_> = self
            .rows
            .keys()
            .filter(|(e, t, s)| *e == ack.epoch && *t == ack.topic && *s <= ack.verified_up_to)
            .copied()
            .collect();
        let reclaimed = u64::try_from(to_drop.len()).unwrap_or(0);
        for key in to_drop {
            self.rows.remove(&key);
        }
        reclaimed
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum QuoteStatus {
    Active,
    Pulled,
}

#[derive(Debug, Clone, Copy)]
struct MMConfig {
    gamma: f64,
    kappa: f64,
    horizon_s: f64,
    ewma_alpha: f64,
    min_sigma: f64,
    obi_decay: f64,
    obi_levels: usize,
}

impl Default for MMConfig {
    fn default() -> Self {
        Self {
            gamma: 0.1,
            kappa: 1.5,
            horizon_s: 1.0,
            ewma_alpha: 0.15,
            min_sigma: 0.5,
            obi_decay: 0.5,
            obi_levels: 5,
        }
    }
}

#[derive(Debug, Clone, Copy)]
struct QuoteDecision {
    as_of: EventId,
    sigma: f64,
    status: QuoteStatus,
    obi5: f64,
    microprice: f64,
    mid_px: f64,
    reservation_px: f64,
    bid_px: Option<f64>,
    ask_px: Option<f64>,
}

fn compute_obi5(bids: &[DepthLevel], asks: &[DepthLevel], levels: usize, decay: f64) -> f64 {
    let mut bid_vol = 0.0_f64;
    let mut ask_vol = 0.0_f64;
    for idx in 0..levels {
        let idx_f = f64::from(u32::try_from(idx).unwrap_or(u32::MAX));
        let weight = (-decay * idx_f).exp();
        if let Some(level) = bids.get(idx) {
            bid_vol = weight.mul_add(level.qx, bid_vol);
        }
        if let Some(level) = asks.get(idx) {
            ask_vol = weight.mul_add(level.qx, ask_vol);
        }
    }
    let denom = bid_vol + ask_vol;
    if denom <= 0.0 {
        0.0
    } else {
        (bid_vol - ask_vol) / denom
    }
}

fn compute_microprice(px_bid: f64, qx_bid: f64, px_ask: f64, qx_ask: f64) -> f64 {
    let denom = qx_bid + qx_ask;
    if denom <= 0.0 {
        f64::midpoint(px_bid, px_ask)
    } else {
        qx_bid.mul_add(px_ask, qx_ask * px_bid) / denom
    }
}

fn compute_avellaneda_stoikov(
    microprice: f64,
    inventory: f64,
    sigma: f64,
    cfg: MMConfig,
) -> (f64, f64, f64) {
    let sigma_sq_tau = (sigma * sigma) * cfg.horizon_s;
    let reservation = (inventory * cfg.gamma).mul_add(-sigma_sq_tau, microprice);
    let spread = cfg.gamma.mul_add(
        sigma_sq_tau,
        (2.0 / cfg.gamma) * (1.0 + cfg.gamma / cfg.kappa).ln(),
    );
    let half_spread = 0.5 * spread;
    (
        reservation,
        reservation - half_spread,
        reservation + half_spread,
    )
}

#[cfg(test)]
struct QuoteObservation {
    status: QuoteStatus,
}

struct MicrostructureMMEngine {
    updates: u64,
    evaluations: u64,
    valid: bool,
    last_id: Option<EventId>,
    cfg: MMConfig,
    inventory: f64,
    last_price: Option<f64>,
    ewma_var: f64,
    obi5: f64,
    microprice: f64,
    mid_px: f64,
}

impl MicrostructureMMEngine {
    fn new(cfg: MMConfig, initial_inventory: f64) -> Self {
        Self {
            cfg,
            inventory: initial_inventory,
            updates: 0,
            evaluations: 0,
            valid: initial_inventory.is_finite(),
            last_id: None,
            last_price: None,
            ewma_var: cfg.min_sigma * cfg.min_sigma,
            obi5: 0.0,
            microprice: 0.0,
            mid_px: 0.0,
        }
    }

    fn sigma(&self) -> f64 {
        self.cfg.min_sigma.max(self.ewma_var.sqrt())
    }

    fn update_vol(&mut self, price: f64) {
        if let Some(prev) = self.last_price {
            let delta = price - prev;
            let alpha = self.cfg.ewma_alpha;
            self.ewma_var = (1.0 - alpha).mul_add(self.ewma_var, alpha * (delta * delta));
        }
        self.last_price = Some(price);
    }

    fn ingest_tick(&mut self, tick: &MarketTick) {
        match tick {
            MarketTick::Depth(d) => {
                self.obi5 = compute_obi5(&d.bids, &d.asks, self.cfg.obi_levels, self.cfg.obi_decay);
                self.microprice = compute_microprice(d.px_bid, d.qx_bid, d.px_ask, d.qx_ask);
                self.mid_px = f64::midpoint(d.px_bid, d.px_ask);
                self.update_vol(self.microprice);
            }
            MarketTick::Trade(t) => {
                self.microprice = t.px;
                self.mid_px = t.px;
                self.update_vol(t.px);
            }
        }
    }

    #[cfg(test)]
    fn on_envelope(
        &mut self,
        env: &Envelope<MarketTick>,
        health: StreamHealth,
    ) -> QuoteObservation {
        let id = env.event.id;
        let repeated = self.last_id.is_some_and(|last| {
            last.topic != id.topic || last.epoch != id.epoch || id.seqnum <= last.seqnum
        });
        if !repeated
            && self.update_state(env)
            && health == StreamHealth::Healthy
            && env.mode != EmissionMode::ReplayHistorical
        {
            return QuoteObservation {
                status: self.evaluate_signal(env).status,
            };
        }
        QuoteObservation {
            status: QuoteStatus::Pulled,
        }
    }

    fn on_health_change(&self, health: StreamHealth) -> Option<QuoteStatus> {
        (self.last_id.is_some() && health != StreamHealth::Healthy).then_some(QuoteStatus::Pulled)
    }
}

fn valid_tick(tick: &MarketTick) -> bool {
    let valid = |x: f64| x.is_finite() && x > 0.0;
    match tick {
        MarketTick::Depth(d) => {
            d.px_bid < d.px_ask
                && d.bids.first()
                    == Some(&DepthLevel {
                        px: d.px_bid,
                        qx: d.qx_bid,
                    })
                && d.asks.first()
                    == Some(&DepthLevel {
                        px: d.px_ask,
                        qx: d.qx_ask,
                    })
                && d.bids
                    .iter()
                    .chain(&d.asks)
                    .all(|l| valid(l.px) && valid(l.qx))
        }
        MarketTick::Trade(t) => valid(t.px) && valid(t.qx),
    }
}

impl SignalModel<MarketTick> for MicrostructureMMEngine {
    type Signal = QuoteDecision;

    fn update_state(&mut self, env: &Envelope<MarketTick>) -> bool {
        self.last_id = Some(env.event.id);
        self.updates += 1;
        self.valid &= valid_tick(&env.event.payload);
        if self.valid {
            self.ingest_tick(&env.event.payload);
            self.valid =
                self.microprice.is_finite() && self.obi5.is_finite() && self.ewma_var.is_finite();
        }
        self.valid
    }

    fn evaluate_signal(&mut self, env: &Envelope<MarketTick>) -> QuoteDecision {
        assert!(self.valid && self.last_id == Some(env.event.id));
        assert_ne!(env.mode, EmissionMode::ReplayHistorical);
        self.evaluations += 1;
        let sigma = self.sigma();
        let (reservation_px, bid, ask) =
            compute_avellaneda_stoikov(self.microprice, self.inventory, sigma, self.cfg);
        let valid = 0.0 < bid && bid < reservation_px && reservation_px < ask && ask.is_finite();
        QuoteDecision {
            as_of: env.event.id,
            sigma,
            status: if valid {
                QuoteStatus::Active
            } else {
                QuoteStatus::Pulled
            },
            obi5: self.obi5,
            microprice: self.microprice,
            mid_px: self.mid_px,
            reservation_px,
            bid_px: valid.then_some(bid),
            ask_px: valid.then_some(ask),
        }
    }
}

const fn topic_key(origin: &'static str, symbol: &'static str, kind: &'static str) -> TopicKey {
    TopicKey {
        origin,
        exchange: "BINANCE",
        symbol,
        kind,
    }
}

fn connect_node_direct<P>(node: &mut ProdNetNode<P>, topic: TopicKey, epoch: Epoch) -> ConnGen {
    let s1 = node.step(0, NodeInput::Tick);
    let conn = match s1.cmds.first() {
        Some(SocketCmd::Connect { conn }) => *conn,
        _ => panic!("expected Connect command"),
    };
    let s2 = node.step(1, NodeInput::ConnectOk { conn });
    let req_id = match s2.cmds.first() {
        Some(SocketCmd::Send(WireReq::Subscribe { req_id, .. })) => *req_id,
        _ => panic!("expected Subscribe command"),
    };
    let s3 = node.step(
        2,
        NodeInput::Wire(WireMsg::SubAck {
            conn,
            req_id,
            topic,
            epoch,
            head_seq: None,
        }),
    );
    assert_eq!(s3.health, StreamHealth::Healthy);
    conn
}

struct M1Result {
    frames: u64,
    elapsed_ms: f64,
    throughput_fps: f64,
    p50_ns: u64,
    p99_ns: u64,
    p999_ns: u64,
}

fn bench_m1_latency_throughput(depths: &[DepthTick]) -> M1Result {
    const FRAMES: usize = 200_000;
    let topic = topic_key("TKY", "BTC/USDT:USDT", "depth5");
    let epoch = Epoch(1);
    let base_ts = depths[0].event_ts_ns;

    // Pre-build cycled events so benchmark measures ProdNetNode FSM hot path cleanly.
    let mut events = Vec::with_capacity(FRAMES);
    for i in 0..FRAMES {
        let seq = u64::try_from(i + 1).expect("frame index fits u64");
        let ts = base_ts + i64::try_from(i).expect("frame index fits i64") * 1_000;
        let payload = MarketTick::Depth(depths[i % depths.len()].clone());
        events.push(StreamEvent {
            id: foundation_rs::EventId {
                epoch,
                topic,
                seqnum: SeqNum(seq),
            },
            ts_ns: TimestampNs(ts),
            payload,
        });
    }

    // Pass 1: clean tight loop for true throughput.
    let mut node_tp = ProdNetNode::new(NetConfig::default(), topic, Policy::Ordered);
    let conn_tp = connect_node_direct(&mut node_tp, topic, epoch);
    let events_tp = events.clone();
    let t0 = Instant::now();
    let mut emitted_tp = 0_u64;
    for (i, ev) in events_tp.into_iter().enumerate() {
        let now = 10 + i64::try_from(i).unwrap_or(0);
        let step = node_tp.step(
            now,
            NodeInput::Wire(WireMsg::Event {
                conn: conn_tp,
                event: ev,
            }),
        );
        emitted_tp += u64::try_from(step.emitted.len()).unwrap_or(0);
        black_box(&step.emitted);
    }
    let elapsed = t0.elapsed();
    assert_eq!(emitted_tp, u64::try_from(FRAMES).unwrap_or(0));
    let secs = elapsed.as_secs_f64();
    let elapsed_ms = secs * 1_000.0;
    let frames_f64 = f64::from(u32::try_from(FRAMES).expect("FRAMES fits u32"));
    let throughput_fps = frames_f64 / secs;

    // Pass 2: per-frame latency percentiles.
    let mut node_lat = ProdNetNode::new(NetConfig::default(), topic, Policy::Ordered);
    let conn_lat = connect_node_direct(&mut node_lat, topic, epoch);
    let mut latencies_ns = Vec::with_capacity(FRAMES);
    let mut emitted_lat = 0_u64;
    for (i, ev) in events.into_iter().enumerate() {
        let now = 10 + i64::try_from(i).unwrap_or(0);
        let f_start = Instant::now();
        let step = node_lat.step(
            now,
            NodeInput::Wire(WireMsg::Event {
                conn: conn_lat,
                event: ev,
            }),
        );
        let dt_ns = u64::try_from(f_start.elapsed().as_nanos()).unwrap_or(u64::MAX);
        latencies_ns.push(dt_ns);
        emitted_lat += u64::try_from(step.emitted.len()).unwrap_or(0);
        black_box(&step.emitted);
    }
    assert_eq!(emitted_lat, u64::try_from(FRAMES).unwrap_or(0));
    latencies_ns.sort_unstable();

    M1Result {
        frames: u64::try_from(FRAMES).unwrap_or(0),
        elapsed_ms,
        throughput_fps,
        p50_ns: latencies_ns[FRAMES * 50 / 100],
        p99_ns: latencies_ns[FRAMES * 99 / 100],
        p999_ns: latencies_ns[FRAMES * 999 / 1000],
    }
}

struct BaselineSnapshot {
    decisions: Vec<QuoteDecision>,
    final_mid_px: f64,
    final_microprice: f64,
    final_obi5: f64,
    final_as_reservation_px: f64,
    final_as_bid: f64,
    final_as_ask: f64,
}

fn compute_baseline(depths: &[DepthTick], trades: &[TradeTick]) -> BaselineSnapshot {
    // Sanity-check trade ingestion path on a disposable MM engine.
    let mut trade_mm = MicrostructureMMEngine::new(MMConfig::default(), 0.0);
    if let Some(first_trade) = trades.first() {
        trade_mm.ingest_tick(&MarketTick::Trade(first_trade.clone()));
        assert!(trade_mm.microprice > 0.0);
    }

    let topic = topic_key("TKY", "BTC/USDT:USDT", "depth5");
    let mut server = ServerNode::new(Epoch(1), topic, 64, 8);
    let mut mm = MicrostructureMMEngine::new(MMConfig::default(), 0.25);
    let mut decisions = Vec::with_capacity(depths.len());
    let mut prev_ts = 0_i64;

    for depth in depths {
        let ts = prev_ts.max(depth.event_ts_ns);
        prev_ts = ts;
        let ev = server.publish(TimestampNs(ts), MarketTick::Depth(depth.clone()));
        let env = Envelope {
            event: ev,
            mode: EmissionMode::Live,
        };
        assert!(mm.update_state(&env));
        decisions.push(mm.evaluate_signal(&env));
    }

    let last = *decisions.last().expect("non-empty baseline");
    BaselineSnapshot {
        decisions,
        final_mid_px: last.mid_px,
        final_microprice: last.microprice,
        final_obi5: last.obi5,
        final_as_reservation_px: last.reservation_px,
        final_as_bid: last.bid_px.expect("baseline final quote active"),
        final_as_ask: last.ask_px.expect("baseline final quote active"),
    }
}

struct M2Result {
    seeds: u64,
    seeds_passed: u64,
    max_abs_reservation_price_drift: f64,
    max_abs_obi_drift: f64,
    max_abs_microprice_drift: f64,
    silent_gaps: u64,
}

struct M3Result {
    quotes_emitted_during_replay_or_unhealthy: u64,
    zombie_frames_leaked: u64,
}

struct ChaosSim {
    node: ProdNetNode<MarketTick>,
    net: AdversarialNetwork<MarketTick>,
    mm: SignalProcessor<MicrostructureMMEngine>,
    decisions: Vec<QuoteDecision>,
    seqs: Vec<u64>,
}

impl ChaosSim {
    fn drive(
        &mut self,
        now: i64,
        server: &NetServerNode<MarketTick>,
        unsafe_quotes: &mut u64,
        zombies: &mut u64,
    ) {
        for inp in self.net.poll_deliveries(now) {
            let is_zombie = match &inp {
                NodeInput::Wire(msg) => self.node.active_conn().is_some_and(|c| msg.conn() != c),
                _ => false,
            };
            let step = self.node.step(now, inp);
            if is_zombie && !step.emitted.is_empty() {
                *zombies += u64::try_from(step.emitted.len()).unwrap_or(0);
            }
            self.record_emitted(&step, unsafe_quotes);
            self.net.process_cmds(now, step.cmds, server);
        }
        let tick = self.node.step(now, NodeInput::Tick);
        if tick.health != StreamHealth::Healthy
            && self.mm.model().on_health_change(tick.health) == Some(QuoteStatus::Active)
        {
            *unsafe_quotes += 1;
        }
        self.record_emitted(&tick, unsafe_quotes);
        self.net.process_cmds(now, tick.cmds, server);
    }

    fn record_emitted(&mut self, step: &NodeStep<MarketTick>, unsafe_quotes: &mut u64) {
        self.seqs
            .extend(step.emitted.iter().map(|env| env.event.id.seqnum.0));
        if let Some(d) = self
            .mm
            .on_step(step, &self.node, true)
            .expect("ordered updates")
        {
            if Some(d.as_of) != self.node.current_head()
                || step.health != StreamHealth::Healthy
                || d.status != QuoteStatus::Active
            {
                *unsafe_quotes += 1;
            }
            self.decisions.push(d);
        }
    }
}

fn run_chaos_seed(
    seed: u64,
    depths: &[DepthTick],
    baseline: &[QuoteDecision],
    quotes_emitted_unsafe: &mut u64,
    zombie_leaked: &mut u64,
) -> (bool, f64, f64, f64, u64) {
    let topic = topic_key("TKY", "BTC/USDT:USDT", "depth5");
    let cfg = NetConfig {
        connect_timeout_ns: 200_000_000,
        liveness_ttl_ns: 600_000_000,
        base_backoff_ns: 20_000_000,
        max_backoff_ns: 200_000_000,
        fetch_timeout_ns: 150_000_000,
        max_fetch_retries: 2,
        max_fetch_chunk: 16,
        max_pending_events: 32,
    };
    let chaos = ChaosConfig {
        drop_bps: 2_000,
        dup_bps: 800,
        reorder_bps: 2_000,
        disconnect_bps: 250,
        blackhole_bps: 1_500,
        min_delay_ns: 1_000_000,
        max_delay_ns: 20_000_000,
    };

    let mut server = NetServerNode::new();
    server.register_topic(ServerNode::new(Epoch(1), topic, 64, 8));
    let mut sim = ChaosSim {
        node: ProdNetNode::new(cfg, topic, Policy::Ordered),
        net: AdversarialNetwork::new(seed, chaos),
        mm: SignalProcessor::new(MicrostructureMMEngine::new(MMConfig::default(), 0.25)),
        decisions: Vec::with_capacity(depths.len()),
        seqs: Vec::with_capacity(depths.len()),
    };

    let mut now_ns = 0_i64;
    let mut prev_ts = 0_i64;
    for _ in 0..5 {
        now_ns += 25_000_000;
        sim.drive(now_ns, &server, quotes_emitted_unsafe, zombie_leaked);
    }

    for (idx, depth) in depths.iter().enumerate() {
        now_ns += 50_000_000;
        prev_ts = prev_ts.max(depth.event_ts_ns);
        if let Some(ev) = server.publish(
            topic,
            TimestampNs(prev_ts),
            MarketTick::Depth(depth.clone()),
        ) {
            sim.net.broadcast_event(now_ns, ev.clone());
            if let Some(active) = sim.node.active_conn()
                && active.0 > 1
                && idx % 10 == 0
            {
                let stale = ConnGen(active.0 - 1);
                let step = sim.node.step(
                    now_ns,
                    NodeInput::Wire(WireMsg::Event {
                        conn: stale,
                        event: ev,
                    }),
                );
                if !step.emitted.is_empty() {
                    *zombie_leaked += u64::try_from(step.emitted.len()).unwrap_or(0);
                }
                sim.net.process_cmds(now_ns, step.cmds, &server);
            }
        }
        if idx % 5 == 0
            && let Some(hb) = server.heartbeat(topic, TimestampNs(prev_ts))
        {
            sim.net.broadcast_heartbeat(now_ns, hb);
        }
        sim.drive(now_ns, &server, quotes_emitted_unsafe, zombie_leaked);
    }

    sim.net.set_blackholed(false);
    sim.net.set_chaos(ChaosConfig::lossless());
    let target = SeqNum(u64::try_from(depths.len()).unwrap_or(0));
    for step_idx in 0..300 {
        if sim.node.delivered_up_to() == Some(target) && sim.node.health() == StreamHealth::Healthy
        {
            break;
        }
        now_ns += 50_000_000;
        if step_idx % 4 == 0
            && let Some(hb) = server.heartbeat(topic, TimestampNs(prev_ts))
        {
            sim.net.broadcast_heartbeat(now_ns, hb);
        }
        sim.drive(now_ns, &server, quotes_emitted_unsafe, zombie_leaked);
    }

    compare_run(&sim, target, baseline)
}

fn compare_run(
    sim: &ChaosSim,
    target: SeqNum,
    baseline: &[QuoteDecision],
) -> (bool, f64, f64, f64, u64) {
    let expected_seqs: Vec<u64> = (1..=target.0).collect();
    if sim.seqs != expected_seqs
        || sim.mm.model().updates != target.0
        || sim.decisions.last().map(|d| d.as_of.seqnum) != Some(target)
        || sim.mm.model().evaluations != u64::try_from(sim.decisions.len()).unwrap_or(u64::MAX)
    {
        return (false, f64::INFINITY, f64::INFINITY, f64::INFINITY, 1);
    }
    let (mut max_res, mut max_obi, mut max_micro) = (0.0_f64, 0.0_f64, 0.0_f64);
    for got in &sim.decisions {
        let want = &baseline[usize::try_from(got.as_of.seqnum.0 - 1).expect("index")];
        if got.sigma.to_bits() != want.sigma.to_bits()
            || got.bid_px != want.bid_px
            || got.ask_px != want.ask_px
        {
            return (false, f64::INFINITY, f64::INFINITY, f64::INFINITY, 1);
        }
        max_res = max_res.max((got.reservation_px - want.reservation_px).abs());
        max_obi = max_obi.max((got.obi5 - want.obi5).abs());
        max_micro = max_micro.max((got.microprice - want.microprice).abs());
    }
    let passed = sim.node.health() == StreamHealth::Healthy
        && max_res <= 1e-12
        && max_obi <= 1e-12
        && max_micro <= 1e-12;
    (passed, max_res, max_obi, max_micro, 0)
}

fn explicit_disconnect_replay_check(
    depths: &[DepthTick],
    quotes_emitted_unsafe: &mut u64,
    zombie_leaked: &mut u64,
) {
    let topic = topic_key("TKY", "BTC/USDT:USDT", "depth5");
    let epoch = Epoch(1);
    let mut server = ServerNode::new(epoch, topic, 64, 8);
    let mut node = ProdNetNode::new(NetConfig::default(), topic, Policy::Ordered);
    let mut mm = SignalProcessor::new(MicrostructureMMEngine::new(MMConfig::default(), 0.25));

    let conn1 = connect_node_direct(&mut node, topic, epoch);
    let mut prev_ts = 0_i64;
    let mut events = Vec::new();
    for depth in depths.iter().take(15) {
        let ts = prev_ts.max(depth.event_ts_ns);
        prev_ts = ts;
        events.push(server.publish(TimestampNs(ts), MarketTick::Depth(depth.clone())));
    }

    // Deliver 1..=5 live
    for (i, ev) in events.iter().take(5).enumerate() {
        let step = node.step(
            10 + i64::try_from(i).unwrap_or(0),
            NodeInput::Wire(WireMsg::Event {
                conn: conn1,
                event: ev.clone(),
            }),
        );
        let d = mm
            .on_step(&step, &node, true)
            .expect("ordered updates")
            .expect("live quote");
        assert_eq!(d.status, QuoteStatus::Active);
    }

    // Withdrawal is a separate action in the disconnect step.
    let disc = node.step(100, NodeInput::SocketClosed { conn: conn1 });
    assert_eq!(disc.health, StreamHealth::Offline);
    if mm.model().on_health_change(disc.health) != Some(QuoteStatus::Pulled) {
        *quotes_emitted_unsafe += 1;
    }

    // Reconnect on ConnGen(2) after backoff
    let t_reconn = 100 + NetConfig::default().base_backoff_ns;
    let s_conn = node.step(t_reconn, NodeInput::Tick);
    let conn2 = match s_conn.cmds.first() {
        Some(SocketCmd::Connect { conn }) => *conn,
        _ => panic!("expected reconnect Connect command"),
    };
    let s_ok = node.step(t_reconn + 1, NodeInput::ConnectOk { conn: conn2 });
    let sub_req = match s_ok.cmds.first() {
        Some(SocketCmd::Send(WireReq::Subscribe { req_id, .. })) => *req_id,
        _ => panic!("expected Subscribe after reconnect"),
    };

    // Inject zombie frame from conn1 while connected on conn2
    let z_step = node.step(
        t_reconn + 2,
        NodeInput::Wire(WireMsg::Event {
            conn: conn1,
            event: events[5].clone(),
        }),
    );
    if !z_step.emitted.is_empty() {
        *zombie_leaked += u64::try_from(z_step.emitted.len()).unwrap_or(0);
    }
    assert!(node.telemetry().zombie_gen_dropped >= 1);

    // SubAck reports head=15 -> enters CatchingUp and fetches 6..=15
    let s_ack = node.step(
        t_reconn + 3,
        NodeInput::Wire(WireMsg::SubAck {
            conn: conn2,
            req_id: sub_req,
            topic,
            epoch,
            head_seq: Some(SeqNum(15)),
        }),
    );
    assert_eq!(s_ack.health, StreamHealth::Syncing);
    let (fetch_req_id, fetch_range) = match s_ack.cmds.first() {
        Some(SocketCmd::Send(WireReq::Fetch { req_id, range, .. })) => (*req_id, *range),
        _ => panic!("expected Fetch for gap 6..=15"),
    };

    let reply = server.fetch(fetch_range);
    let s_rep = node.step(
        t_reconn + 4,
        NodeInput::Wire(WireMsg::FetchReply {
            conn: conn2,
            req_id: fetch_req_id,
            reply,
        }),
    );
    assert_eq!(s_rep.emitted.len(), 10);
    let before = mm.model().evaluations;
    let recovered = mm
        .on_step(&s_rep, &node, true)
        .expect("ordered updates")
        .expect("recovered quote");
    assert_eq!(mm.model().updates, 15);
    assert_eq!(mm.model().evaluations - before, 1);
    assert_eq!(recovered.as_of.seqnum, SeqNum(15));
}

fn bench_m2_m3_chaos_and_safety(
    depths: &[DepthTick],
    baseline: &[QuoteDecision],
) -> (M2Result, M3Result) {
    const SEEDS: u64 = 500;
    let mut seeds_passed = 0_u64;
    let mut max_res = 0.0_f64;
    let mut max_obi = 0.0_f64;
    let mut max_micro = 0.0_f64;
    let mut silent_gaps = 0_u64;
    let mut quotes_emitted_unsafe = 0_u64;
    let mut zombie_leaked = 0_u64;

    for seed in 1..=SEEDS {
        let (passed, r, o, m, gaps) = run_chaos_seed(
            seed,
            depths,
            baseline,
            &mut quotes_emitted_unsafe,
            &mut zombie_leaked,
        );
        if passed {
            seeds_passed += 1;
        }
        max_res = max_res.max(r);
        max_obi = max_obi.max(o);
        max_micro = max_micro.max(m);
        silent_gaps += gaps;
    }

    explicit_disconnect_replay_check(depths, &mut quotes_emitted_unsafe, &mut zombie_leaked);

    (
        M2Result {
            seeds: SEEDS,
            seeds_passed,
            max_abs_reservation_price_drift: max_res,
            max_abs_obi_drift: max_obi,
            max_abs_microprice_drift: max_micro,
            silent_gaps,
        },
        M3Result {
            quotes_emitted_during_replay_or_unhealthy: quotes_emitted_unsafe,
            zombie_frames_leaked: zombie_leaked,
        },
    )
}

struct M4Result {
    flood_frames: u64,
    max_pending_window: usize,
    peak_pending_len: usize,
    memory_ratio: f64,
    full_recovery: bool,
}

fn bench_m4_bounded_memory(depths: &[DepthTick]) -> M4Result {
    const FLOOD_FRAMES: usize = 50_000;
    const MAX_PENDING: usize = 64;
    const MAX_CHUNK: u64 = 32;

    let topic = topic_key("TKY", "BTC/USDT:USDT", "depth5");
    let epoch = Epoch(1);
    let cfg = NetConfig {
        max_pending_events: MAX_PENDING,
        max_fetch_chunk: MAX_CHUNK,
        ..NetConfig::default()
    };

    let mut server = ServerNode::new(epoch, topic, 1024, 64);
    let mut node = ProdNetNode::new(cfg, topic, Policy::Ordered);
    let conn = connect_node_direct(&mut node, topic, epoch);

    let base_ts = depths[0].event_ts_ns;
    let mut events = Vec::with_capacity(FLOOD_FRAMES);
    for i in 0..FLOOD_FRAMES {
        let ts = base_ts + i64::try_from(i).unwrap_or(0) * 1_000;
        let ev = server.publish(
            TimestampNs(ts),
            MarketTick::Depth(depths[i % depths.len()].clone()),
        );
        events.push(ev);
    }

    // Drop seq 1 and flood 2..=50_000 while transport fetch replies are frozen.
    let mut first_fetch_cmd = None;
    let mut now_ns = 10_i64;
    for ev in events.into_iter().skip(1) {
        now_ns += 1;
        let step = node.step(now_ns, NodeInput::Wire(WireMsg::Event { conn, event: ev }));
        if first_fetch_cmd.is_none() {
            for cmd in step.cmds {
                if let SocketCmd::Send(WireReq::Fetch { req_id, range, .. }) = cmd {
                    first_fetch_cmd = Some((req_id, range));
                }
            }
        }
    }

    let peak_pending_len = node.telemetry().peak_pending_len.max(node.pending_len());
    assert!(peak_pending_len <= MAX_PENDING);

    // Unfreeze: serve chunked FetchReplies until full recovery to seq 50_000.
    let mut next_fetch = first_fetch_cmd;
    let mut recovered = 0_u64;
    while let Some((req_id, range)) = next_fetch.take() {
        now_ns += 1;
        let reply = server.fetch(range);
        let step = node.step(
            now_ns,
            NodeInput::Wire(WireMsg::FetchReply {
                conn,
                req_id,
                reply,
            }),
        );
        recovered += u64::try_from(step.emitted.len()).unwrap_or(0);
        for cmd in step.cmds {
            if let SocketCmd::Send(WireReq::Fetch { req_id, range, .. }) = cmd {
                next_fetch = Some((req_id, range));
            }
        }
    }

    let target = SeqNum(u64::try_from(FLOOD_FRAMES).unwrap_or(0));
    let full_recovery = node.delivered_up_to() == Some(target)
        && node.health() == StreamHealth::Healthy
        && recovered == target.0;

    let peak_f64 = f64::from(u32::try_from(peak_pending_len).expect("peak fits u32"));
    let flood_f64 = f64::from(u32::try_from(FLOOD_FRAMES).expect("flood fits u32"));

    M4Result {
        flood_frames: target.0,
        max_pending_window: MAX_PENDING,
        peak_pending_len,
        memory_ratio: peak_f64 / flood_f64,
        full_recovery,
    }
}

struct M5Result {
    total_universe_frames: u64,
    live_wan_frames: u64,
    live_wan_egress_reduction_pct: f64,
    recovery_wire_amplification: f64,
    eod_duplicate_frames_sent: u64,
}

fn bench_m5_egress_efficiency(depths: &[DepthTick]) -> M5Result {
    const SYMBOLS: [&str; 20] = [
        "BTC", "ETH", "SOL", "BNB", "XRP", "DOGE", "ADA", "AVAX", "LINK", "DOT", "MATIC", "LTC",
        "UNI", "ATOM", "OP", "ARB", "APT", "SUI", "NEAR", "FIL",
    ];
    const TICKS_PER_SYMBOL: usize = 100;
    const ACTIVE_LIVE_COUNT: usize = 2;

    let epoch = Epoch(1);
    let base_ts = depths[0].event_ts_ns;
    let mut pop_servers = Vec::with_capacity(SYMBOLS.len());
    let mut sgp_coverage = Vec::with_capacity(SYMBOLS.len());

    let mut total_universe_frames = 0_u64;
    let mut live_wan_frames = 0_u64;

    for (sym_idx, &sym) in SYMBOLS.iter().enumerate() {
        let topic = topic_key("TKY", sym, "depth5");
        let mut srv = ServerNode::new(epoch, topic, 64, 4);
        let mut covered = IntervalSet::new();
        for tick_idx in 0..TICKS_PER_SYMBOL {
            let ts = base_ts + i64::try_from(tick_idx).unwrap_or(0) * 1_000;
            let ev = srv.publish(
                TimestampNs(ts),
                MarketTick::Depth(depths[tick_idx % depths.len()].clone()),
            );
            total_universe_frames += 1;
            if sym_idx < ACTIVE_LIVE_COUNT {
                covered.insert(ev.id.seqnum, ev.id.seqnum);
                live_wan_frames += 1;
            }
        }
        pop_servers.push(srv);
        sgp_coverage.push(covered);
    }

    // EOD differential sync using IntervalSet::uncovered_within
    let mut eod_frames_sent = 0_u64;
    let mut eod_duplicate_frames_sent = 0_u64;
    let end_seq = SeqNum(u64::try_from(TICKS_PER_SYMBOL).unwrap_or(0));

    for (srv, covered) in pop_servers.iter().zip(sgp_coverage.iter_mut()) {
        let missing = covered.uncovered_within(SeqNum(1), end_seq);
        for (start, end) in missing {
            let reply = srv.fetch(FetchRange {
                epoch,
                topic: srv.topic(),
                start,
                end,
            });
            for ev in reply.events {
                eod_frames_sent += 1;
                if covered.contains(ev.id.seqnum) {
                    eod_duplicate_frames_sent += 1;
                } else {
                    covered.insert(ev.id.seqnum, ev.id.seqnum);
                }
            }
        }
        assert_eq!(covered.uncovered_within(SeqNum(1), end_seq).len(), 0);
    }

    let total_f64 = f64::from(u32::try_from(total_universe_frames).expect("total fits u32"));
    let live_f64 = f64::from(u32::try_from(live_wan_frames).expect("live fits u32"));
    let sent_total_f64 =
        f64::from(u32::try_from(live_wan_frames + eod_frames_sent).expect("sent fits u32"));

    M5Result {
        total_universe_frames,
        live_wan_frames,
        live_wan_egress_reduction_pct: (1.0 - (live_f64 / total_f64)) * 100.0,
        recovery_wire_amplification: sent_total_f64 / total_f64,
        eod_duplicate_frames_sent,
    }
}

struct M6Result {
    btc_gaps_recovered: u64,
    sibling_delayed_or_blocked_frames: u64,
}

fn drain_mux_cmds(
    mux: &mut NetTopicMux<MarketTick>,
    server: &NetServerNode<MarketTick>,
    now_ns: &mut i64,
    mut cmds: Vec<SocketCmd>,
) {
    while let Some(cmd) = cmds.pop() {
        if let SocketCmd::Send(req) = cmd
            && let Some(rep) = server.handle_req(req)
        {
            *now_ns += 1;
            cmds.extend(mux.step(*now_ns, NodeInput::Wire(rep)).cmds);
        }
    }
}

fn bench_m6_hol_isolation(depths: &[DepthTick]) -> M6Result {
    let btc = topic_key("TKY", "BTC", "depth5");
    let eth = topic_key("TKY", "ETH", "depth5");
    let sol = topic_key("TKY", "SOL", "depth5");
    let epoch = Epoch(1);

    let mut server = NetServerNode::new();
    for topic in [btc, eth, sol] {
        server.register_topic(ServerNode::new(epoch, topic, 64, 4));
    }

    let mut mux = NetTopicMux::new(NetConfig::default());
    for topic in [btc, eth, sol] {
        mux.register(topic, Policy::Ordered, None);
    }

    let s1 = mux.step(0, NodeInput::Tick);
    let conn = match s1.cmds.first() {
        Some(SocketCmd::Connect { conn }) => *conn,
        _ => panic!("expected Connect on mux"),
    };
    let mut now_ns = 1_i64;
    let s2 = mux.step(now_ns, NodeInput::ConnectOk { conn });
    drain_mux_cmds(&mut mux, &server, &mut now_ns, s2.cmds);
    assert_eq!(mux.overall_health(), StreamHealth::Healthy);

    let mut rng = SplitMix64::new(42);
    let mut delayed_fetches: Vec<(usize, WireReq)> = Vec::new();
    let mut sibling_delayed_or_blocked_frames = 0_u64;
    let mut prev_ts = 0_i64;

    for (idx, depth) in depths.iter().enumerate() {
        let ts = prev_ts.max(depth.event_ts_ns);
        prev_ts = ts;

        let mut still_delayed = Vec::new();
        for (deliver_at, req) in delayed_fetches.drain(..) {
            if deliver_at <= idx {
                if let Some(reply) = server.handle_req(req) {
                    now_ns += 1;
                    let step = mux.step(now_ns, NodeInput::Wire(reply));
                    for cmd in step.cmds {
                        if let SocketCmd::Send(next_req) = cmd {
                            still_delayed.push((idx + 2, next_req));
                        }
                    }
                }
            } else {
                still_delayed.push((deliver_at, req));
            }
        }
        delayed_fetches = still_delayed;

        for sym_topic in [eth, sol] {
            let ev = server
                .publish(sym_topic, TimestampNs(ts), MarketTick::Depth(depth.clone()))
                .expect("topic registered");
            now_ns += 1;
            let step = mux.step(now_ns, NodeInput::Wire(WireMsg::Event { conn, event: ev }));
            let ok_immediate = step.emitted.len() == 1
                && step.emitted[0].mode == EmissionMode::Live
                && mux.health(sym_topic) == Some(StreamHealth::Healthy);
            if !ok_immediate {
                sibling_delayed_or_blocked_frames += 1;
            }
        }

        let btc_ev = server
            .publish(btc, TimestampNs(ts), MarketTick::Depth(depth.clone()))
            .expect("btc registered");
        if !rng.chance_bps(3_000) {
            now_ns += 1;
            let step = mux.step(
                now_ns,
                NodeInput::Wire(WireMsg::Event {
                    conn,
                    event: btc_ev,
                }),
            );
            for cmd in step.cmds {
                if let SocketCmd::Send(req) = cmd {
                    delayed_fetches.push((idx + 2, req));
                }
            }
        }
    }

    for (_, req) in delayed_fetches.drain(..) {
        drain_mux_cmds(&mut mux, &server, &mut now_ns, vec![SocketCmd::Send(req)]);
    }
    if let Some(hb) = server.heartbeat(btc, TimestampNs(prev_ts)) {
        now_ns += 1;
        let cmds = mux
            .step(now_ns, NodeInput::Wire(WireMsg::Heartbeat { conn, hb }))
            .cmds;
        drain_mux_cmds(&mut mux, &server, &mut now_ns, cmds);
    }

    let target = SeqNum(u64::try_from(depths.len()).unwrap_or(0));
    assert_eq!(mux.delivered_up_to(btc), Some(target));
    assert_eq!(mux.delivered_up_to(eth), Some(target));
    assert_eq!(mux.delivered_up_to(sol), Some(target));
    assert_eq!(mux.overall_health(), StreamHealth::Healthy);

    M6Result {
        btc_gaps_recovered: mux
            .topic_telemetry(btc)
            .expect("btc telemetry")
            .gaps_detected,
        sibling_delayed_or_blocked_frames,
    }
}

struct M7Result {
    ram_capacity_frames: u64,
    evicted_frames: u64,
    warm_store_fetches: u64,
    recovered_frames: u64,
    recovery_pct: f64,
}

fn bench_m7_tiered_deep_outage(depths: &[DepthTick]) -> M7Result {
    const PAGE_SIZE: usize = 4;
    const MAX_PAGES: usize = 2;
    let topic = topic_key("TKY", "BTC/USDT:USDT", "depth5");
    let epoch = Epoch(1);

    let mut server = ServerNode::new(epoch, topic, PAGE_SIZE, MAX_PAGES);
    let mut warm_store = ClickHouseStyleWarmStore::new();
    let mut prev_ts = 0_i64;

    for depth in depths {
        let ts = prev_ts.max(depth.event_ts_ns);
        prev_ts = ts;
        let ev = server.publish(TimestampNs(ts), MarketTick::Depth(depth.clone()));
        warm_store.upsert(ev);
    }

    let ram_first = server.ram_first().expect("ram non-empty");
    let evicted_frames = ram_first.0.saturating_sub(1);
    assert_eq!(evicted_frames, 72);

    server.attach_warm_store(Box::new(warm_store));

    let cfg = NetConfig {
        max_fetch_chunk: 80,
        ..NetConfig::default()
    };
    let mut node = ProdNetNode::new(cfg, topic, Policy::Ordered);
    let s1 = node.step(0, NodeInput::Tick);
    let conn = match s1.cmds.first() {
        Some(SocketCmd::Connect { conn }) => *conn,
        _ => panic!("expected Connect"),
    };
    let s2 = node.step(1, NodeInput::ConnectOk { conn });
    let sub_req = match s2.cmds.first() {
        Some(SocketCmd::Send(WireReq::Subscribe { req_id, .. })) => *req_id,
        _ => panic!("expected Subscribe"),
    };
    let s3 = node.step(
        2,
        NodeInput::Wire(WireMsg::SubAck {
            conn,
            req_id: sub_req,
            topic,
            epoch,
            head_seq: server.head_seq(),
        }),
    );

    let mut cmds = s3.cmds;
    let mut recovered_frames = 0_u64;
    let mut now_ns = 3_i64;
    while let Some(cmd) = cmds.pop() {
        if let SocketCmd::Send(WireReq::Fetch { req_id, range, .. }) = cmd {
            now_ns += 1;
            let reply = server.fetch(range);
            let step = node.step(
                now_ns,
                NodeInput::Wire(WireMsg::FetchReply {
                    conn,
                    req_id,
                    reply,
                }),
            );
            recovered_frames += u64::try_from(step.emitted.len()).unwrap_or(0);
            cmds.extend(step.cmds);
        }
    }

    let total = u64::try_from(depths.len()).unwrap_or(0);
    assert_eq!(recovered_frames, total);
    assert_eq!(node.health(), StreamHealth::Healthy);
    assert!(server.warm_fetches() >= 1);

    // Exercise SyncAck reclamation on ClickHouseStyleWarmStore.
    let reclaimed = server
        .warm_store_mut()
        .expect("warm store attached")
        .reclaim_verified(SyncAck {
            epoch,
            topic,
            verified_up_to: SeqNum(40),
            verified_at_ns: TimestampNs(prev_ts),
        });
    assert_eq!(reclaimed, 40);

    let rec_f64 = f64::from(u32::try_from(recovered_frames).expect("recovered fits u32"));
    let tot_f64 = f64::from(u32::try_from(total).expect("total fits u32"));

    M7Result {
        ram_capacity_frames: u64::try_from(PAGE_SIZE * MAX_PAGES).unwrap_or(0),
        evicted_frames,
        warm_store_fetches: server.warm_fetches(),
        recovered_frames,
        recovery_pct: (rec_f64 / tot_f64) * 100.0,
    }
}

struct ScorecardReport<'a> {
    dataset: &'a ParsedDataset,
    baseline: &'a BaselineSnapshot,
    m1: M1Result,
    m2: M2Result,
    m3: M3Result,
    m4: M4Result,
    m5: M5Result,
    m6: M6Result,
    m7: M7Result,
}

fn render_json(r: &ScorecardReport<'_>) -> String {
    let header = format!(
        "  \"language\": \"rust\",\n  \"sample_venue\": \"{}\",\n  \"sample_records\": {},\n  \"sample_depths\": {},\n  \"sample_trades\": {},\n  \"final_mid_px\": {:.6},\n  \"final_microprice\": {:.6},\n  \"final_obi5\": {:.6},\n  \"final_as_reservation_px\": {:.6},\n  \"final_as_bid\": {:.6},\n  \"final_as_ask\": {:.6},",
        r.dataset.venue,
        r.dataset.total_records,
        r.dataset.depths.len(),
        r.dataset.trades.len(),
        r.baseline.final_mid_px,
        r.baseline.final_microprice,
        r.baseline.final_obi5,
        r.baseline.final_as_reservation_px,
        r.baseline.final_as_bid,
        r.baseline.final_as_ask,
    );
    let m1_m3 = format!(
        "  \"m1_latency_throughput\": {{\n    \"frames\": {},\n    \"elapsed_ms\": {:.3},\n    \"throughput_fps\": {:.2},\n    \"p50_ns\": {},\n    \"p99_ns\": {},\n    \"p999_ns\": {}\n  }},\n  \"m2_chaos_fidelity\": {{\n    \"seeds\": {},\n    \"seeds_passed\": {},\n    \"max_abs_reservation_price_drift\": {:.12},\n    \"max_abs_obi_drift\": {:.12},\n    \"max_abs_microprice_drift\": {:.12},\n    \"silent_gaps\": {}\n  }},\n  \"m3_toxic_flow_protection\": {{\n    \"quotes_emitted_during_replay_or_unhealthy\": {},\n    \"zombie_frames_leaked\": {}\n  }},",
        r.m1.frames,
        r.m1.elapsed_ms,
        r.m1.throughput_fps,
        r.m1.p50_ns,
        r.m1.p99_ns,
        r.m1.p999_ns,
        r.m2.seeds,
        r.m2.seeds_passed,
        r.m2.max_abs_reservation_price_drift,
        r.m2.max_abs_obi_drift,
        r.m2.max_abs_microprice_drift,
        r.m2.silent_gaps,
        r.m3.quotes_emitted_during_replay_or_unhealthy,
        r.m3.zombie_frames_leaked,
    );
    let m4_m7 = format!(
        "  \"m4_bounded_memory\": {{\n    \"flood_frames\": {},\n    \"max_pending_window\": {},\n    \"peak_pending_len\": {},\n    \"memory_ratio\": {:.6},\n    \"full_recovery\": {}\n  }},\n  \"m5_egress_efficiency\": {{\n    \"total_universe_frames\": {},\n    \"live_wan_frames\": {},\n    \"live_wan_egress_reduction_pct\": {:.2},\n    \"recovery_wire_amplification\": {:.4},\n    \"eod_duplicate_frames_sent\": {}\n  }},\n  \"m6_hol_isolation\": {{\n    \"btc_gaps_recovered\": {},\n    \"sibling_delayed_or_blocked_frames\": {}\n  }},\n  \"m7_tiered_deep_outage\": {{\n    \"ram_capacity_frames\": {},\n    \"evicted_frames\": {},\n    \"warm_store_fetches\": {},\n    \"recovered_frames\": {},\n    \"recovery_pct\": {:.2}\n  }}",
        r.m4.flood_frames,
        r.m4.max_pending_window,
        r.m4.peak_pending_len,
        r.m4.memory_ratio,
        r.m4.full_recovery,
        r.m5.total_universe_frames,
        r.m5.live_wan_frames,
        r.m5.live_wan_egress_reduction_pct,
        r.m5.recovery_wire_amplification,
        r.m5.eod_duplicate_frames_sent,
        r.m6.btc_gaps_recovered,
        r.m6.sibling_delayed_or_blocked_frames,
        r.m7.ram_capacity_frames,
        r.m7.evicted_frames,
        r.m7.warm_store_fetches,
        r.m7.recovered_frames,
        r.m7.recovery_pct,
    );
    format!("{{\n{header}\n{m1_m3}\n{m4_m7}\n}}\n")
}

struct MeasuredEngine {
    engine: MicrostructureMMEngine,
    updates: Vec<u64>,
    evaluations: Vec<u64>,
}

impl SignalModel<MarketTick> for MeasuredEngine {
    type Signal = QuoteDecision;

    fn update_state(&mut self, env: &Envelope<MarketTick>) -> bool {
        self.updates.push(env.event.id.seqnum.0);
        self.engine.update_state(env)
    }

    fn evaluate_signal(&mut self, env: &Envelope<MarketTick>) -> QuoteDecision {
        self.evaluations.push(env.event.id.seqnum.0);
        self.engine.evaluate_signal(env)
    }
}

fn factors(d: QuoteDecision) -> [f64; 6] {
    [
        d.obi5,
        d.microprice,
        d.sigma,
        d.reservation_px,
        d.bid_px.expect("active bid"),
        d.ask_px.expect("active ask"),
    ]
}

fn measure_recovery(books: &[DepthTick], pending: &[u64], announced: u64, fresh: bool) -> String {
    let head = announced.max(*pending.iter().max().expect("pending rows"));
    let topic = topic_key("SGP", "BTC/USDT:USDT", "DEPTH");
    let epoch = Epoch(1);
    let mut node = ProdNetNode::with_cursor(
        NetConfig::default(),
        topic,
        Policy::Ordered,
        epoch,
        SeqNum(100),
    );
    let conn = connect_node_direct(&mut node, topic, epoch);
    let mut server = ServerNode::new(epoch, topic, 64, 8);
    let mut clean = MicrostructureMMEngine::new(MMConfig::default(), 0.25);
    let mut model = MeasuredEngine {
        engine: MicrostructureMMEngine::new(MMConfig::default(), 0.25),
        updates: Vec::new(),
        evaluations: Vec::new(),
    };
    let event = |seq: u64| {
        let depth = &books[usize::try_from(seq - 101).expect("index")];
        StreamEvent {
            id: EventId {
                epoch,
                topic,
                seqnum: SeqNum(seq),
            },
            ts_ns: TimestampNs(depth.event_ts_ns),
            payload: MarketTick::Depth(depth.clone()),
        }
    };
    for n in 101..=head {
        server.ingest_forwarded(event(n));
        let env = Envelope {
            event: event(n),
            mode: EmissionMode::Live,
        };
        assert!(clean.update_state(&env));
        if n <= 102 {
            let step = node.step(
                i64::try_from(n).expect("time"),
                NodeInput::Wire(WireMsg::Event {
                    conn,
                    event: event(n),
                }),
            );
            assert_eq!(step.emitted.len(), 1);
            assert!(model.engine.update_state(&step.emitted[0]));
            let _ = model.engine.evaluate_signal(&step.emitted[0]);
        }
    }
    let reference = clean.evaluate_signal(&Envelope {
        event: event(head),
        mode: EmissionMode::Live,
    });
    let mut processor = SignalProcessor::with_cursor(model, event(102).id);
    let step = node.step(
        105,
        NodeInput::Wire(WireMsg::Event {
            conn,
            event: event(105),
        }),
    );
    assert_eq!(step.emitted.len(), 0);
    for (now, &n) in (106..).zip(&pending[1..]) {
        let incoming = node.step(
            now,
            NodeInput::Wire(WireMsg::Event {
                conn,
                event: event(n),
            }),
        );
        assert!(incoming.cmds.is_empty() && incoming.emitted.is_empty());
        assert!(
            processor
                .on_step(&incoming, &node, fresh)
                .expect("ordered")
                .is_none()
        );
    }
    if announced > 0 {
        let hb = foundation_rs::Heartbeat {
            topic,
            epoch,
            head_seq: Some(SeqNum(announced)),
            ts_ns: TimestampNs(150),
        };
        let s = node.step(150, NodeInput::Wire(WireMsg::Heartbeat { conn, hb }));
        assert!(s.cmds.is_empty() && s.emitted.is_empty());
    }
    assert!(processor.model().engine.ewma_var.is_finite());
    finish_trace(&mut node, &server, &mut processor, step, reference, fresh)
}

fn finish_trace(
    node: &mut ProdNetNode<MarketTick>,
    server: &ServerNode<MarketTick>,
    processor: &mut SignalProcessor<MeasuredEngine>,
    mut step: NodeStep<MarketTick>,
    reference: QuoteDecision,
    fresh: bool,
) -> String {
    let head = reference.as_of.seqnum.0;
    let conn = node.active_conn().expect("connected");
    let before = node.delivered_up_to().expect("cursor").0;
    let buffered = node.pending_len();
    assert_eq!(before, 102);
    let mut requests = Vec::new();
    let mut active = Vec::new();
    let mut values = None;
    let mut duplicate_rows = None;
    for now in 200..210 {
        let [SocketCmd::Send(WireReq::Fetch { req_id, range, .. })] = step.cmds.as_slice() else {
            panic!("expected a single repair request")
        };
        requests.push([range.start.0, range.end.0]);
        let msg = WireMsg::FetchReply {
            conn,
            req_id: *req_id,
            reply: server.fetch(*range),
        };
        step = node.step(now, NodeInput::Wire(msg.clone()));
        if let Some(d) = processor
            .on_step(&step, node, fresh)
            .expect("contiguous updates")
        {
            assert_eq!(Some(d.as_of), node.current_head());
            assert_eq!(d.status, QuoteStatus::Active);
            active.push(d.as_of.seqnum.0);
            values = Some(factors(d));
        }
        if step.cmds.is_empty() {
            let duplicate = node.step(220, NodeInput::Wire(msg));
            duplicate_rows = Some(duplicate.emitted.len());
            assert!(
                processor
                    .on_step(&duplicate, node, true)
                    .expect("duplicate")
                    .is_none()
            );
            break;
        }
        assert_eq!(processor.model().evaluations.len(), 0);
    }
    let model = processor.model();
    let sigma = model.engine.sigma();
    let updates = &model.updates;
    let evaluations = &model.evaluations;
    let duplicate_rows = duplicate_rows.expect("recovery finished");
    assert_eq!(duplicate_rows, 0);
    assert_eq!(updates, &(103..=head).collect::<Vec<_>>());
    assert_eq!(evaluations, &if fresh { vec![head] } else { Vec::new() });
    assert_eq!(sigma.to_bits(), reference.sigma.to_bits());
    assert_eq!(values, fresh.then(|| factors(reference)));
    let prices = values.map_or_else(|| "null".to_owned(), |v| format!("{v:?}"));
    format!(
        r#"{{"cursor_before_repair":{before},"buffered":{buffered},"requests":{requests:?},"updates":{updates:?},"evaluations":{evaluations:?},"active":{active:?},"duplicate_rows":{duplicate_rows},"matches_clean":true,"sigma":{sigma:?},"factors":{prices}}}"#
    )
}

fn recovery_cases(depths: &[DepthTick]) -> String {
    let common = &[105, 106, 107][..];
    let cases = [
        ("requested", common, 0, true),
        ("later_live", &[105, 106, 107, 108], 0, true),
        ("gap_at_106", &[105, 107], 0, true),
        ("duplicates", &[105, 106, 105, 107, 107], 0, true),
        ("newer_heartbeat", common, 109, true),
        ("stale_input", common, 0, false),
    ];
    let traces = cases.map(|(name, pending, announced, fresh)| {
        let trace = measure_recovery(&depths[30..39], pending, announced, fresh);
        format!(r#""{name}":{trace}"#)
    });
    format!("{{{}}}", traces.join(",\n"))
}

fn main() {
    let manifest_dir = Path::new(env!("CARGO_MANIFEST_DIR"));
    let data_path = std::env::var_os("STREAMFRONT_CAPTURE").map_or_else(
        || manifest_dir.join("../showcase/data/btc_perps_synthetic.jsonl"),
        std::path::PathBuf::from,
    );
    let out_path = manifest_dir.join("../showcase/scorecard_rust.json");

    let dataset = load_btc_dataset(&data_path);
    if std::env::args().nth(1).as_deref() == Some("--recovery") {
        println!("{}", recovery_cases(&dataset.depths));
        return;
    }
    let baseline = compute_baseline(&dataset.depths, &dataset.trades);

    let m1 = bench_m1_latency_throughput(&dataset.depths);
    let (m2, m3) = bench_m2_m3_chaos_and_safety(&dataset.depths, &baseline.decisions);
    let m4 = bench_m4_bounded_memory(&dataset.depths);
    let m5 = bench_m5_egress_efficiency(&dataset.depths);
    let m6 = bench_m6_hol_isolation(&dataset.depths);
    let m7 = bench_m7_tiered_deep_outage(&dataset.depths);

    let report = ScorecardReport {
        dataset: &dataset,
        baseline: &baseline,
        m1,
        m2,
        m3,
        m4,
        m5,
        m6,
        m7,
    };
    let json = render_json(&report);
    fs::write(&out_path, &json).expect("failed to write scorecard_rust.json");
    println!("{json}");
}

#[cfg(test)]
mod strategy_tests {
    use super::*;

    fn book(n: u32) -> DepthTick {
        let px = 100.0 + f64::from((n * 7) % 13);
        DepthTick {
            event_ts_ns: i64::from(n),
            recv_ts_ns: i64::from(n) + 1,
            px_bid: px,
            px_ask: px + 0.1,
            qx_bid: 1.0,
            qx_ask: 2.0,
            bids: vec![DepthLevel { px, qx: 1.0 }],
            asks: vec![DepthLevel {
                px: px + 0.1,
                qx: 2.0,
            }],
        }
    }

    #[test]
    fn strategy_matches_clean_at_the_head_in_all_six_cases() {
        let books: Vec<_> = (1..=39).map(book).collect();
        let _ = recovery_cases(&books);
    }

    #[test]
    fn historical_observations_do_not_call_the_pricer() {
        let mut engine = MicrostructureMMEngine::new(MMConfig::default(), 0.25);
        let mut server = ServerNode::new(Epoch(1), topic_key("SGP", "BTC", "DEPTH"), 8, 2);
        for i in 1..=5 {
            let event = server.publish(TimestampNs(i64::from(i)), MarketTick::Depth(book(i)));
            let mode = if i == 5 {
                EmissionMode::ReplayFrontier
            } else {
                EmissionMode::ReplayHistorical
            };
            let d = engine.on_envelope(&Envelope { event, mode }, StreamHealth::Healthy);
            assert_eq!(d.status == QuoteStatus::Active, i == 5);
        }
        assert_eq!(engine.evaluations, 1);
        assert_eq!(
            engine.on_health_change(StreamHealth::Offline),
            Some(QuoteStatus::Pulled)
        );
        assert_eq!(engine.on_health_change(StreamHealth::Healthy), None);
        let mut invalid = book(6);
        invalid.px_bid = invalid.px_ask + 1.0;
        invalid.bids[0].px = invalid.px_bid;
        let event = server.publish(TimestampNs(6), MarketTick::Depth(invalid));
        let env = Envelope {
            event,
            mode: EmissionMode::Live,
        };
        assert_eq!(
            engine.on_envelope(&env, StreamHealth::Healthy).status,
            QuoteStatus::Pulled
        );
        assert_eq!(engine.evaluations, 1);
    }
}
