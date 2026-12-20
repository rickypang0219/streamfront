use std::collections::HashMap;

use crate::client::ServerNode;
use crate::domain::{Heartbeat, StreamEvent, TimestampNs, TopicKey};
use crate::net_fsm::{ConnGen, NodeInput, SocketCmd, WireMsg, WireReq};

/// Deterministic `SplitMix64` PRNG for simulation testing.
#[derive(Debug, Clone)]
pub struct SplitMix64(u64);

impl SplitMix64 {
    #[must_use]
    pub const fn new(seed: u64) -> Self {
        Self(seed)
    }

    pub const fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    pub fn chance_bps(&mut self, bps: u32) -> bool {
        if bps == 0 {
            return false;
        }
        if bps >= 10_000 {
            return true;
        }
        (self.next_u64() % 10_000) < u64::from(bps)
    }

    pub fn next_range(&mut self, lo: u64, hi_inclusive: u64) -> u64 {
        if lo >= hi_inclusive {
            return lo;
        }
        let span = hi_inclusive - lo + 1;
        lo + (self.next_u64() % span)
    }
}

/// Multi-topic server wrapping per-topic `ServerNode<P>` instances.
pub struct NetServerNode<P> {
    topics: HashMap<TopicKey, ServerNode<P>>,
}

impl<P: Clone> Default for NetServerNode<P> {
    fn default() -> Self {
        Self::new()
    }
}

impl<P: Clone> NetServerNode<P> {
    #[must_use]
    pub fn new() -> Self {
        Self {
            topics: HashMap::new(),
        }
    }

    pub fn register_topic(&mut self, server: ServerNode<P>) {
        self.topics.insert(server.topic(), server);
    }

    #[must_use]
    pub fn topic(&self, topic: TopicKey) -> Option<&ServerNode<P>> {
        self.topics.get(&topic)
    }

    pub fn topic_mut(&mut self, topic: TopicKey) -> Option<&mut ServerNode<P>> {
        self.topics.get_mut(&topic)
    }

    pub fn publish(
        &mut self,
        topic: TopicKey,
        ts_ns: TimestampNs,
        payload: P,
    ) -> Option<StreamEvent<P>> {
        self.topics
            .get_mut(&topic)
            .map(|s| s.publish(ts_ns, payload))
    }

    #[must_use]
    pub fn heartbeat(&self, topic: TopicKey, ts_ns: TimestampNs) -> Option<Heartbeat> {
        self.topics.get(&topic).map(|s| s.heartbeat(ts_ns))
    }

    #[must_use]
    pub fn handle_req(&self, req: WireReq) -> Option<WireMsg<P>> {
        match req {
            WireReq::Subscribe {
                conn,
                req_id,
                topic,
                ..
            } => {
                let s = self.topics.get(&topic)?;
                Some(WireMsg::SubAck {
                    conn,
                    req_id,
                    topic,
                    epoch: s.epoch(),
                    head_seq: s.head_seq(),
                })
            }
            WireReq::Fetch {
                conn,
                req_id,
                range,
            } => {
                let s = self.topics.get(&range.topic)?;
                Some(WireMsg::FetchReply {
                    conn,
                    req_id,
                    reply: s.fetch(range),
                })
            }
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ChaosConfig {
    pub drop_bps: u32,
    pub dup_bps: u32,
    pub reorder_bps: u32,
    pub disconnect_bps: u32,
    pub blackhole_bps: u32,
    pub min_delay_ns: i64,
    pub max_delay_ns: i64,
}

impl Default for ChaosConfig {
    fn default() -> Self {
        Self {
            drop_bps: 1_500,
            dup_bps: 800,
            reorder_bps: 1_500,
            disconnect_bps: 300,
            blackhole_bps: 0,
            min_delay_ns: 1_000_000,
            max_delay_ns: 30_000_000,
        }
    }
}

impl ChaosConfig {
    #[must_use]
    pub const fn lossless() -> Self {
        Self {
            drop_bps: 0,
            dup_bps: 0,
            reorder_bps: 0,
            disconnect_bps: 0,
            blackhole_bps: 0,
            min_delay_ns: 1_000_000,
            max_delay_ns: 1_000_000,
        }
    }
}

/// Adversarial WAN simulator injecting drops, duplicates, reorder, disconnects, and blackholes.
pub struct AdversarialNetwork<P> {
    rng: SplitMix64,
    cfg: ChaosConfig,
    active_conn: Option<ConnGen>,
    pending_connect: Option<(i64, ConnGen)>,
    blackholed: bool,
    in_flight: Vec<(i64, WireMsg<P>)>,
}

impl<P: Clone> AdversarialNetwork<P> {
    #[must_use]
    pub const fn new(seed: u64, cfg: ChaosConfig) -> Self {
        Self {
            rng: SplitMix64::new(seed),
            cfg,
            active_conn: None,
            pending_connect: None,
            blackholed: false,
            in_flight: Vec::new(),
        }
    }

    pub fn set_blackholed(&mut self, blackholed: bool) {
        self.blackholed = blackholed;
    }

    pub fn set_chaos(&mut self, cfg: ChaosConfig) {
        self.cfg = cfg;
    }

    #[must_use]
    pub const fn active_conn(&self) -> Option<ConnGen> {
        self.active_conn
    }

    fn random_delay(&mut self) -> i64 {
        let lo = u64::try_from(self.cfg.min_delay_ns.max(0)).unwrap_or(0);
        let hi = u64::try_from(self.cfg.max_delay_ns.max(0)).unwrap_or(lo);
        let base = i64::try_from(self.rng.next_range(lo, hi)).unwrap_or(self.cfg.min_delay_ns);
        if self.rng.chance_bps(self.cfg.reorder_bps) {
            base.saturating_add(self.cfg.max_delay_ns)
        } else {
            base
        }
    }

    fn enqueue_msg(&mut self, now_ns: i64, msg: WireMsg<P>) {
        if self.blackholed || self.rng.chance_bps(self.cfg.drop_bps) {
            return;
        }
        let delay = self.random_delay();
        self.in_flight
            .push((now_ns.saturating_add(delay), msg.clone()));
        if self.rng.chance_bps(self.cfg.dup_bps) {
            let dup_delay = delay.saturating_add(self.cfg.min_delay_ns.max(1));
            self.in_flight.push((now_ns.saturating_add(dup_delay), msg));
        }
    }

    pub fn process_cmds(&mut self, now_ns: i64, cmds: Vec<SocketCmd>, server: &NetServerNode<P>) {
        for cmd in cmds {
            match cmd {
                SocketCmd::Connect { conn } => {
                    let delay = self.cfg.min_delay_ns.max(1);
                    self.pending_connect = Some((now_ns.saturating_add(delay), conn));
                    self.blackholed = self.rng.chance_bps(self.cfg.blackhole_bps);
                }
                SocketCmd::Close { conn } => {
                    if self.active_conn == Some(conn) {
                        self.active_conn = None;
                    }
                    if self.pending_connect.is_some_and(|(_, c)| c == conn) {
                        self.pending_connect = None;
                    }
                    self.blackholed = false;
                }
                SocketCmd::Send(req) => {
                    let req_conn = match &req {
                        WireReq::Subscribe { conn, .. } | WireReq::Fetch { conn, .. } => *conn,
                    };
                    if self.active_conn != Some(req_conn) || self.blackholed {
                        continue;
                    }
                    if self.rng.chance_bps(self.cfg.drop_bps) {
                        continue;
                    }
                    if let Some(reply) = server.handle_req(req) {
                        self.enqueue_msg(now_ns, reply);
                    }
                }
            }
        }
    }

    pub fn broadcast_event(&mut self, now_ns: i64, event: StreamEvent<P>) {
        if let Some(conn) = self.active_conn {
            self.enqueue_msg(now_ns, WireMsg::Event { conn, event });
        }
    }

    pub fn broadcast_heartbeat(&mut self, now_ns: i64, hb: Heartbeat) {
        if let Some(conn) = self.active_conn {
            self.enqueue_msg(now_ns, WireMsg::Heartbeat { conn, hb });
        }
    }

    pub fn poll_deliveries(&mut self, now_ns: i64) -> Vec<NodeInput<P>> {
        let mut out = Vec::new();
        if let Some((at, conn)) = self.pending_connect
            && now_ns >= at
        {
            self.pending_connect = None;
            self.active_conn = Some(conn);
            out.push(NodeInput::ConnectOk { conn });
        }
        if let Some(conn) = self.active_conn
            && self.rng.chance_bps(self.cfg.disconnect_bps)
        {
            self.active_conn = None;
            out.push(NodeInput::SocketClosed { conn });
        }
        let mut remaining = Vec::new();
        let mut ready = Vec::new();
        for item in self.in_flight.drain(..) {
            if item.0 <= now_ns {
                ready.push(item);
            } else {
                remaining.push(item);
            }
        }
        self.in_flight = remaining;
        ready.sort_by_key(|(ts, _)| *ts);
        for (_, msg) in ready {
            out.push(NodeInput::Wire(msg));
        }
        out
    }
}
