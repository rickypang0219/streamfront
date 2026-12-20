use std::collections::{BTreeMap, HashMap};

use crate::domain::{
    EmissionMode, Envelope, Epoch, FetchRange, FetchReply, GapReason, Heartbeat, Policy, SeqNum,
    StreamEvent, StreamGap, StreamHealth, TimestampNs, TopicKey,
};
use crate::{EventId, IntervalSet, repair};

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ConnGen(pub u64);

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ReqId(pub u64);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NetConfig {
    pub connect_timeout_ns: i64,
    pub liveness_ttl_ns: i64,
    pub base_backoff_ns: i64,
    pub max_backoff_ns: i64,
    pub fetch_timeout_ns: i64,
    pub max_fetch_retries: u32,
    pub max_fetch_chunk: u64,
    pub max_pending_events: usize,
}

impl Default for NetConfig {
    fn default() -> Self {
        Self {
            connect_timeout_ns: 500_000_000,
            liveness_ttl_ns: 2_000_000_000,
            base_backoff_ns: 50_000_000,
            max_backoff_ns: 1_000_000_000,
            fetch_timeout_ns: 400_000_000,
            max_fetch_retries: 2,
            max_fetch_chunk: 64,
            max_pending_events: 16,
        }
    }
}

impl NetConfig {
    pub fn validate(&self) -> Result<(), &'static str> {
        if self.connect_timeout_ns <= 0 {
            return Err("connect_timeout_ns must be positive");
        }
        if self.liveness_ttl_ns <= 0 {
            return Err("liveness_ttl_ns must be positive");
        }
        if self.base_backoff_ns <= 0 {
            return Err("base_backoff_ns must be positive");
        }
        if self.max_backoff_ns < self.base_backoff_ns {
            return Err("max_backoff_ns must be >= base_backoff_ns");
        }
        if self.fetch_timeout_ns <= 0 {
            return Err("fetch_timeout_ns must be positive");
        }
        if self.max_fetch_chunk == 0 {
            return Err("max_fetch_chunk must be >= 1");
        }
        if self.max_pending_events == 0 {
            return Err("max_pending_events must be >= 1");
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WireReq {
    Subscribe {
        conn: ConnGen,
        req_id: ReqId,
        topic: TopicKey,
        from_seq: Option<SeqNum>,
    },
    Fetch {
        conn: ConnGen,
        req_id: ReqId,
        range: FetchRange,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WireMsg<P> {
    SubAck {
        conn: ConnGen,
        req_id: ReqId,
        topic: TopicKey,
        epoch: Epoch,
        head_seq: Option<SeqNum>,
    },
    Event {
        conn: ConnGen,
        event: StreamEvent<P>,
    },
    Heartbeat {
        conn: ConnGen,
        hb: Heartbeat,
    },
    FetchReply {
        conn: ConnGen,
        req_id: ReqId,
        reply: FetchReply<P>,
    },
}

impl<P> WireMsg<P> {
    #[must_use]
    pub const fn conn(&self) -> ConnGen {
        match self {
            Self::SubAck { conn, .. }
            | Self::Event { conn, .. }
            | Self::Heartbeat { conn, .. }
            | Self::FetchReply { conn, .. } => *conn,
        }
    }

    #[must_use]
    pub const fn topic(&self) -> TopicKey {
        match self {
            Self::SubAck { topic, .. } => *topic,
            Self::Event { event, .. } => event.id.topic,
            Self::Heartbeat { hb, .. } => hb.topic,
            Self::FetchReply { reply, .. } => reply.topic,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SocketCmd {
    Connect { conn: ConnGen },
    Send(WireReq),
    Close { conn: ConnGen },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TransportState {
    Disconnected { reconnect_at_ns: i64 },
    Connecting { conn: ConnGen, deadline_ns: i64 },
    Connected { conn: ConnGen, last_rx_ns: i64 },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TransportEvent {
    Tick,
    ConnectOk { conn: ConnGen },
    SocketClosed { conn: ConnGen },
    RxWire { conn: ConnGen },
    ForceReconnect,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TransportStep {
    pub cmds: Vec<SocketCmd>,
    pub active_conn: Option<ConnGen>,
    pub just_connected: Option<ConnGen>,
    pub disconnected: bool,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SyncTelemetry {
    pub frames_ingested: u64,
    pub frames_emitted_live: u64,
    pub frames_emitted_replay: u64,
    pub duplicates_dropped: u64,
    pub zombie_gen_dropped: u64,
    pub stale_req_dropped: u64,
    pub gaps_detected: u64,
    pub fetch_chunks_sent: u64,
    pub fetch_retries: u64,
    pub reconnects: u64,
    pub peak_pending_len: usize,
    pub time_regressions: u64,
}

/// Box 1: Connection lifecycle, `ConnGen` isolation, exponential backoff, and liveness TTL.
#[derive(Debug, Clone)]
pub struct TransportSessionFsm {
    cfg: NetConfig,
    state: TransportState,
    next_conn_gen: u64,
    backoff_attempt: u32,
    zombie_gen_dropped: u64,
    reconnects: u64,
}

impl TransportSessionFsm {
    #[must_use]
    pub const fn new(cfg: NetConfig) -> Self {
        Self {
            cfg,
            state: TransportState::Disconnected { reconnect_at_ns: 0 },
            next_conn_gen: 1,
            backoff_attempt: 0,
            zombie_gen_dropped: 0,
            reconnects: 0,
        }
    }

    #[must_use]
    pub const fn zombie_gen_dropped(&self) -> u64 {
        self.zombie_gen_dropped
    }

    #[must_use]
    pub const fn reconnects(&self) -> u64 {
        self.reconnects
    }

    #[must_use]
    pub const fn state(&self) -> TransportState {
        self.state
    }

    #[must_use]
    pub const fn active_conn(&self) -> Option<ConnGen> {
        match self.state {
            TransportState::Connected { conn, .. } => Some(conn),
            TransportState::Disconnected { .. } | TransportState::Connecting { .. } => None,
        }
    }

    #[must_use]
    pub const fn backoff_attempt(&self) -> u32 {
        self.backoff_attempt
    }

    fn compute_backoff_ns(&self) -> i64 {
        let shift = self.backoff_attempt.min(30);
        let factor = 1_i64.checked_shl(shift).unwrap_or(i64::MAX);
        self.cfg
            .base_backoff_ns
            .saturating_mul(factor)
            .min(self.cfg.max_backoff_ns)
    }

    fn transition_disconnected(&mut self, now_ns: i64) {
        let delay = self.compute_backoff_ns();
        self.backoff_attempt = self.backoff_attempt.saturating_add(1);
        self.reconnects = self.reconnects.saturating_add(1);
        self.state = TransportState::Disconnected {
            reconnect_at_ns: now_ns.saturating_add(delay),
        };
    }

    pub fn step(&mut self, now_ns: i64, ev: TransportEvent) -> TransportStep {
        let mut cmds = Vec::new();
        let mut just_connected = None;
        let mut disconnected = false;

        match self.state {
            TransportState::Disconnected { reconnect_at_ns } => {
                if matches!(ev, TransportEvent::Tick | TransportEvent::ForceReconnect)
                    && now_ns >= reconnect_at_ns
                {
                    let conn = ConnGen(self.next_conn_gen);
                    self.next_conn_gen += 1;
                    self.state = TransportState::Connecting {
                        conn,
                        deadline_ns: now_ns.saturating_add(self.cfg.connect_timeout_ns),
                    };
                    cmds.push(SocketCmd::Connect { conn });
                } else if matches!(
                    ev,
                    TransportEvent::ConnectOk { .. }
                        | TransportEvent::SocketClosed { .. }
                        | TransportEvent::RxWire { .. }
                ) {
                    self.zombie_gen_dropped = self.zombie_gen_dropped.saturating_add(1);
                }
            }
            TransportState::Connecting { conn, deadline_ns } => match ev {
                TransportEvent::ConnectOk { conn: c } if c == conn => {
                    self.state = TransportState::Connected {
                        conn,
                        last_rx_ns: now_ns,
                    };
                    just_connected = Some(conn);
                }
                TransportEvent::SocketClosed { conn: c } if c == conn => {
                    self.transition_disconnected(now_ns);
                    disconnected = true;
                }
                TransportEvent::ForceReconnect => {
                    cmds.push(SocketCmd::Close { conn });
                    self.transition_disconnected(now_ns);
                    disconnected = true;
                }
                TransportEvent::Tick if now_ns >= deadline_ns => {
                    cmds.push(SocketCmd::Close { conn });
                    self.transition_disconnected(now_ns);
                    disconnected = true;
                }
                TransportEvent::ConnectOk { .. }
                | TransportEvent::SocketClosed { .. }
                | TransportEvent::RxWire { .. } => {
                    self.zombie_gen_dropped = self.zombie_gen_dropped.saturating_add(1);
                }
                TransportEvent::Tick => {}
            },
            TransportState::Connected { conn, last_rx_ns } => match ev {
                TransportEvent::RxWire { conn: c } if c == conn => {
                    self.backoff_attempt = 0;
                    self.state = TransportState::Connected {
                        conn,
                        last_rx_ns: now_ns,
                    };
                }
                TransportEvent::SocketClosed { conn: c } if c == conn => {
                    self.transition_disconnected(now_ns);
                    disconnected = true;
                }
                TransportEvent::ForceReconnect => {
                    cmds.push(SocketCmd::Close { conn });
                    self.transition_disconnected(now_ns);
                    disconnected = true;
                }
                TransportEvent::Tick
                    if now_ns.saturating_sub(last_rx_ns) >= self.cfg.liveness_ttl_ns =>
                {
                    cmds.push(SocketCmd::Close { conn });
                    self.transition_disconnected(now_ns);
                    disconnected = true;
                }
                TransportEvent::ConnectOk { .. }
                | TransportEvent::SocketClosed { .. }
                | TransportEvent::RxWire { .. } => {
                    self.zombie_gen_dropped = self.zombie_gen_dropped.saturating_add(1);
                }
                TransportEvent::Tick => {}
            },
        }

        TransportStep {
            cmds,
            active_conn: self.active_conn(),
            just_connected,
            disconnected,
        }
    }
}

/// Bounded out-of-order buffer for `TopicSyncFsm` during catchup.
#[derive(Debug, Clone)]
pub struct BoundedPendingWindow<P> {
    buf: BTreeMap<SeqNum, StreamEvent<P>>,
    cap: usize,
}

impl<P> BoundedPendingWindow<P> {
    #[must_use]
    pub fn new(cap: usize) -> Self {
        Self {
            buf: BTreeMap::new(),
            cap: cap.max(1),
        }
    }

    #[must_use]
    pub fn len(&self) -> usize {
        self.buf.len()
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.buf.is_empty()
    }

    #[must_use]
    pub fn contains(&self, seq: SeqNum) -> bool {
        self.buf.contains_key(&seq)
    }

    pub fn clear(&mut self) {
        self.buf.clear();
    }

    pub fn insert(&mut self, event: StreamEvent<P>) {
        let seq = event.id.seqnum;
        if self.buf.contains_key(&seq) {
            return;
        }
        if self.buf.len() < self.cap {
            self.buf.insert(seq, event);
            return;
        }
        if let Some(&max_seq) = self.buf.keys().next_back()
            && seq < max_seq
        {
            self.buf.remove(&max_seq);
            self.buf.insert(seq, event);
        }
    }

    pub fn pop_next(&mut self, seq: SeqNum) -> Option<StreamEvent<P>> {
        self.buf.remove(&seq)
    }

    #[must_use]
    pub fn max_seq(&self) -> Option<SeqNum> {
        self.buf.keys().next_back().copied()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TopicState {
    Offline,
    Subscribing,
    Live,
    CatchingUp,
    Faulted,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct InFlightFetch {
    req_id: ReqId,
    range: FetchRange,
    sent_at_ns: i64,
    retries: u32,
}

#[derive(Debug, Clone)]
struct TopicSyncStep<P> {
    reqs: Vec<WireReq>,
    emitted: Vec<Envelope<P>>,
    force_reconnect: bool,
    gap: Option<StreamGap>,
}

impl<P> TopicSyncStep<P> {
    fn empty() -> Self {
        Self {
            reqs: Vec::new(),
            emitted: Vec::new(),
            force_reconnect: false,
            gap: None,
        }
    }
}

/// Box 2: Per-topic protocol synchronization FSM.
#[derive(Debug, Clone)]
pub struct TopicSyncFsm<P> {
    cfg: NetConfig,
    topic: TopicKey,
    policy: Policy,
    state: TopicState,
    epoch: Option<Epoch>,
    delivered_up_to: Option<SeqNum>,
    last_ts_ns: Option<TimestampNs>,
    pending: BoundedPendingWindow<P>,
    observed_head: SeqNum,
    seen: IntervalSet,
    in_flight_sub: Option<(ReqId, i64)>,
    in_flight_fetch: Option<InFlightFetch>,
    fault_reason: Option<GapReason>,
    telemetry: SyncTelemetry,
    consecutive_timeouts: u32,
    from_head: bool,
}

impl<P> TopicSyncFsm<P> {
    #[must_use]
    pub fn new(cfg: NetConfig, topic: TopicKey, policy: Policy) -> Self {
        Self {
            cfg,
            topic,
            policy,
            state: TopicState::Offline,
            epoch: None,
            delivered_up_to: None,
            last_ts_ns: None,
            pending: BoundedPendingWindow::new(cfg.max_pending_events),
            observed_head: SeqNum(0),
            seen: IntervalSet::new(),
            in_flight_sub: None,
            in_flight_fetch: None,
            fault_reason: None,
            telemetry: SyncTelemetry::default(),
            consecutive_timeouts: 0,
            from_head: false,
        }
    }

    #[must_use]
    pub fn with_cursor(
        cfg: NetConfig,
        topic: TopicKey,
        policy: Policy,
        epoch: Epoch,
        delivered_up_to: SeqNum,
    ) -> Self {
        let mut fsm = Self::new(cfg, topic, policy);
        fsm.epoch = Some(epoch);
        fsm.delivered_up_to = Some(delivered_up_to);
        fsm.observed_head = delivered_up_to;
        fsm
    }

    #[must_use]
    pub const fn topic(&self) -> TopicKey {
        self.topic
    }

    #[must_use]
    pub const fn state(&self) -> TopicState {
        self.state
    }

    #[must_use]
    pub const fn fault_reason(&self) -> Option<GapReason> {
        self.fault_reason
    }

    #[must_use]
    pub const fn delivered_up_to(&self) -> Option<SeqNum> {
        self.delivered_up_to
    }

    #[must_use]
    pub fn pending_len(&self) -> usize {
        self.pending.len()
    }

    #[must_use]
    pub const fn telemetry(&self) -> SyncTelemetry {
        self.telemetry
    }

    #[cfg(test)]
    #[must_use]
    pub(crate) fn pending_seqs(&self) -> Vec<SeqNum> {
        self.pending.buf.keys().copied().collect()
    }

    #[must_use]
    pub const fn health(&self) -> StreamHealth {
        match self.state {
            TopicState::Faulted => StreamHealth::Faulted,
            TopicState::Offline => StreamHealth::Offline,
            TopicState::Subscribing | TopicState::CatchingUp => StreamHealth::Syncing,
            TopicState::Live => StreamHealth::Healthy,
        }
    }

    #[must_use]
    pub fn next_expected_seq(&self) -> SeqNum {
        self.delivered_up_to.map_or(SeqNum(1), SeqNum::next)
    }

    pub fn operator_reset(&mut self, epoch: Option<Epoch>, delivered_up_to: Option<SeqNum>) {
        self.state = TopicState::Offline;
        self.epoch = epoch;
        self.delivered_up_to = delivered_up_to;
        self.observed_head = delivered_up_to.unwrap_or(SeqNum(0));
        self.seen = IntervalSet::new();
        self.last_ts_ns = None;
        self.pending.clear();
        self.in_flight_sub = None;
        self.in_flight_fetch = None;
        self.fault_reason = None;
        self.consecutive_timeouts = 0;
    }

    fn fault(&mut self, reason: GapReason) {
        self.state = TopicState::Faulted;
        self.fault_reason = Some(reason);
        self.in_flight_sub = None;
        self.in_flight_fetch = None;
        self.pending.clear();
    }

    fn on_connected(
        &mut self,
        now_ns: i64,
        conn: ConnGen,
        alloc_req: &mut impl FnMut() -> ReqId,
    ) -> TopicSyncStep<P> {
        if self.state == TopicState::Faulted {
            return TopicSyncStep::empty();
        }
        let req_id = alloc_req();
        self.state = TopicState::Subscribing;
        self.in_flight_sub = Some((req_id, now_ns));
        self.in_flight_fetch = None;
        TopicSyncStep {
            reqs: vec![WireReq::Subscribe {
                conn,
                req_id,
                topic: self.topic,
                from_seq: self.delivered_up_to,
            }],
            ..TopicSyncStep::empty()
        }
    }

    fn on_disconnected(&mut self) {
        if self.state != TopicState::Faulted {
            self.state = TopicState::Offline;
        }
        self.in_flight_sub = None;
        self.in_flight_fetch = None;
    }

    fn start_fetch(
        &mut self,
        now_ns: i64,
        conn: ConnGen,
        epoch: Epoch,
        target_head: SeqNum,
        alloc_req: &mut impl FnMut() -> ReqId,
    ) -> WireReq {
        let start = self.next_expected_seq();
        let chunk_end = SeqNum(
            start
                .0
                .saturating_add(self.cfg.max_fetch_chunk.saturating_sub(1))
                .min(target_head.0)
                .min(
                    self.pending
                        .buf
                        .keys()
                        .next()
                        .map_or(u64::MAX, |seq| seq.0.saturating_sub(1)),
                ),
        );
        let range = FetchRange {
            epoch,
            topic: self.topic,
            start,
            end: chunk_end,
        };
        let req_id = alloc_req();
        self.state = TopicState::CatchingUp;
        self.in_flight_fetch = Some(InFlightFetch {
            req_id,
            range,
            sent_at_ns: now_ns,
            retries: 0,
        });
        self.telemetry.fetch_chunks_sent = self.telemetry.fetch_chunks_sent.saturating_add(1);
        WireReq::Fetch {
            conn,
            req_id,
            range,
        }
    }

    fn on_tick(
        &mut self,
        now_ns: i64,
        conn: ConnGen,
        alloc_req: &mut impl FnMut() -> ReqId,
    ) -> TopicSyncStep<P> {
        if self.state == TopicState::Offline {
            return self.on_connected(now_ns, conn, alloc_req);
        }
        let mut step = TopicSyncStep::empty();
        // RFC 6298 §5.5: back off per consecutive timeout so a slow link's replies can land.
        let timeout_ns = self
            .cfg
            .fetch_timeout_ns
            .saturating_mul(1 << self.consecutive_timeouts.min(6));
        if self.state == TopicState::Subscribing
            && let Some((_, sent_at)) = self.in_flight_sub
            && now_ns.saturating_sub(sent_at) >= timeout_ns
        {
            self.consecutive_timeouts = self.consecutive_timeouts.saturating_add(1);
            step.force_reconnect = true;
            return step;
        }
        if self.state == TopicState::CatchingUp
            && let Some(mut inflight) = self.in_flight_fetch
            && now_ns.saturating_sub(inflight.sent_at_ns) >= timeout_ns
        {
            self.consecutive_timeouts = self.consecutive_timeouts.saturating_add(1);
            if inflight.retries < self.cfg.max_fetch_retries {
                inflight.retries += 1;
                inflight.req_id = alloc_req();
                inflight.sent_at_ns = now_ns;
                self.in_flight_fetch = Some(inflight);
                self.telemetry.fetch_retries = self.telemetry.fetch_retries.saturating_add(1);
                self.telemetry.fetch_chunks_sent =
                    self.telemetry.fetch_chunks_sent.saturating_add(1);
                step.reqs.push(WireReq::Fetch {
                    conn,
                    req_id: inflight.req_id,
                    range: inflight.range,
                });
            } else {
                step.force_reconnect = true;
            }
        }
        step
    }

    fn on_wire(
        &mut self,
        now_ns: i64,
        conn: ConnGen,
        msg: WireMsg<P>,
        alloc_req: &mut impl FnMut() -> ReqId,
    ) -> TopicSyncStep<P> {
        if self.state == TopicState::Offline || self.state == TopicState::Faulted {
            return TopicSyncStep::empty();
        }
        self.telemetry.frames_ingested = self.telemetry.frames_ingested.saturating_add(1);
        match msg {
            WireMsg::SubAck {
                req_id,
                epoch,
                head_seq,
                ..
            } => self.handle_sub_ack(now_ns, conn, req_id, epoch, head_seq, alloc_req),
            WireMsg::Event { event, .. } => self.handle_event(now_ns, conn, event, alloc_req),
            WireMsg::Heartbeat { hb, .. } => self.handle_heartbeat(now_ns, conn, hb, alloc_req),
            WireMsg::FetchReply { reply, .. } => {
                self.handle_fetch_reply(now_ns, conn, reply, alloc_req)
            }
        }
    }

    fn handle_sub_ack(
        &mut self,
        now_ns: i64,
        conn: ConnGen,
        req_id: ReqId,
        epoch: Epoch,
        head_seq: Option<SeqNum>,
        alloc_req: &mut impl FnMut() -> ReqId,
    ) -> TopicSyncStep<P> {
        if self.state != TopicState::Subscribing {
            self.telemetry.stale_req_dropped = self.telemetry.stale_req_dropped.saturating_add(1);
            return TopicSyncStep::empty();
        }
        let Some((expected_req, _)) = self.in_flight_sub else {
            self.telemetry.stale_req_dropped = self.telemetry.stale_req_dropped.saturating_add(1);
            return TopicSyncStep::empty();
        };
        if req_id != expected_req {
            self.telemetry.stale_req_dropped = self.telemetry.stale_req_dropped.saturating_add(1);
            return TopicSyncStep::empty();
        }
        if self.epoch.is_some_and(|e| epoch < e) {
            // Epochs only move forward (`Epoch::fresh` is a clock): an older one is a stale publisher.
            self.fault(GapReason::EpochMismatch);
            return TopicSyncStep::empty();
        }
        let mut gap = None;
        if self.epoch.is_some_and(|e| e != epoch) {
            // Publisher restarted with a new epoch: old-epoch rows and cursor are meaningless.
            self.pending.clear();
            self.delivered_up_to = None;
            self.observed_head = SeqNum(0);
            self.last_ts_ns = None;
            self.seen = IntervalSet::new();
            gap = Some(StreamGap {
                topic: self.topic,
                reason: GapReason::EpochRollover,
                expected_seq: Some(SeqNum(1)),
                got_seq: None,
            });
        }
        self.epoch = Some(epoch);
        self.in_flight_sub = None;
        self.consecutive_timeouts = 0;

        let mut step = TopicSyncStep::empty();
        if self.policy == Policy::Ordered {
            if self.from_head && self.delivered_up_to.is_none() {
                let head = head_seq.unwrap_or(SeqNum(0));
                self.delivered_up_to = Some(head);
                // Rows buffered past the head stay the frontier (matches Python).
                self.observed_head = self.observed_head.max(head);
                self.pending.buf = self.pending.buf.split_off(&head.next());
            } else if let Some(head) = head_seq {
                if self.delivered_up_to.is_some_and(|seq| seq > head) {
                    self.fault(GapReason::CursorAhead);
                    return TopicSyncStep::empty();
                }
                self.observed_head = self.observed_head.max(head);
            }
            let next = self.next_expected_seq();
            let batch = repair::extend(
                Vec::new(),
                &mut self.pending.buf,
                next,
                self.last_ts_ns,
                false,
            );
            step = self.finish_recovery(now_ns, conn, epoch, batch, alloc_req);
        } else {
            self.state = TopicState::Live;
        }
        step.gap = gap;
        step
    }

    /// A live frame from another epoch: drop it and re-handshake to learn the current epoch.
    fn resubscribe(
        &mut self,
        now_ns: i64,
        conn: ConnGen,
        frame_epoch: Epoch,
        alloc_req: &mut impl FnMut() -> ReqId,
    ) -> TopicSyncStep<P> {
        self.telemetry.stale_req_dropped = self.telemetry.stale_req_dropped.saturating_add(1);
        // A frame from an older epoch is a zombie; only a newer one warrants a re-handshake.
        if self.state == TopicState::Subscribing || self.epoch.is_some_and(|e| frame_epoch < e) {
            return TopicSyncStep::empty();
        }
        self.on_connected(now_ns, conn, alloc_req)
    }

    fn handle_event(
        &mut self,
        now_ns: i64,
        conn: ConnGen,
        event: StreamEvent<P>,
        alloc_req: &mut impl FnMut() -> ReqId,
    ) -> TopicSyncStep<P> {
        if self.epoch.is_some_and(|e| e != event.id.epoch) {
            return self.resubscribe(now_ns, conn, event.id.epoch, alloc_req);
        }
        let epoch = *self.epoch.get_or_insert(event.id.epoch);
        let seq = event.id.seqnum;
        if self.policy != Policy::Ordered {
            return self.non_ordered(event);
        }
        self.observed_head = self.observed_head.max(seq);
        let expected = self.next_expected_seq();
        if seq < expected || self.pending.contains(seq) {
            self.telemetry.duplicates_dropped = self.telemetry.duplicates_dropped.saturating_add(1);
            return TopicSyncStep::empty();
        }
        if seq == expected && self.state == TopicState::Live {
            return self.emit_live(event);
        }
        self.pending.insert(event);
        self.telemetry.peak_pending_len = self.telemetry.peak_pending_len.max(self.pending.len());
        if self.state == TopicState::Live {
            self.telemetry.gaps_detected = self.telemetry.gaps_detected.saturating_add(1);
            let req = self.start_fetch(now_ns, conn, epoch, self.observed_head, alloc_req);
            return TopicSyncStep {
                reqs: vec![req],
                ..TopicSyncStep::empty()
            };
        }
        if let Some(fetch) = self.in_flight_fetch
            && seq <= fetch.range.end
            && (fetch.range.start.0..=fetch.range.end.0).all(|n| self.pending.contains(SeqNum(n)))
        {
            self.consecutive_timeouts = 0;
            let batch = repair::extend(
                Vec::new(),
                &mut self.pending.buf,
                expected,
                self.last_ts_ns,
                false,
            );
            return self.finish_recovery(now_ns, conn, epoch, batch, alloc_req);
        }
        TopicSyncStep::empty()
    }

    fn non_ordered(&mut self, event: StreamEvent<P>) -> TopicSyncStep<P> {
        let seq = event.id.seqnum;
        if self.state == TopicState::Subscribing {
            return TopicSyncStep::empty();
        }
        if (self.policy == Policy::LatestOnly && self.delivered_up_to.is_some_and(|n| n >= seq))
            || (self.policy == Policy::Unordered && self.seen.contains(seq))
        {
            self.telemetry.duplicates_dropped = self.telemetry.duplicates_dropped.saturating_add(1);
            return TopicSyncStep::empty();
        }
        if self.policy == Policy::Unordered {
            self.seen.insert(seq, seq);
        }
        self.emit_live(event)
    }

    fn emit_live(&mut self, event: StreamEvent<P>) -> TopicSyncStep<P> {
        if self.policy != Policy::Unordered {
            self.observe_ts(event.ts_ns);
        }
        self.delivered_up_to = self.delivered_up_to.max(Some(event.id.seqnum));
        self.telemetry.frames_emitted_live = self.telemetry.frames_emitted_live.saturating_add(1);
        TopicSyncStep {
            emitted: vec![Envelope {
                event,
                mode: EmissionMode::Live,
            }],
            ..TopicSyncStep::empty()
        }
    }

    fn handle_heartbeat(
        &mut self,
        now_ns: i64,
        conn: ConnGen,
        hb: Heartbeat,
        alloc_req: &mut impl FnMut() -> ReqId,
    ) -> TopicSyncStep<P> {
        if self.epoch.is_some_and(|e| e != hb.epoch) {
            return self.resubscribe(now_ns, conn, hb.epoch, alloc_req);
        }
        let epoch = *self.epoch.get_or_insert(hb.epoch);
        if self.policy == Policy::Ordered
            && let Some(head) = hb.head_seq
        {
            self.observed_head = self.observed_head.max(head);
            if self.state == TopicState::Live && self.observed_head >= self.next_expected_seq() {
                self.telemetry.gaps_detected = self.telemetry.gaps_detected.saturating_add(1);
                let req = self.start_fetch(now_ns, conn, epoch, self.observed_head, alloc_req);
                return TopicSyncStep {
                    reqs: vec![req],
                    ..TopicSyncStep::empty()
                };
            }
        }
        TopicSyncStep::empty()
    }

    fn handle_fetch_reply(
        &mut self,
        now_ns: i64,
        conn: ConnGen,
        reply: FetchReply<P>,
        alloc_req: &mut impl FnMut() -> ReqId,
    ) -> TopicSyncStep<P> {
        // Match by range, not req_id: on a slow link the reply to an earlier try is still valid.
        let Some(fetch) = self.in_flight_fetch.filter(|f| {
            self.state == TopicState::CatchingUp
                && (f.range.epoch, f.range.topic, f.range.start, f.range.end)
                    == (reply.epoch, reply.topic, reply.start, reply.end)
        }) else {
            self.telemetry.stale_req_dropped = self.telemetry.stale_req_dropped.saturating_add(1);
            return TopicSyncStep::empty();
        };
        self.consecutive_timeouts = 0;
        let batch = repair::stage(
            fetch.range,
            reply,
            &mut self.pending.buf,
            self.last_ts_ns,
            false,
        );
        self.finish_recovery(now_ns, conn, fetch.range.epoch, batch, alloc_req)
    }

    /// Accept time regressions in seq order (night-session dates, NTP steps); count them.
    fn observe_ts(&mut self, ts: TimestampNs) {
        if self.last_ts_ns.is_some_and(|last| ts < last) {
            self.telemetry.time_regressions = self.telemetry.time_regressions.saturating_add(1);
        }
        self.last_ts_ns = self.last_ts_ns.max(Some(ts));
    }

    fn finish_recovery(
        &mut self,
        now_ns: i64,
        conn: ConnGen,
        epoch: Epoch,
        batch: Result<Vec<StreamEvent<P>>, GapReason>,
        alloc_req: &mut impl FnMut() -> ReqId,
    ) -> TopicSyncStep<P> {
        let events = match batch {
            Ok(events) => events,
            Err(reason) => {
                self.fault(reason);
                return TopicSyncStep::empty();
            }
        };
        for event in &events {
            self.observe_ts(event.ts_ns);
        }
        if let Some(last) = events.last() {
            self.delivered_up_to = Some(last.id.seqnum);
        }
        self.in_flight_fetch = None;
        let mut step = TopicSyncStep::empty();
        if self.next_expected_seq() <= self.observed_head {
            self.telemetry.gaps_detected = self.telemetry.gaps_detected.saturating_add(1);
            step.reqs
                .push(self.start_fetch(now_ns, conn, epoch, self.observed_head, alloc_req));
        } else {
            self.state = TopicState::Live;
        }
        self.telemetry.frames_emitted_replay = self
            .telemetry
            .frames_emitted_replay
            .saturating_add(u64::try_from(events.len()).unwrap_or(u64::MAX));
        step.emitted = events
            .into_iter()
            .map(|event| Envelope {
                mode: if event.id.seqnum == self.observed_head {
                    EmissionMode::ReplayFrontier
                } else {
                    EmissionMode::ReplayHistorical
                },
                event,
            })
            .collect();
        step
    }
}

#[derive(Debug, Clone)]
pub enum NodeInput<P> {
    Tick,
    ConnectOk { conn: ConnGen },
    SocketClosed { conn: ConnGen },
    Wire(WireMsg<P>),
    ForceReconnect,
}

#[must_use = "unhandled NodeStep drops SocketCmds or emitted events"]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NodeStep<P> {
    pub cmds: Vec<SocketCmd>,
    pub emitted: Vec<Envelope<P>>,
    pub health: StreamHealth,
    /// Epoch rollover seen in this step (faults stay in `health`).
    pub gap: Option<StreamGap>,
}

/// Single-topic production network node combining `TransportSessionFsm` and `TopicSyncFsm`.
#[derive(Debug, Clone)]
pub struct ProdNetNode<P> {
    mux: NetTopicMux<P>,
    topic: TopicKey,
}

impl<P> ProdNetNode<P> {
    #[must_use]
    pub fn new(cfg: NetConfig, topic: TopicKey, policy: Policy) -> Self {
        let mut mux = NetTopicMux::new(cfg);
        mux.register(topic, policy, None);
        Self { mux, topic }
    }

    /// Cursorless ORDERED subscription that starts at the publisher's head instead of seq 1.
    #[must_use]
    pub fn starting_at_head(cfg: NetConfig, topic: TopicKey, policy: Policy) -> Self {
        let mut mux = NetTopicMux::new(cfg);
        mux.register_at_head(topic, policy);
        Self { mux, topic }
    }

    #[must_use]
    pub fn with_cursor(
        cfg: NetConfig,
        topic: TopicKey,
        policy: Policy,
        epoch: Epoch,
        delivered_up_to: SeqNum,
    ) -> Self {
        let mut mux = NetTopicMux::new(cfg);
        mux.register(topic, policy, Some((epoch, delivered_up_to)));
        Self { mux, topic }
    }

    #[must_use]
    pub const fn topic(&self) -> TopicKey {
        self.topic
    }

    #[must_use]
    pub fn current_head(&self) -> Option<EventId> {
        let fsm = self.mux.topics.get(&self.topic)?;
        if fsm.policy != Policy::Ordered
            || fsm.health() != StreamHealth::Healthy
            || fsm.delivered_up_to != Some(fsm.observed_head)
        {
            return None;
        }
        Some(EventId {
            epoch: fsm.epoch?,
            topic: self.topic,
            seqnum: fsm.observed_head,
        })
    }

    #[must_use]
    pub fn health(&self) -> StreamHealth {
        self.mux.health(self.topic).unwrap_or(StreamHealth::Offline)
    }

    #[must_use]
    pub fn topic_state(&self) -> TopicState {
        self.mux
            .topic_state(self.topic)
            .unwrap_or(TopicState::Offline)
    }

    #[must_use]
    pub fn pending_len(&self) -> usize {
        self.mux.pending_len(self.topic).unwrap_or(0)
    }

    #[cfg(test)]
    #[must_use]
    pub(crate) fn pending_seqs(&self) -> Vec<SeqNum> {
        self.mux
            .topics
            .get(&self.topic)
            .map(TopicSyncFsm::pending_seqs)
            .unwrap_or_default()
    }

    #[must_use]
    pub fn delivered_up_to(&self) -> Option<SeqNum> {
        self.mux.delivered_up_to(self.topic)
    }

    #[must_use]
    pub fn active_conn(&self) -> Option<ConnGen> {
        self.mux.active_conn()
    }

    #[must_use]
    pub fn telemetry(&self) -> SyncTelemetry {
        self.mux.telemetry()
    }

    pub fn operator_reset(&mut self, epoch: Option<Epoch>, delivered_up_to: Option<SeqNum>) {
        self.mux.operator_reset(self.topic, epoch, delivered_up_to);
    }

    pub fn step(&mut self, now_ns: i64, input: NodeInput<P>) -> NodeStep<P> {
        let mux_step = self.mux.step(now_ns, input);
        NodeStep {
            cmds: mux_step.cmds,
            emitted: mux_step.emitted,
            health: self.health(),
            gap: mux_step.gaps.first().copied(),
        }
    }
}

#[must_use = "unhandled MuxStep drops SocketCmds or emitted events"]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MuxStep<P> {
    pub cmds: Vec<SocketCmd>,
    pub emitted: Vec<Envelope<P>>,
    pub overall_health: StreamHealth,
    /// Epoch rollovers seen in this step (faults stay in `overall_health`).
    pub gaps: Vec<StreamGap>,
}

/// Multiplexes N independent `TopicSyncFsm`s over 1 shared `TransportSessionFsm`.
#[derive(Debug, Clone)]
pub struct NetTopicMux<P> {
    cfg: NetConfig,
    transport: TransportSessionFsm,
    topics: HashMap<TopicKey, TopicSyncFsm<P>>,
    topic_order: Vec<TopicKey>,
    next_req_id: u64,
}

impl<P> NetTopicMux<P> {
    #[must_use]
    pub fn new(cfg: NetConfig) -> Self {
        Self {
            cfg,
            transport: TransportSessionFsm::new(cfg),
            topics: HashMap::new(),
            topic_order: Vec::new(),
            next_req_id: 1,
        }
    }

    pub fn register(&mut self, topic: TopicKey, policy: Policy, cursor: Option<(Epoch, SeqNum)>) {
        if self.topics.contains_key(&topic) {
            return;
        }
        let fsm = match cursor {
            Some((epoch, seq)) => TopicSyncFsm::with_cursor(self.cfg, topic, policy, epoch, seq),
            None => TopicSyncFsm::new(self.cfg, topic, policy),
        };
        self.topics.insert(topic, fsm);
        self.topic_order.push(topic);
    }

    /// Like `register(topic, policy, None)`, but an ORDERED topic skips history: the first
    /// `SubAck` (and every epoch rollover) anchors the cursor at the announced head.
    pub fn register_at_head(&mut self, topic: TopicKey, policy: Policy) {
        if self.topics.contains_key(&topic) {
            return;
        }
        let mut fsm = TopicSyncFsm::new(self.cfg, topic, policy);
        fsm.from_head = true;
        self.topics.insert(topic, fsm);
        self.topic_order.push(topic);
    }

    #[must_use]
    pub fn active_conn(&self) -> Option<ConnGen> {
        self.transport.active_conn()
    }

    #[must_use]
    pub fn health(&self, topic: TopicKey) -> Option<StreamHealth> {
        self.topics.get(&topic).map(TopicSyncFsm::health)
    }

    #[must_use]
    pub fn topic_state(&self, topic: TopicKey) -> Option<TopicState> {
        self.topics.get(&topic).map(TopicSyncFsm::state)
    }

    #[must_use]
    pub fn pending_len(&self, topic: TopicKey) -> Option<usize> {
        self.topics.get(&topic).map(TopicSyncFsm::pending_len)
    }

    #[must_use]
    pub fn delivered_up_to(&self, topic: TopicKey) -> Option<SeqNum> {
        self.topics
            .get(&topic)
            .and_then(TopicSyncFsm::delivered_up_to)
    }

    #[must_use]
    pub fn overall_health(&self) -> StreamHealth {
        self.topics
            .values()
            .fold(StreamHealth::Healthy, |acc, fsm| acc.meet(fsm.health()))
    }

    #[must_use]
    pub fn topic_telemetry(&self, topic: TopicKey) -> Option<SyncTelemetry> {
        self.topics.get(&topic).map(TopicSyncFsm::telemetry)
    }

    #[must_use]
    pub fn telemetry(&self) -> SyncTelemetry {
        let mut agg = SyncTelemetry {
            zombie_gen_dropped: self.transport.zombie_gen_dropped(),
            reconnects: self.transport.reconnects(),
            ..SyncTelemetry::default()
        };
        for fsm in self.topics.values() {
            let t = fsm.telemetry();
            agg.frames_ingested = agg.frames_ingested.saturating_add(t.frames_ingested);
            agg.frames_emitted_live = agg
                .frames_emitted_live
                .saturating_add(t.frames_emitted_live);
            agg.frames_emitted_replay = agg
                .frames_emitted_replay
                .saturating_add(t.frames_emitted_replay);
            agg.duplicates_dropped = agg.duplicates_dropped.saturating_add(t.duplicates_dropped);
            agg.zombie_gen_dropped = agg.zombie_gen_dropped.saturating_add(t.zombie_gen_dropped);
            agg.stale_req_dropped = agg.stale_req_dropped.saturating_add(t.stale_req_dropped);
            agg.gaps_detected = agg.gaps_detected.saturating_add(t.gaps_detected);
            agg.fetch_chunks_sent = agg.fetch_chunks_sent.saturating_add(t.fetch_chunks_sent);
            agg.fetch_retries = agg.fetch_retries.saturating_add(t.fetch_retries);
            agg.reconnects = agg.reconnects.saturating_add(t.reconnects);
            agg.peak_pending_len = agg.peak_pending_len.max(t.peak_pending_len);
            agg.time_regressions = agg.time_regressions.saturating_add(t.time_regressions);
        }
        agg
    }

    pub fn operator_reset(
        &mut self,
        topic: TopicKey,
        epoch: Option<Epoch>,
        delivered_up_to: Option<SeqNum>,
    ) {
        if let Some(fsm) = self.topics.get_mut(&topic) {
            fsm.operator_reset(epoch, delivered_up_to);
        }
    }

    fn alloc_req_id(next_req_id: &mut u64) -> ReqId {
        let id = ReqId(*next_req_id);
        *next_req_id += 1;
        id
    }

    pub fn step(&mut self, now_ns: i64, input: NodeInput<P>) -> MuxStep<P> {
        let mut cmds = Vec::new();
        let mut emitted = Vec::new();
        let mut gaps = Vec::new();
        let mut wire_msg = None;
        let is_tick = matches!(input, NodeInput::Tick);

        let transport_ev = match input {
            NodeInput::Tick => TransportEvent::Tick,
            NodeInput::ConnectOk { conn } => TransportEvent::ConnectOk { conn },
            NodeInput::SocketClosed { conn } => TransportEvent::SocketClosed { conn },
            NodeInput::Wire(msg) => {
                let conn = msg.conn();
                wire_msg = Some(msg);
                TransportEvent::RxWire { conn }
            }
            NodeInput::ForceReconnect => TransportEvent::ForceReconnect,
        };

        let tstep = self.transport.step(now_ns, transport_ev);
        cmds.extend(tstep.cmds);

        if tstep.disconnected {
            for fsm in self.topics.values_mut() {
                fsm.on_disconnected();
            }
        }

        if let Some(conn) = tstep.just_connected {
            for &topic in &self.topic_order {
                if let Some(fsm) = self.topics.get_mut(&topic) {
                    let s = fsm.on_connected(now_ns, conn, &mut || {
                        Self::alloc_req_id(&mut self.next_req_id)
                    });
                    cmds.extend(s.reqs.into_iter().map(SocketCmd::Send));
                    emitted.extend(s.emitted);
                }
            }
        }

        let mut need_reconnect = false;
        if let Some(conn) = tstep.active_conn {
            if let Some(msg) = wire_msg
                && msg.conn() == conn
                && let Some(fsm) = self.topics.get_mut(&msg.topic())
            {
                let s = fsm.on_wire(now_ns, conn, msg, &mut || {
                    Self::alloc_req_id(&mut self.next_req_id)
                });
                cmds.extend(s.reqs.into_iter().map(SocketCmd::Send));
                emitted.extend(s.emitted);
                gaps.extend(s.gap);
                need_reconnect |= s.force_reconnect;
            }
            if is_tick {
                for &topic in &self.topic_order {
                    if let Some(fsm) = self.topics.get_mut(&topic) {
                        let s = fsm.on_tick(now_ns, conn, &mut || {
                            Self::alloc_req_id(&mut self.next_req_id)
                        });
                        cmds.extend(s.reqs.into_iter().map(SocketCmd::Send));
                        emitted.extend(s.emitted);
                        need_reconnect |= s.force_reconnect;
                    }
                }
            }
        }

        if need_reconnect {
            let rstep = self.transport.step(now_ns, TransportEvent::ForceReconnect);
            cmds.extend(rstep.cmds);
            if rstep.disconnected {
                for fsm in self.topics.values_mut() {
                    fsm.on_disconnected();
                }
            }
        }

        MuxStep {
            cmds,
            emitted,
            overall_health: self.overall_health(),
            gaps,
        }
    }
}
