use std::cell::Cell;
use std::collections::BTreeMap;

use crate::domain::{
    ClientStep, EmissionMode, Envelope, Epoch, EventId, FetchRange, FetchReply, GapReason,
    Heartbeat, Policy, SeqNum, StreamEvent, StreamGap, TimestampNs, TopicKey,
};
use crate::repair;
use crate::sheaf::{BoundedPagedLog, IntervalSet, WarmStore};

/// Origin or relay node for a single `(Epoch, TopicKey)` stream.
pub struct ServerNode<P> {
    epoch: Epoch,
    topic: TopicKey,
    next_seq: SeqNum,
    log: BoundedPagedLog<StreamEvent<P>>,
    warm_store: Option<Box<dyn WarmStore<P>>>,
    warm_fetches: Cell<u64>,
}

impl<P: Clone> ServerNode<P> {
    #[must_use]
    pub fn new(epoch: Epoch, topic: TopicKey, page_size: usize, max_pages: usize) -> Self {
        Self {
            epoch,
            topic,
            next_seq: SeqNum(1),
            log: BoundedPagedLog::new(page_size, max_pages),
            warm_store: None,
            warm_fetches: Cell::new(0),
        }
    }

    #[must_use]
    pub fn warm_fetches(&self) -> u64 {
        self.warm_fetches.get()
    }

    #[must_use]
    pub fn with_warm_store(mut self, store: Box<dyn WarmStore<P>>) -> Self {
        self.warm_store = Some(store);
        self
    }

    pub fn attach_warm_store(&mut self, store: Box<dyn WarmStore<P>>) {
        self.warm_store = Some(store);
    }

    #[must_use]
    pub const fn epoch(&self) -> Epoch {
        self.epoch
    }

    #[must_use]
    pub const fn topic(&self) -> TopicKey {
        self.topic
    }

    #[must_use]
    pub fn head_seq(&self) -> Option<SeqNum> {
        self.log.last().map(|e| e.id.seqnum)
    }

    #[must_use]
    pub fn ram_first(&self) -> Option<SeqNum> {
        self.log.first().map(|e| e.id.seqnum)
    }

    #[must_use]
    pub fn available_first(&self) -> Option<SeqNum> {
        let ram = self.ram_first();
        let warm = self
            .warm_store
            .as_ref()
            .and_then(|s| s.coverage(self.epoch, self.topic).first());
        match (warm, ram) {
            (Some(w), Some(r)) => Some(w.min(r)),
            (Some(w), None) => Some(w),
            (None, r) => r,
        }
    }

    pub fn restart_epoch(&mut self, new_epoch: Epoch) {
        self.epoch = new_epoch;
        self.next_seq = SeqNum(1);
        self.log.clear();
    }

    pub fn publish(&mut self, ts_ns: TimestampNs, payload: P) -> StreamEvent<P> {
        let seqnum = self.next_seq;
        self.next_seq = seqnum.next();
        let event = StreamEvent {
            id: EventId {
                epoch: self.epoch,
                topic: self.topic,
                seqnum,
            },
            ts_ns,
            payload,
        };
        self.log.push(event.clone());
        event
    }

    /// Preserves the upstream `EventId` for multi-hop relays.
    pub fn ingest_forwarded(&mut self, event: StreamEvent<P>) {
        if event.id.topic != self.topic {
            return;
        }
        if event.id.epoch != self.epoch {
            if event.id.epoch > self.epoch {
                self.epoch = event.id.epoch;
                self.log.clear();
                self.next_seq = event.id.seqnum;
            } else {
                return;
            }
        }
        if event.id.seqnum < self.next_seq {
            return;
        }
        if self.log.is_empty() || event.id.seqnum == self.next_seq {
            self.next_seq = event.id.seqnum.next();
            self.log.push(event);
        }
    }

    #[must_use]
    pub fn heartbeat(&self, ts_ns: TimestampNs) -> Heartbeat {
        Heartbeat {
            epoch: self.epoch,
            topic: self.topic,
            head_seq: self.head_seq(),
            ts_ns,
        }
    }

    #[must_use]
    pub fn fetch(&self, request: FetchRange) -> FetchReply<P> {
        if request.epoch != self.epoch
            || request.topic != self.topic
            || request.start.0 > request.end.0
        {
            return FetchReply {
                epoch: self.epoch,
                topic: self.topic,
                start: request.start,
                end: request.end,
                events: Vec::new(),
                available_first: self.available_first(),
            };
        }

        let ram_first = self.ram_first();
        let mut events = Vec::new();

        if let Some(store) = &self.warm_store {
            let need_warm = ram_first.is_none_or(|rf| request.start < rf);
            if need_warm {
                let warm_end = match ram_first {
                    Some(rf) => SeqNum(rf.0.saturating_sub(1).min(request.end.0)),
                    None => request.end,
                };
                if request.start <= warm_end {
                    let warm_req = FetchRange {
                        epoch: request.epoch,
                        topic: request.topic,
                        start: request.start,
                        end: warm_end,
                    };
                    self.warm_fetches
                        .set(self.warm_fetches.get().saturating_add(1));
                    events.extend(store.read_range(warm_req));
                }
            }
        }

        let ram_start = match events.last() {
            Some(last) => last.id.seqnum.next().max(request.start),
            None => request.start,
        };
        if ram_start <= request.end {
            events.extend(self.log.slice_available(ram_start, request.end));
        }

        FetchReply {
            epoch: self.epoch,
            topic: self.topic,
            start: request.start,
            end: request.end,
            events,
            available_first: self.available_first(),
        }
    }

    #[must_use]
    pub fn warm_store(&self) -> Option<&dyn WarmStore<P>> {
        self.warm_store.as_deref()
    }

    pub fn warm_store_mut(&mut self) -> Option<&mut Box<dyn WarmStore<P>>> {
        self.warm_store.as_mut()
    }
}

/// Pure-logic per-topic stream client supporting `LatestOnly`, `Unordered`, and `Ordered` policies.
#[derive(Debug, Clone)]
pub struct TopicClient<P> {
    topic: TopicKey,
    policy: Policy,
    epoch: Option<Epoch>,
    delivered_up_to: Option<SeqNum>,
    last_ts_ns: Option<TimestampNs>,
    seen: IntervalSet,
    reorder_buf: BTreeMap<SeqNum, StreamEvent<P>>,
    outstanding: Option<FetchRange>,
    observed_head: SeqNum,
    fault: Option<StreamGap>,
}

impl<P> TopicClient<P> {
    #[must_use]
    pub const fn new(topic: TopicKey, policy: Policy) -> Self {
        Self {
            topic,
            policy,
            epoch: None,
            delivered_up_to: None,
            last_ts_ns: None,
            seen: IntervalSet::new(),
            reorder_buf: BTreeMap::new(),
            outstanding: None,
            observed_head: SeqNum(0),
            fault: None,
        }
    }

    #[must_use]
    pub const fn with_cursor(
        topic: TopicKey,
        policy: Policy,
        epoch: Epoch,
        delivered_up_to: SeqNum,
    ) -> Self {
        Self {
            topic,
            policy,
            epoch: Some(epoch),
            delivered_up_to: Some(delivered_up_to),
            last_ts_ns: None,
            seen: IntervalSet::new(),
            reorder_buf: BTreeMap::new(),
            outstanding: None,
            observed_head: SeqNum(0),
            fault: None,
        }
    }

    #[must_use]
    pub const fn topic(&self) -> TopicKey {
        self.topic
    }

    #[must_use]
    pub const fn policy(&self) -> Policy {
        self.policy
    }

    #[must_use]
    pub const fn epoch(&self) -> Option<Epoch> {
        self.epoch
    }

    #[must_use]
    pub const fn delivered_up_to(&self) -> Option<SeqNum> {
        self.delivered_up_to
    }

    #[must_use]
    pub fn next_expected_seq(&self) -> SeqNum {
        self.delivered_up_to.map_or(SeqNum(1), SeqNum::next)
    }

    pub fn reset_epoch(&mut self, epoch: Epoch) {
        self.epoch = Some(epoch);
        self.delivered_up_to = None;
        self.last_ts_ns = None;
        self.seen = IntervalSet::new();
        self.reorder_buf.clear();
        self.outstanding = None;
        self.observed_head = SeqNum(0);
        self.fault = None;
    }

    fn check_epoch(
        &mut self,
        event_epoch: Epoch,
        got_seq: Option<SeqNum>,
    ) -> Result<Epoch, StreamGap> {
        match self.epoch {
            Some(expected) if expected != event_epoch => Err(StreamGap {
                topic: self.topic,
                reason: GapReason::EpochMismatch,
                expected_seq: Some(self.next_expected_seq()),
                got_seq,
            }),
            Some(expected) => Ok(expected),
            None => {
                self.epoch = Some(event_epoch);
                Ok(event_epoch)
            }
        }
    }

    fn check_monotone_ts(&mut self, event: &StreamEvent<P>) -> Result<(), StreamGap> {
        if let Some(prev_ts) = self.last_ts_ns
            && event.ts_ns < prev_ts
        {
            return Err(StreamGap {
                topic: self.topic,
                reason: GapReason::NonMonotoneTime,
                expected_seq: Some(self.next_expected_seq()),
                got_seq: Some(event.id.seqnum),
            });
        }
        self.last_ts_ns = Some(event.ts_ns);
        Ok(())
    }

    pub fn on_event(&mut self, event: StreamEvent<P>) -> ClientStep<P> {
        if event.id.topic != self.topic {
            return ClientStep::empty();
        }
        if let Some(gap) = self.fault {
            return ClientStep {
                action: Err(gap),
                emitted: Vec::new(),
            };
        }
        let epoch = match self.check_epoch(event.id.epoch, Some(event.id.seqnum)) {
            Ok(e) => e,
            Err(gap) => {
                return ClientStep {
                    action: Err(gap),
                    emitted: Vec::new(),
                };
            }
        };

        match self.policy {
            Policy::LatestOnly => self.on_event_latest_only(event),
            Policy::Unordered => self.on_event_unordered(event),
            Policy::Ordered => self.on_event_ordered(epoch, event),
        }
    }

    fn on_event_latest_only(&mut self, event: StreamEvent<P>) -> ClientStep<P> {
        if self
            .delivered_up_to
            .is_some_and(|delivered| event.id.seqnum <= delivered)
        {
            return ClientStep::empty();
        }
        if let Err(gap) = self.check_monotone_ts(&event) {
            return ClientStep {
                action: Err(gap),
                emitted: Vec::new(),
            };
        }
        self.delivered_up_to = Some(event.id.seqnum);
        ClientStep {
            action: Ok(None),
            emitted: vec![Envelope {
                event,
                mode: EmissionMode::Live,
            }],
        }
    }

    fn on_event_unordered(&mut self, event: StreamEvent<P>) -> ClientStep<P> {
        let seq = event.id.seqnum;
        if self.seen.contains(seq) {
            return ClientStep::empty();
        }
        self.seen.insert(seq, seq);
        if self.delivered_up_to.is_none_or(|d| seq > d) {
            self.delivered_up_to = Some(seq);
        }
        ClientStep {
            action: Ok(None),
            emitted: vec![Envelope {
                event,
                mode: EmissionMode::Live,
            }],
        }
    }

    fn on_event_ordered(&mut self, epoch: Epoch, event: StreamEvent<P>) -> ClientStep<P> {
        let seq = event.id.seqnum;
        let expected = self.next_expected_seq();
        if seq < expected {
            return ClientStep::empty();
        }
        self.observed_head = self.observed_head.max(seq);
        self.reorder_buf.entry(seq).or_insert(event);
        let replay = self.outstanding.is_some();
        if let Some(req) = self.outstanding
            && !(req.start.0..=req.end.0).all(|n| self.reorder_buf.contains_key(&SeqNum(n)))
        {
            return ClientStep::empty();
        }
        let batch = repair::extend(
            Vec::new(),
            &mut self.reorder_buf,
            expected,
            self.last_ts_ns,
            true,
        );
        self.finish(epoch, batch, replay)
    }

    pub fn on_heartbeat(&mut self, hb: Heartbeat) -> ClientStep<P> {
        if hb.topic != self.topic || self.policy != Policy::Ordered {
            return ClientStep::empty();
        }
        if let Some(gap) = self.fault {
            return ClientStep {
                action: Err(gap),
                emitted: Vec::new(),
            };
        }
        if let Err(gap) = self.check_epoch(hb.epoch, hb.head_seq) {
            return ClientStep {
                action: Err(gap),
                emitted: Vec::new(),
            };
        }
        if let Some(head) = hb.head_seq {
            self.observed_head = self.observed_head.max(head);
        }
        if self.outstanding.is_some() {
            return ClientStep::empty();
        }
        self.finish(hb.epoch, Ok(Vec::new()), false)
    }

    pub fn on_fetch_reply(&mut self, reply: FetchReply<P>) -> ClientStep<P> {
        if let Some(gap) = self.fault {
            return ClientStep {
                action: Err(gap),
                emitted: Vec::new(),
            };
        }
        let Some(req) = self.outstanding else {
            return ClientStep::empty();
        };
        if (reply.topic, reply.start, reply.end) != (req.topic, req.start, req.end) {
            return ClientStep::empty();
        }
        let batch = repair::stage(req, reply, &mut self.reorder_buf, self.last_ts_ns, true);
        self.finish(req.epoch, batch, true)
    }

    fn finish(
        &mut self,
        epoch: Epoch,
        batch: Result<Vec<StreamEvent<P>>, GapReason>,
        replay: bool,
    ) -> ClientStep<P> {
        let events = match batch {
            Ok(events) => events,
            Err(reason) => {
                let gap = StreamGap {
                    topic: self.topic,
                    reason,
                    expected_seq: Some(self.next_expected_seq()),
                    got_seq: None,
                };
                self.fault = Some(gap);
                return ClientStep {
                    action: Err(gap),
                    emitted: Vec::new(),
                };
            }
        };
        if let Some(last) = events.last() {
            self.last_ts_ns = Some(last.ts_ns);
            self.delivered_up_to = Some(last.id.seqnum);
        }
        let start = self.next_expected_seq();
        self.outstanding = (start <= self.observed_head).then(|| FetchRange {
            epoch,
            topic: self.topic,
            start,
            end: self
                .reorder_buf
                .keys()
                .next()
                .map_or(self.observed_head, |seq| SeqNum(seq.0 - 1)),
        });
        let emitted = events
            .into_iter()
            .map(|event| Envelope {
                mode: if event.id.seqnum < self.observed_head {
                    EmissionMode::ReplayHistorical
                } else if replay {
                    EmissionMode::ReplayFrontier
                } else {
                    EmissionMode::Live
                },
                event,
            })
            .collect();
        ClientStep {
            action: Ok(self.outstanding),
            emitted,
        }
    }
}
