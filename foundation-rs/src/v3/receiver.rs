use super::{FetchError, Frame, LinkBudget, RamGateway};
use crate::{
    AgeBudget, ConnGen, Epoch, EventId, FetchRange, FetchReply, Heartbeat, NetConfig, NodeInput,
    NodeStep, Policy, ProdNetNode, ReqId, SeqNum, SignalModel, SignalProcessor, SocketCmd,
    StreamEvent, StreamHealth, TimestampNs, WireMsg, WireReq,
};

const CONNECTION: ConnGen = ConnGen(1);

/// Ordered leg of a logical subscription. The transport adapter owns real sockets.
/// A fresh epoch replaces the model, the fold cursor and any uncommitted result together.
pub struct Receiver<P, M: SignalModel<P>> {
    config: NetConfig,
    budget: AgeBudget,
    cursor: EventId,
    last_ts: TimestampNs,
    observed_ts: TimestampNs,
    last_event: Option<StreamEvent<P>>,
    future: Option<(Epoch, SeqNum, TimestampNs)>,
    clock: Option<Box<dyn Fn() -> TimestampNs + Send + Sync>>,
    suspended: bool,
    processor: SignalProcessor<M>,
    node: ProdNetNode<P>,
    head: SeqNum,
    veto: SeqNum,
    blocked: bool,
    request: Option<(ReqId, FetchRange)>,
    candidate: Option<(EventId, M::Signal)>,
}

impl<P: Clone + PartialEq, M: SignalModel<P>> Receiver<P, M> {
    pub fn new(
        cursor: EventId,
        model: M,
        budget: AgeBudget,
        config: NetConfig,
        last_ts: TimestampNs,
    ) -> Self {
        assert!(config.validate().is_ok() && last_ts.0 >= 0 && cursor.seqnum.0 < u64::MAX);
        let mut node = ProdNetNode::with_cursor(
            config,
            cursor.topic,
            Policy::Ordered,
            cursor.epoch,
            cursor.seqnum,
        );
        let _ = node.step(0, NodeInput::Tick);
        let open = node.step(1, NodeInput::ConnectOk { conn: CONNECTION });
        let [SocketCmd::Send(WireReq::Subscribe { req_id, .. })] = open.cmds.as_slice() else {
            unreachable!("initial subscription")
        };
        let _ = node.step(
            2,
            NodeInput::Wire(WireMsg::SubAck {
                conn: CONNECTION,
                req_id: *req_id,
                topic: cursor.topic,
                epoch: cursor.epoch,
                head_seq: Some(cursor.seqnum),
            }),
        );
        Self {
            config,
            budget,
            cursor,
            last_ts,
            observed_ts: last_ts,
            last_event: None,
            future: None,
            clock: None,
            suspended: false,
            processor: SignalProcessor::with_cursor(model, cursor),
            node,
            head: cursor.seqnum,
            veto: cursor.seqnum,
            blocked: false,
            request: None,
            candidate: None,
        }
    }
    /// Use a fresh wall-clock sample after the model fold, before evaluation.
    #[must_use]
    pub fn with_clock(mut self, clock: impl Fn() -> TimestampNs + Send + Sync + 'static) -> Self {
        self.clock = Some(Box::new(clock));
        self
    }
    fn reseed(&mut self, anchor: EventId, model: M, last_ts: TimestampNs) {
        let clock = self.clock.take();
        *self = Self::new(anchor, model, self.budget, self.config, last_ts);
        self.clock = clock;
    }
    pub const fn cursor(&self) -> EventId {
        self.cursor
    }
    pub const fn head(&self) -> SeqNum {
        self.head
    }
    pub const fn model(&self) -> &M {
        self.processor.model()
    }
    pub fn health(&self) -> StreamHealth {
        if self.blocked {
            return StreamHealth::Faulted;
        }
        if self.suspended {
            return StreamHealth::Offline;
        }
        if self.cursor.seqnum < self.head || self.cursor.seqnum <= self.veto {
            return StreamHealth::Syncing;
        }
        self.node.health()
    }
    pub fn missing(&self) -> Option<FetchRange> {
        self.pending_request().map(|(_, r)| r)
    }
    pub const fn pending_request(&self) -> Option<(ReqId, FetchRange)> {
        if self.suspended { None } else { self.request }
    }
    pub fn suspend(&mut self) {
        self.candidate = None;
        self.suspended = true;
        self.veto = self.veto.max(self.cursor.seqnum);
    }
    pub fn resume(&mut self, available: EventId, now: TimestampNs) -> bool {
        if !self.admit(available, available.seqnum, TimestampNs(0))
            || !self.suspended
            || self.blocked
            || available.seqnum < self.head
        {
            return false;
        }
        self.suspended = false;
        let _ = self.announce(available, now);
        !self.blocked
    }
    pub fn freeze(&mut self) {
        self.blocked = true;
        self.candidate = None;
        self.request = None;
    }
    pub fn reset_epoch(&mut self, epoch: Epoch, model: M) -> bool {
        let future = self.future;
        if epoch <= self.cursor.epoch || future.is_some_and(|(e, _, _)| epoch < e) {
            return false;
        }
        let anchor = EventId {
            topic: self.cursor.topic,
            epoch,
            seqnum: SeqNum(0),
        };
        self.reseed(anchor, model, TimestampNs(0));
        if let Some((e, head, ts)) = future
            && e == epoch
        {
            self.head = head;
            self.observed_ts = ts;
        }
        true
    }
    pub fn restore(&mut self, cursor: EventId, model: M, last_ts: TimestampNs) -> bool {
        if !self.same_stream(cursor)
            || cursor.seqnum <= self.cursor.seqnum
            || cursor.seqnum < self.head
            || self.future.is_some()
            || self.suspended
            || cursor.seqnum.0 == u64::MAX
            || last_ts < self.observed_ts
        {
            return false;
        }
        self.reseed(cursor, model, last_ts);
        true
    }
    fn same_stream(&self, id: EventId) -> bool {
        id.topic == self.cursor.topic && id.epoch == self.cursor.epoch
    }
    fn admit(&mut self, key: EventId, head: SeqNum, ts: TimestampNs) -> bool {
        if key.topic != self.cursor.topic || key.epoch < self.cursor.epoch {
            return false;
        }
        if head.0 == u64::MAX {
            self.freeze();
            return false;
        }
        if key.epoch == self.cursor.epoch {
            return true;
        }
        self.freeze();
        match self.future {
            Some((e, known, time)) if e == key.epoch => {
                self.future = Some((e, known.max(head), time.max(ts)));
            }
            Some((e, _, _)) if e > key.epoch => (),
            _ => self.future = Some((key.epoch, head, ts)),
        }
        false
    }
    fn observe(&mut self, frame: &Frame<P>) {
        self.head = self.head.max(frame.head);
        self.observed_ts = self.observed_ts.max(frame.event.ts_ns);
        if !frame.valid {
            self.veto = self.veto.max(frame.event.id.seqnum);
        }
    }
    fn conflict(&self, f: &Frame<P>) -> bool {
        if f.event.id == self.cursor {
            return self.last_event.as_ref().is_some_and(|e| e != &f.event);
        }
        self.node
            .pending_event(f.event.id.seqnum)
            .is_some_and(|e| e != &f.event)
    }
    #[must_use]
    pub fn receive(&mut self, frame: Frame<P>, now: TimestampNs) -> Vec<Frame<P>> {
        let id = frame.event.id;
        if !self.admit(id, frame.head, frame.event.ts_ns) || self.suspended {
            return vec![];
        }
        self.observe(&frame);
        if self.blocked || self.conflict(&frame) {
            self.freeze();
            return vec![];
        }
        let step = self.node.step(
            now.0,
            NodeInput::Wire(WireMsg::Event {
                conn: CONNECTION,
                event: frame.event,
            }),
        );
        self.apply(step, now)
    }
    #[must_use]
    pub fn announce(&mut self, available: EventId, now: TimestampNs) -> Vec<Frame<P>> {
        if !self.admit(available, available.seqnum, TimestampNs(0))
            || self.blocked
            || self.suspended
        {
            return vec![];
        }
        self.head = self.head.max(available.seqnum);
        let hb = Heartbeat {
            topic: available.topic,
            epoch: available.epoch,
            head_seq: Some(available.seqnum),
            ts_ns: now,
        };
        let step = self.node.step(
            now.0,
            NodeInput::Wire(WireMsg::Heartbeat {
                conn: CONNECTION,
                hb,
            }),
        );
        self.apply(step, now)
    }
    fn apply(&mut self, step: NodeStep<P>, now: TimestampNs) -> Vec<Frame<P>> {
        if step.health == StreamHealth::Faulted
            || step
                .emitted
                .first()
                .is_some_and(|e| e.event.ts_ns < self.last_ts)
        {
            self.freeze();
            return vec![];
        }
        if step.health == StreamHealth::Healthy {
            self.request = None;
        }
        for cmd in &step.cmds {
            if let SocketCmd::Send(WireReq::Fetch { req_id, range, .. }) = cmd {
                self.request = Some((*req_id, *range));
            }
        }
        let Some(tail) = step.emitted.last() else {
            return vec![];
        };
        self.candidate = None;
        self.cursor = tail.event.id;
        self.last_ts = tail.event.ts_ns;
        self.last_event = Some(tail.event.clone());
        let allow = self.health() == StreamHealth::Healthy;
        let signal = self.processor.on_step_if_fresh(&step, &self.node, |e| {
            allow
                && self.budget.accepts(
                    e.event.ts_ns,
                    self.clock.as_ref().map_or(now, |clock| clock()),
                )
        });
        match signal {
            Err(_) => {
                self.freeze();
                return vec![];
            }
            Ok(Some(value)) => self.candidate = Some((self.cursor, value)),
            Ok(None) => {}
        }
        step.emitted
            .into_iter()
            .map(|e| Frame {
                valid: allow && e.event.id == self.cursor,
                event: e.event,
                head: self.head,
            })
            .collect()
    }
    /// Accept exactly one correlated response. Late and superseded replies have no effect.
    #[must_use]
    pub fn resolve(
        &mut self,
        request: (ReqId, FetchRange),
        response: Result<Vec<Frame<P>>, FetchError>,
        now: TimestampNs,
    ) -> Vec<Frame<P>> {
        if self.pending_request() != Some(request) {
            return vec![];
        }
        let frames = match response {
            Ok(f) => f,
            Err(FetchError::Defer) => return vec![],
            Err(_) => {
                self.freeze();
                return vec![];
            }
        };
        let (req_id, r) = request;
        if u64::try_from(frames.len()).ok() != Some(r.end.0 - r.start.0 + 1)
            || frames.iter().zip(r.start.0..=r.end.0).any(|(f, n)| {
                f.event.id
                    != (EventId {
                        topic: r.topic,
                        epoch: r.epoch,
                        seqnum: SeqNum(n),
                    })
                    || f.head.0 == u64::MAX
                    || self.conflict(f)
            })
        {
            self.freeze();
            return vec![];
        }
        for f in &frames {
            self.observe(f);
        }
        let reply = FetchReply {
            epoch: r.epoch,
            topic: r.topic,
            start: r.start,
            end: r.end,
            events: frames.into_iter().map(|f| f.event).collect(),
            available_first: None,
        };
        self.request = None;
        let step = self.node.step(
            now.0,
            NodeInput::Wire(WireMsg::FetchReply {
                conn: CONNECTION,
                req_id,
                reply,
            }),
        );
        self.apply(step, now)
    }
    /// Drain follow-up requests without blocking the receive loop. Keep deferred work.
    #[must_use]
    pub fn repair(
        &mut self,
        gateway: &RamGateway<P>,
        link: &mut LinkBudget,
        now: TimestampNs,
        rounds: usize,
    ) -> Vec<Frame<P>> {
        let mut rows = vec![];
        for _ in 0..rounds {
            let Some(request) = self.pending_request() else {
                break;
            };
            let response = gateway.fetch(request.1, link, now);
            let stop = response.is_err();
            rows.extend(self.resolve(request, response, now));
            if stop {
                break;
            }
        }
        rows
    }
    /// Only this operation releases a candidate. Recheck the head and age at the sink.
    pub fn commit(&mut self, now: TimestampNs, sink: impl FnOnce(EventId, M::Signal)) -> bool {
        let Some((id, value)) = self.candidate.take() else {
            return false;
        };
        if self.health() != StreamHealth::Healthy
            || !self
                .budget
                .current(id, self.node.current_head(), self.last_ts, now)
        {
            return false;
        }
        sink(id, value);
        true
    }
}
