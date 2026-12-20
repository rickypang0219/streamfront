#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Epoch(pub u64);

impl Epoch {
    /// Nanoseconds since the UNIX epoch. Use at every collector process start unless the
    /// publish path persists before fan-out: a same-epoch restart reuses seqnums of rows that
    /// were sent live but never persisted.
    #[must_use]
    pub fn fresh() -> Self {
        let ns = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_nanos());
        Self(u64::try_from(ns).unwrap_or(u64::MAX))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SeqNum(pub u64);

impl SeqNum {
    #[must_use]
    pub const fn next(self) -> Self {
        Self(self.0 + 1)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct TimestampNs(pub i64);

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct TopicKey {
    pub origin: &'static str,
    pub exchange: &'static str,
    pub symbol: &'static str,
    pub kind: &'static str,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct EventId {
    pub epoch: Epoch,
    pub topic: TopicKey,
    pub seqnum: SeqNum,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum StreamHealth {
    Faulted,
    Offline,
    Syncing,
    Healthy,
}

impl StreamHealth {
    #[must_use]
    pub fn meet(self, other: Self) -> Self {
        self.min(other)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum EmissionMode {
    Live,
    ReplayHistorical,
    ReplayFrontier,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamEvent<P> {
    pub id: EventId,
    pub ts_ns: TimestampNs,
    pub payload: P,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Envelope<P> {
    pub event: StreamEvent<P>,
    pub mode: EmissionMode,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Heartbeat {
    pub epoch: Epoch,
    pub topic: TopicKey,
    pub head_seq: Option<SeqNum>,
    pub ts_ns: TimestampNs,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FetchRange {
    pub epoch: Epoch,
    pub topic: TopicKey,
    pub start: SeqNum,
    pub end: SeqNum,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FetchReply<P> {
    pub epoch: Epoch,
    pub topic: TopicKey,
    pub start: SeqNum,
    pub end: SeqNum,
    pub events: Vec<StreamEvent<P>>,
    pub available_first: Option<SeqNum>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum GapReason {
    Evicted,
    EpochMismatch,
    NonMonotoneTime,
    InvalidReply,
    CursorAhead,
    /// The publisher started a new epoch; the network FSM resubscribed from seq 1 (or head).
    EpochRollover,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StreamGap {
    pub topic: TopicKey,
    pub reason: GapReason,
    pub expected_seq: Option<SeqNum>,
    pub got_seq: Option<SeqNum>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Policy {
    LatestOnly,
    Unordered,
    Ordered,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SyncAck {
    pub epoch: Epoch,
    pub topic: TopicKey,
    pub verified_up_to: SeqNum,
    pub verified_at_ns: TimestampNs,
}

pub type StreamAction = Result<Option<FetchRange>, StreamGap>;

#[must_use = "unhandled ClientStep drops FetchRange requests or ignores StreamGap errors"]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClientStep<P> {
    pub action: StreamAction,
    pub emitted: Vec<Envelope<P>>,
}

impl<P> ClientStep<P> {
    pub fn empty() -> Self {
        Self {
            action: Ok(None),
            emitted: Vec::new(),
        }
    }
}
