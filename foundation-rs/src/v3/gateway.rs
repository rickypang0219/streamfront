use super::Frame;
use crate::{Epoch, FetchRange, SeqNum, TimestampNs, TopicKey};
use std::collections::VecDeque;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FetchError {
    Defer,
    Checkpoint,
    Reject,
}

#[derive(Debug, Clone, Copy)]
pub struct Window {
    pub rows: usize,
    pub max_gap: u64,
    pub max_chunk: usize,
    pub max_frame_bytes: u64,
}
const SECOND: u128 = 1_000_000_000;

#[derive(Debug)]
pub struct Bucket {
    rate: u64,
    burst: u64,
    credit: u128,
    last: i64,
    charged: u64,
}

impl Bucket {
    pub fn new(bytes_per_second: u64, burst: u64) -> Self {
        assert!(
            bytes_per_second > 0 && burst > 0,
            "rate and burst must be positive"
        );
        Self {
            rate: bytes_per_second,
            burst,
            credit: u128::from(burst) * SECOND,
            last: 0,
            charged: 0,
        }
    }
    pub const fn charged(&self) -> u64 {
        self.charged
    }
    pub fn take(&mut self, size: u64, now: TimestampNs) -> bool {
        if now.0 < self.last || size == 0 {
            return false;
        }
        let extra = u128::from(now.0.abs_diff(self.last)) * u128::from(self.rate);
        self.last = now.0;
        self.credit = self
            .credit
            .saturating_add(extra)
            .min(u128::from(self.burst) * SECOND);
        let cost = u128::from(size) * SECOND;
        if cost > self.credit {
            return false;
        }
        self.credit -= cost;
        self.charged = self.charged.saturating_add(size);
        true
    }
}

/// Share these reservations across all topics on the same constrained link.
#[derive(Debug)]
pub struct LinkBudget {
    pub live: Bucket,
    pub repair: Bucket,
}

/// No storage interface exists on the WAN request path.
pub struct RamGateway<P> {
    topic: TopicKey,
    epoch: Epoch,
    limits: Window,
    known: SeqNum,
    rows: VecDeque<(Frame<P>, u64)>,
}

impl<P: Clone> RamGateway<P> {
    pub fn new(topic: TopicKey, epoch: Epoch, limits: Window) -> Self {
        assert!(
            limits.rows > 0
                && limits.max_gap > 0
                && limits.max_chunk > 0
                && limits.max_frame_bytes > 0
        );
        Self {
            topic,
            epoch,
            limits,
            known: SeqNum(0),
            rows: VecDeque::new(),
        }
    }
    pub fn reset(&mut self, epoch: Epoch) -> bool {
        if epoch <= self.epoch {
            return false;
        }
        self.epoch = epoch;
        self.known = SeqNum(0);
        self.rows.clear();
        true
    }
    pub fn append(&mut self, frame: Frame<P>, wire_bytes: u64) -> bool {
        let key = frame.event.id;
        if key.topic != self.topic
            || key.epoch != self.epoch
            || !(1..=self.limits.max_frame_bytes).contains(&wire_bytes)
        {
            return false;
        }
        if self
            .rows
            .back()
            .is_some_and(|(f, _)| f.event.id.seqnum.0.checked_add(1) != Some(key.seqnum.0))
        {
            return false;
        }
        self.known = self.known.max(frame.head);
        if self.rows.len() == self.limits.rows {
            self.rows.pop_front();
        }
        self.rows.push_back((frame, wire_bytes));
        true
    }
    pub fn live(&self, link: &mut LinkBudget, now: TimestampNs, wanted: bool) -> Option<Frame<P>> {
        let (frame, size) = self.rows.back()?;
        (wanted && link.live.take(*size, now)).then(|| frame.clone().forward(self.known, true))
    }
    pub fn fetch(
        &self,
        req: FetchRange,
        link: &mut LinkBudget,
        now: TimestampNs,
    ) -> Result<Vec<Frame<P>>, FetchError> {
        if req.epoch != self.epoch
            || req.topic != self.topic
            || req.start.0 == 0
            || req.end < req.start
        {
            return Err(FetchError::Reject);
        }
        let count = usize::try_from(req.end.0 - req.start.0 + 1).map_err(|_| FetchError::Reject)?;
        if count > self.limits.max_chunk {
            return Err(FetchError::Reject);
        }
        let first = self
            .rows
            .front()
            .ok_or(FetchError::Checkpoint)?
            .0
            .event
            .id
            .seqnum
            .0;
        let last = self
            .rows
            .back()
            .ok_or(FetchError::Checkpoint)?
            .0
            .event
            .id
            .seqnum
            .0;
        if req.start.0 < first || last.saturating_sub(req.start.0) > self.limits.max_gap {
            return Err(FetchError::Checkpoint);
        }
        if req.end.0 > last {
            return Err(FetchError::Defer);
        }
        let offset = usize::try_from(req.start.0 - first).map_err(|_| FetchError::Reject)?;
        let range = offset..offset + count;
        let cost = self
            .rows
            .range(range.clone())
            .try_fold(0u64, |a, (_, n)| a.checked_add(*n))
            .ok_or(FetchError::Reject)?;
        if cost > link.repair.burst {
            return Err(FetchError::Checkpoint);
        }
        if !link.repair.take(cost, now) {
            return Err(FetchError::Defer);
        }
        Ok(self
            .rows
            .range(range)
            .map(|(f, _)| f.clone().forward(self.known, true))
            .collect())
    }
}
