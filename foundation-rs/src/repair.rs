//! Shared validation for the synchronous and network clients.

use std::collections::BTreeMap;

use crate::{FetchRange, FetchReply, GapReason, SeqNum, StreamEvent, TimestampNs};

pub(crate) fn stage<P>(
    request: FetchRange,
    reply: FetchReply<P>,
    pending: &mut BTreeMap<SeqNum, StreamEvent<P>>,
    last_ts: Option<TimestampNs>,
    strict_time: bool,
) -> Result<Vec<StreamEvent<P>>, GapReason> {
    if reply.epoch != request.epoch {
        return Err(GapReason::EpochMismatch);
    }
    if (reply.topic, reply.start, reply.end) != (request.topic, request.start, request.end) {
        return Err(GapReason::InvalidReply);
    }
    let mut rows = BTreeMap::new();
    for event in reply.events {
        let id = event.id;
        if id.epoch != request.epoch {
            return Err(GapReason::EpochMismatch);
        }
        if id.topic != request.topic || id.seqnum < request.start || id.seqnum > request.end {
            return Err(GapReason::InvalidReply);
        }
        rows.entry(id.seqnum).or_insert(event);
    }
    let mut batch = Vec::new();
    for n in request.start.0..=request.end.0 {
        let seq = SeqNum(n);
        let event = pending
            .remove(&seq)
            .or_else(|| rows.remove(&seq))
            .ok_or(GapReason::Evicted)?;
        batch.push(event);
    }
    extend(batch, pending, request.end.next(), last_ts, strict_time)
}

pub(crate) fn extend<P>(
    mut batch: Vec<StreamEvent<P>>,
    pending: &mut BTreeMap<SeqNum, StreamEvent<P>>,
    mut next: SeqNum,
    mut last_ts: Option<TimestampNs>,
    strict_time: bool,
) -> Result<Vec<StreamEvent<P>>, GapReason> {
    while let Some(event) = pending.remove(&next) {
        batch.push(event);
        next = next.next();
    }
    for event in &batch {
        // The synchronous client faults on regression; the network FSM counts it instead.
        if strict_time && last_ts.is_some_and(|previous| event.ts_ns < previous) {
            return Err(GapReason::NonMonotoneTime);
        }
        last_ts = Some(event.ts_ns);
    }
    Ok(batch)
}
