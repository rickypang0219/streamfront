//! Stateful `ZigZag` and canonical LEB128 over an explicitly negotiated topic binding.
use super::Frame;
use crate::{Epoch, EventId, SeqNum, StreamEvent, TimestampNs, TopicKey};

const LIMIT: usize = 256;
fn write_uint(mut value: u64, out: &mut Vec<u8>) {
    loop {
        let b = value.to_le_bytes()[0] & 127;
        value >>= 7;
        out.push(if value == 0 { b } else { b | 128 });
        if value == 0 {
            break;
        }
    }
}

fn read_uint(bytes: &mut std::slice::Iter<'_, u8>) -> Option<u64> {
    let mut n = 0;
    for shift in (0..=63).step_by(7) {
        let b = *bytes.next()?;
        if shift == 63 && b > 1 {
            return None;
        }
        n |= u64::from(b & 127) << shift;
        if b < 128 {
            return (shift == 0 || b != 0).then_some(n);
        }
    }
    None
}

/// One state per direction and channel. A full frame can replace a lost baseline.
pub struct DeltaBookCodec {
    topic: TopicKey,
    epoch: Epoch,
    channel: u64,
    seq: SeqNum,
    ts: TimestampNs,
    prev: Vec<i64>,
}
impl DeltaBookCodec {
    pub const fn new(topic: TopicKey, epoch: Epoch, channel: u64) -> Self {
        Self {
            topic,
            epoch,
            channel,
            seq: SeqNum(0),
            ts: TimestampNs(0),
            prev: Vec::new(),
        }
    }
    pub fn encode(&mut self, frame: &Frame<Vec<i64>>, full: bool) -> Option<Vec<u8>> {
        let event = &frame.event;
        let key = event.id;
        let values = &event.payload;
        if key.topic != self.topic
            || key.epoch != self.epoch
            || key.seqnum <= self.seq
            || frame.head.0 == u64::MAX
            || event.ts_ns < self.ts
            || !(1..=LIMIT).contains(&values.len())
        {
            return None;
        }
        let base = if full || self.prev.len() != values.len() {
            0
        } else {
            self.seq.0
        };
        let mut data = Vec::from(*b"SF3");
        data.push(u8::from(frame.valid));
        for field in [
            self.channel,
            self.epoch.0,
            key.seqnum.0,
            base,
            frame.head.0,
            u64::try_from(event.ts_ns.0).ok()?,
            u64::try_from(values.len()).ok()?,
        ] {
            write_uint(field, &mut data);
        }
        for (i, &v) in values.iter().enumerate() {
            let diff = if base == 0 {
                v
            } else {
                v.wrapping_sub(self.prev[i])
            };
            write_uint(
                u64::from_ne_bytes((diff.wrapping_shl(1) ^ (diff >> 63)).to_ne_bytes()),
                &mut data,
            );
        }
        self.prev.clone_from(values);
        self.seq = key.seqnum;
        self.ts = event.ts_ns;
        Some(data)
    }
    pub fn decode(&mut self, data: &[u8]) -> Option<Frame<Vec<i64>>> {
        let mut bytes = data.strip_prefix(b"SF3")?.iter();
        let flag = *bytes.next()?;
        if flag > 1
            || read_uint(&mut bytes)? != self.channel
            || Epoch(read_uint(&mut bytes)?) != self.epoch
        {
            return None;
        }
        let seq = SeqNum(read_uint(&mut bytes)?);
        let base = read_uint(&mut bytes)?;
        let head = SeqNum(read_uint(&mut bytes)?);
        let ts = TimestampNs(i64::try_from(read_uint(&mut bytes)?).ok()?);
        let count = usize::try_from(read_uint(&mut bytes)?).ok()?;
        if seq <= self.seq
            || head < seq
            || head.0 == u64::MAX
            || ts < self.ts
            || !(1..=LIMIT).contains(&count)
            || (base != 0 && (base != self.seq.0 || self.prev.len() != count))
        {
            return None;
        }
        let mut values = Vec::with_capacity(count);
        for i in 0..count {
            let raw = read_uint(&mut bytes)?;
            let half = i64::from_ne_bytes((raw >> 1).to_ne_bytes());
            let diff = if raw & 1 == 0 { half } else { !half };
            values.push(if base == 0 {
                diff
            } else {
                self.prev[i].wrapping_add(diff)
            });
        }
        if bytes.next().is_some() {
            return None;
        }
        self.seq = seq;
        self.ts = ts;
        self.prev.clone_from(&values);
        let id = EventId {
            epoch: self.epoch,
            topic: self.topic,
            seqnum: seq,
        };
        Frame::new(
            StreamEvent {
                id,
                ts_ns: ts,
                payload: values,
            },
            head,
            flag != 0,
        )
    }
}
