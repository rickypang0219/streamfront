use std::collections::BTreeMap;

use super::Frame;
use crate::{AgeBudget, EventId, SeqNum, TimestampNs, TopicKey};

struct Leg<P> {
    cursor: EventId,
    head: SeqNum,
    row: Option<Frame<P>>,
    through: TimestampNs,
    valid: bool,
}
impl<P> Leg<P> {
    const fn new(cursor: EventId) -> Self {
        Self {
            cursor,
            head: cursor.seqnum,
            row: None,
            through: TimestampNs(-1),
            valid: false,
        }
    }
}

/// Bounded latest-vector join. Input time must be explicitly finalized on every leg.
pub struct WatermarkBarrier<P> {
    legs: BTreeMap<TopicKey, Leg<P>>,
    budget: AgeBudget,
    skew_ns: u64,
    last: Vec<EventId>,
}
impl<P: Clone + PartialEq> WatermarkBarrier<P> {
    pub fn new(anchors: &[EventId], budget: AgeBudget, skew_ns: u64) -> Self {
        let legs: BTreeMap<_, _> = anchors.iter().map(|&a| (a.topic, Leg::new(a))).collect();
        assert!(
            !anchors.is_empty() && legs.len() == anchors.len(),
            "unique dependencies required"
        );
        Self {
            legs,
            budget,
            skew_ns,
            last: vec![],
        }
    }
    pub fn reset(&mut self, anchor: EventId) -> bool {
        let Some(leg) = self.legs.get_mut(&anchor.topic) else {
            return false;
        };
        if anchor.epoch <= leg.cursor.epoch {
            return false;
        }
        *leg = Leg::new(anchor);
        true
    }
    pub fn withdraw(&mut self, topic: TopicKey) {
        if let Some(l) = self.legs.get_mut(&topic) {
            l.valid = false;
        }
    }
    pub fn push(&mut self, frame: Frame<P>) -> bool {
        let id = frame.event.id;
        let Some(leg) = self.legs.get_mut(&id.topic) else {
            return false;
        };
        if id.epoch < leg.cursor.epoch {
            return false;
        }
        if id.epoch > leg.cursor.epoch {
            *leg = Leg::new(EventId {
                seqnum: SeqNum(0),
                ..id
            });
            leg.head = frame.head;
            return false;
        }
        leg.head = leg.head.max(frame.head);
        if id.seqnum <= leg.cursor.seqnum {
            if id == leg.cursor
                && leg
                    .row
                    .as_ref()
                    .is_some_and(|f| f.event != frame.event || !frame.valid)
            {
                leg.valid = false;
            }
            return false;
        }
        leg.valid = false;
        if leg.cursor.seqnum.0.checked_add(1) != Some(id.seqnum.0)
            || frame.event.ts_ns <= leg.through
            || leg
                .row
                .as_ref()
                .is_some_and(|f| frame.event.ts_ns < f.event.ts_ns)
        {
            return false;
        }
        leg.cursor = id;
        leg.valid = frame.valid;
        leg.row = Some(frame);
        true
    }
    pub fn mark(&mut self, cursor: EventId, through: TimestampNs) -> bool {
        let Some(leg) = self.legs.get_mut(&cursor.topic) else {
            return false;
        };
        if cursor.epoch < leg.cursor.epoch {
            return false;
        }
        if cursor.epoch > leg.cursor.epoch {
            *leg = Leg::new(EventId {
                seqnum: SeqNum(0),
                ..cursor
            });
            leg.head = cursor.seqnum;
            return false;
        }
        leg.head = leg.head.max(cursor.seqnum);
        if leg.cursor != cursor
            || !leg.valid
            || leg.head != cursor.seqnum
            || through < leg.through
            || leg.row.as_ref().is_none_or(|f| f.event.ts_ns > through)
        {
            return false;
        }
        leg.through = through;
        true
    }
    pub fn take(&mut self, now: TimestampNs) -> Option<Vec<Frame<P>>> {
        let (mut low, mut high, mut joint) = (i64::MAX, i64::MIN, i64::MAX);
        let mut keys = Vec::with_capacity(self.legs.len());
        for leg in self.legs.values() {
            let f = leg.row.as_ref()?;
            if !leg.valid
                || leg.head != leg.cursor.seqnum
                || !self.budget.accepts(f.event.ts_ns, now)
            {
                return None;
            }
            low = low.min(f.event.ts_ns.0);
            high = high.max(f.event.ts_ns.0);
            joint = joint.min(leg.through.0);
            keys.push(leg.cursor);
        }
        let worst = u128::from(high.abs_diff(low)) + 2 * u128::from(self.budget.uncertainty_ns);
        if keys == self.last || joint < high || worst > u128::from(self.skew_ns) {
            return None;
        }
        self.last = keys;
        Some(self.legs.values().filter_map(|l| l.row.clone()).collect())
    }
}
