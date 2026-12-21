use crate::{Epoch, EventId, SeqNum, StreamEvent, TopicKey};
use std::collections::{HashMap, VecDeque};

/// A relay may raise the known frontier or veto this row. Neither can be undone.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Frame<P> {
    pub(super) event: StreamEvent<P>,
    pub(super) head: SeqNum,
    pub(super) valid: bool,
}

impl<P> Frame<P> {
    pub fn new(event: StreamEvent<P>, head: SeqNum, valid: bool) -> Option<Self> {
        (event.id.seqnum.0 > 0
            && event.id.seqnum <= head
            && head.0 < u64::MAX
            && event.ts_ns.0 >= 0)
            .then_some(Self { event, head, valid })
    }
    pub const fn event(&self) -> &StreamEvent<P> {
        &self.event
    }
    pub const fn head(&self) -> SeqNum {
        self.head
    }
    pub const fn valid(&self) -> bool {
        self.valid
    }
    #[must_use]
    pub fn forward(mut self, known: SeqNum, valid: bool) -> Self {
        self.head = self.head.max(known);
        self.valid &= valid;
        self
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Delivery {
    Complete,
    LatestSnapshot,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Control {
    Reset,
    Lagged,
    Withdraw,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Notice {
    pub reason: Control,
    pub head: EventId,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Item<P> {
    Control(Notice),
    Data(Frame<P>),
}

struct Mailbox<P> {
    policy: Delivery,
    capacity: usize,
    rows: VecDeque<Frame<P>>,
    reset: Option<Notice>,
    notice: Option<Notice>,
    latest: SeqNum,
}
impl<P> Mailbox<P> {
    fn control(&mut self, reason: Control, head: EventId) {
        self.rows.clear();
        if reason == Control::Reset {
            self.latest = SeqNum(0);
            self.reset = Some(Notice { reason, head });
            self.notice = None;
            return;
        }
        self.notice = Some(Notice { reason, head });
    }
    fn push(&mut self, frame: Frame<P>) {
        let key = frame.event.id;
        if self.policy == Delivery::LatestSnapshot {
            if key.seqnum < self.latest {
                return;
            }
            if !frame.valid {
                self.latest = key.seqnum;
                self.control(
                    Control::Withdraw,
                    EventId {
                        seqnum: frame.head,
                        ..key
                    },
                );
                return;
            }
            if key.seqnum == self.latest {
                return;
            }
            self.latest = key.seqnum;
            self.rows.clear();
        } else if self.rows.len() >= self.capacity {
            self.control(
                Control::Lagged,
                EventId {
                    seqnum: frame.head,
                    ..key
                },
            );
        }
        self.rows.push_back(frame);
    }
}

/// One compatible WAN interest, one independent bounded mailbox per subscriber.
pub struct Fanout<P> {
    head: EventId,
    snapshots: bool,
    max_clients: usize,
    max_capacity: usize,
    clients: HashMap<u64, Mailbox<P>>,
}

impl<P: Clone> Fanout<P> {
    pub fn new(topic: TopicKey, epoch: Epoch, snapshots: bool) -> Self {
        Self::with_limits(topic, epoch, snapshots, 4096, 4096)
    }
    pub fn with_limits(
        topic: TopicKey,
        epoch: Epoch,
        snapshots: bool,
        max_clients: usize,
        max_capacity: usize,
    ) -> Self {
        assert!(
            max_clients > 0 && max_capacity > 0,
            "fanout limits must be positive"
        );
        Self {
            max_clients,
            max_capacity,
            head: EventId {
                epoch,
                topic,
                seqnum: SeqNum(0),
            },
            snapshots,
            clients: HashMap::new(),
        }
    }
    pub fn wanted(&self) -> bool {
        !self.clients.is_empty()
    }
    pub fn subscribe(
        &mut self,
        client: u64,
        policy: Delivery,
        capacity: usize,
    ) -> Result<(), &'static str> {
        if capacity == 0 {
            return Err("mailbox capacity must be positive");
        }
        if !self.snapshots && policy == Delivery::LatestSnapshot {
            return Err("conflation requires independent snapshots");
        }
        if let Some(b) = self.clients.get(&client) {
            if b.policy != policy || b.capacity != capacity {
                return Err("change subscriptions explicitly");
            }
            return Ok(());
        }
        if self.clients.len() >= self.max_clients || capacity > self.max_capacity {
            return Err("fanout admission limit exceeded");
        }
        self.clients.insert(
            client,
            Mailbox {
                policy,
                capacity,
                rows: VecDeque::new(),
                reset: None,
                notice: None,
                latest: SeqNum(0),
            },
        );
        Ok(())
    }
    pub fn unsubscribe(&mut self, client: u64) -> bool {
        self.clients.remove(&client).is_some() && !self.wanted()
    }
    pub fn reset(&mut self, epoch: Epoch) -> bool {
        if epoch <= self.head.epoch {
            return false;
        }
        self.head.epoch = epoch;
        self.head.seqnum = SeqNum(0);
        self.withdraw(Control::Reset);
        true
    }
    pub fn withdraw(&mut self, reason: Control) {
        for b in self.clients.values_mut() {
            b.control(reason, self.head);
        }
    }
    pub fn publish(&mut self, frame: &Frame<P>) -> bool {
        let key = frame.event.id;
        if key.topic != self.head.topic || key.epoch != self.head.epoch {
            return false;
        }
        self.head.seqnum = self.head.seqnum.max(frame.head);
        for b in self.clients.values_mut() {
            b.push(frame.clone().forward(self.head.seqnum, true));
        }
        true
    }
    pub fn poll(&mut self, client: u64) -> Option<Item<P>> {
        let b = self.clients.get_mut(&client)?;
        b.reset
            .take()
            .or_else(|| b.notice.take())
            .map(Item::Control)
            .or_else(|| {
                b.rows
                    .pop_front()
                    .map(|f| Item::Data(f.forward(self.head.seqnum, true)))
            })
    }
}
