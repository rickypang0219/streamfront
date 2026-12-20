use std::collections::VecDeque;

use crate::domain::{Epoch, FetchRange, SeqNum, StreamEvent, SyncAck, TopicKey};

pub trait Sequenced {
    fn seqnum(&self) -> SeqNum;
}

impl<P> Sequenced for StreamEvent<P> {
    fn seqnum(&self) -> SeqNum {
        self.id.seqnum
    }
}

/// Coalesced set of inclusive sequence-number intervals `[start, end]`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct IntervalSet {
    intervals: Vec<(SeqNum, SeqNum)>,
}

impl IntervalSet {
    #[must_use]
    pub const fn new() -> Self {
        Self {
            intervals: Vec::new(),
        }
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.intervals.is_empty()
    }

    #[must_use]
    pub fn intervals(&self) -> &[(SeqNum, SeqNum)] {
        &self.intervals
    }

    pub fn insert(&mut self, start: SeqNum, end: SeqNum) {
        if start.0 > end.0 {
            return;
        }
        let mut new_start = start.0;
        let mut new_end = end.0;
        let mut result = Vec::with_capacity(self.intervals.len() + 1);
        let mut inserted = false;

        for &(s, e) in &self.intervals {
            if e.0.saturating_add(1) < new_start {
                result.push((s, e));
            } else if s.0 > new_end.saturating_add(1) {
                if !inserted {
                    result.push((SeqNum(new_start), SeqNum(new_end)));
                    inserted = true;
                }
                result.push((s, e));
            } else {
                new_start = new_start.min(s.0);
                new_end = new_end.max(e.0);
            }
        }
        if !inserted {
            result.push((SeqNum(new_start), SeqNum(new_end)));
        }
        self.intervals = result;
    }

    pub fn remove(&mut self, start: SeqNum, end: SeqNum) {
        if start.0 > end.0 || self.intervals.is_empty() {
            return;
        }
        let mut result = Vec::with_capacity(self.intervals.len() + 1);
        for &(s, e) in &self.intervals {
            if e.0 < start.0 || s.0 > end.0 {
                result.push((s, e));
            } else {
                if s.0 < start.0 {
                    result.push((s, SeqNum(start.0 - 1)));
                }
                if e.0 > end.0 {
                    result.push((SeqNum(end.0 + 1), e));
                }
            }
        }
        self.intervals = result;
    }

    #[must_use]
    pub fn contains(&self, seq: SeqNum) -> bool {
        self.intervals
            .binary_search_by(|&(s, e)| {
                if seq.0 < s.0 {
                    std::cmp::Ordering::Greater
                } else if seq.0 > e.0 {
                    std::cmp::Ordering::Less
                } else {
                    std::cmp::Ordering::Equal
                }
            })
            .is_ok()
    }

    #[must_use]
    pub fn first(&self) -> Option<SeqNum> {
        self.intervals.first().map(|&(s, _)| s)
    }

    #[must_use]
    pub fn last(&self) -> Option<SeqNum> {
        self.intervals.last().map(|&(_, e)| e)
    }

    #[must_use]
    pub fn first_intersection(&self, start: SeqNum, end: SeqNum) -> Option<(SeqNum, SeqNum)> {
        if start.0 > end.0 {
            return None;
        }
        for &(s, e) in &self.intervals {
            if e.0 < start.0 {
                continue;
            }
            if s.0 > end.0 {
                break;
            }
            return Some((SeqNum(s.0.max(start.0)), SeqNum(e.0.min(end.0))));
        }
        None
    }

    #[must_use]
    pub fn uncovered_within(&self, start: SeqNum, end: SeqNum) -> Vec<(SeqNum, SeqNum)> {
        if start.0 > end.0 {
            return Vec::new();
        }
        let mut gaps = Vec::new();
        let mut cursor = start.0;
        for &(s, e) in &self.intervals {
            if e.0 < cursor {
                continue;
            }
            if s.0 > end.0 {
                break;
            }
            if s.0 > cursor {
                gaps.push((SeqNum(cursor), SeqNum(s.0 - 1)));
            }
            if e.0 >= end.0 {
                return gaps;
            }
            cursor = e.0.saturating_add(1);
        }
        if cursor <= end.0 {
            gaps.push((SeqNum(cursor), end));
        }
        gaps
    }
}

/// Bounded paged log with `O(1)` front-page eviction and `O(1)` indexed lookup.
#[derive(Debug, Clone)]
pub struct BoundedPagedLog<E> {
    pages: VecDeque<Vec<E>>,
    page_size: usize,
    max_pages: usize,
    total_len: usize,
}

impl<E: Sequenced> BoundedPagedLog<E> {
    #[must_use]
    pub fn new(page_size: usize, max_pages: usize) -> Self {
        let page_size = page_size.max(1);
        let max_pages = max_pages.max(1);
        Self {
            pages: VecDeque::with_capacity(max_pages),
            page_size,
            max_pages,
            total_len: 0,
        }
    }

    pub fn push(&mut self, item: E) {
        if let Some(last) = self.last() {
            debug_assert_eq!(
                item.seqnum().0,
                last.seqnum().0 + 1,
                "BoundedPagedLog requires contiguous sequence numbers"
            );
        }
        let need_new_page = match self.pages.back() {
            Some(page) => page.len() >= self.page_size,
            None => true,
        };
        if need_new_page {
            if self.pages.len() >= self.max_pages
                && let Some(evicted) = self.pages.pop_front()
            {
                self.total_len -= evicted.len();
            }
            self.pages.push_back(Vec::with_capacity(self.page_size));
        }
        if let Some(page) = self.pages.back_mut() {
            page.push(item);
            self.total_len += 1;
        }
    }

    pub fn clear(&mut self) {
        self.pages.clear();
        self.total_len = 0;
    }

    #[must_use]
    pub fn len(&self) -> usize {
        self.total_len
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.total_len == 0
    }

    #[must_use]
    pub fn first(&self) -> Option<&E> {
        self.pages.front().and_then(|p| p.first())
    }

    #[must_use]
    pub fn last(&self) -> Option<&E> {
        self.pages.back().and_then(|p| p.last())
    }

    #[must_use]
    pub fn get(&self, seq: SeqNum) -> Option<&E> {
        let first_seq = self.first()?.seqnum();
        let offset = usize::try_from(seq.0.checked_sub(first_seq.0)?).ok()?;
        let page_idx = offset / self.page_size;
        let in_page = offset % self.page_size;
        self.pages.get(page_idx).and_then(|p| p.get(in_page))
    }

    #[must_use]
    pub fn slice_available(&self, start: SeqNum, end: SeqNum) -> Vec<E>
    where
        E: Clone,
    {
        if start.0 > end.0 {
            return Vec::new();
        }
        let Some(first_seq) = self.first().map(Sequenced::seqnum) else {
            return Vec::new();
        };
        let Some(last_seq) = self.last().map(Sequenced::seqnum) else {
            return Vec::new();
        };
        let lo = start.0.max(first_seq.0);
        let hi = end.0.min(last_seq.0);
        if lo > hi {
            return Vec::new();
        }
        let count = usize::try_from(hi - lo + 1).unwrap_or(0);
        let mut out = Vec::with_capacity(count);
        for s in lo..=hi {
            if let Some(item) = self.get(SeqNum(s)) {
                out.push(item.clone());
            }
        }
        out
    }
}

pub trait WarmStore<P> {
    fn read_range(&self, request: FetchRange) -> Vec<StreamEvent<P>>;
    fn coverage(&self, epoch: Epoch, topic: TopicKey) -> IntervalSet;
    fn reclaim_verified(&mut self, ack: SyncAck) -> u64;
}
