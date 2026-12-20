//! Fold ordered state first. Call the strategy only at a fresh, current head.

use crate::{EmissionMode, Envelope, EventId, NodeStep, ProdNetNode, StreamHealth, TimestampNs};

pub trait SignalModel<P> {
    type Signal;

    /// Advance path-dependent state. Return whether the current state is usable.
    fn update_state(&mut self, input: &Envelope<P>) -> bool;
    fn evaluate_signal(&mut self, input: &Envelope<P>) -> Self::Signal;
}

#[derive(Debug, PartialEq, Eq)]
pub enum SignalError {
    WrongTopic,
    WrongEpoch,
    MissingUpdate,
}

#[derive(Debug)]
pub struct SignalProcessor<M> {
    model: M,
    cursor: Option<EventId>,
}

impl<M> SignalProcessor<M> {
    pub const fn new(model: M) -> Self {
        Self {
            model,
            cursor: None,
        }
    }

    pub const fn with_cursor(model: M, cursor: EventId) -> Self {
        Self {
            model,
            cursor: Some(cursor),
        }
    }

    pub const fn model(&self) -> &M {
        &self.model
    }

    pub const fn cursor(&self) -> Option<EventId> {
        self.cursor
    }

    fn advance<P>(&mut self, input: &Envelope<P>) -> Result<bool, SignalError>
    where
        M: SignalModel<P>,
    {
        let id = input.event.id;
        if let Some(prev) = self.cursor {
            if id.topic != prev.topic {
                return Err(SignalError::WrongTopic);
            }
            if id.epoch != prev.epoch {
                return Err(SignalError::WrongEpoch);
            }
            if id.seqnum <= prev.seqnum {
                return Ok(false);
            }
            if id.seqnum != prev.seqnum.next() {
                return Err(SignalError::MissingUpdate);
            }
        }
        let ready = self.model.update_state(input);
        self.cursor = Some(id);
        Ok(ready)
    }

    /// Consume every step, including intermediate repair chunks. Freshness is caller-defined.
    pub fn on_step<P>(
        &mut self,
        step: &NodeStep<P>,
        node: &ProdNetNode<P>,
        fresh: bool,
    ) -> Result<Option<M::Signal>, SignalError>
    where
        M: SignalModel<P>,
    {
        self.on_step_if_fresh(step, node, |_| fresh)
    }

    /// Sample the age of a candidate after the final update, immediately before evaluation.
    pub fn on_step_if_fresh<P>(
        &mut self,
        step: &NodeStep<P>,
        node: &ProdNetNode<P>,
        is_fresh: impl FnOnce(&Envelope<P>) -> bool,
    ) -> Result<Option<M::Signal>, SignalError>
    where
        M: SignalModel<P>,
    {
        let mut ready = false;
        for env in &step.emitted {
            if env.event.id.topic != node.topic() {
                return Err(SignalError::WrongTopic);
            }
            ready = self.advance(env)?;
        }
        let Some(tail) = step.emitted.last() else {
            return Ok(None);
        };
        if !ready
            || step.health != StreamHealth::Healthy
            || tail.mode == EmissionMode::ReplayHistorical
            || Some(tail.event.id) != node.current_head()
            || !is_fresh(tail)
        {
            return Ok(None);
        }
        Ok(Some(self.model.evaluate_signal(tail)))
    }
}

/// Check both ends of a clock uncertainty interval, including on a silent feed.
#[derive(Debug, Clone, Copy)]
pub struct AgeBudget {
    pub max_age_ns: u64,
    pub uncertainty_ns: u64,
}

impl AgeBudget {
    pub fn accepts(self, event: TimestampNs, now: TimestampNs) -> bool {
        let age = i128::from(now.0) - i128::from(event.0);
        let uncertainty = i128::from(self.uncertainty_ns);
        age >= uncertainty && age + uncertainty <= i128::from(self.max_age_ns)
    }

    pub fn current(
        self,
        identity: EventId,
        head: Option<EventId>,
        event: TimestampNs,
        now: TimestampNs,
    ) -> bool {
        Some(identity) == head && self.accepts(event, now)
    }
}
