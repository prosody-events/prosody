//! The state of one object in one run of the phases.

use super::error::{BatchFailure, Method};
use super::hold::{HoldGate, Share};
use super::lane::{Committer, Decision, Lane, Vote, Voter};
use super::step::{Scope, release, run, span};
use super::{Batch, Signal};
use crate::error::ErrorCategory;
use std::any::type_name;
use std::mem::replace;
use std::sync::Arc;
use tokio::sync::OwnedMutexGuard;

/// The locked slot of one used definition, and the state of its object in
/// the current run of the phases.
///
/// The slot is empty while the object waits in a lane for its vote. Each
/// answer of the lane gives the object back, so the slot holds the object
/// again before the run goes on.
pub struct Entry<B: Batch> {
    slot: OwnedMutexGuard<Option<B>>,
    step: Step<B>,
    /// The lane of the definition, if it has one.
    lane: Option<Arc<Lane<B>>>,
    /// Whether the object runs its steps alone after its lane returned it.
    scope: Scope,
}

/// The state of one object in one run of the phases.
enum Step<B: Batch> {
    Fresh,
    Prepared,
    Flushed,
    Failed(BatchFailure<B::Error>),
    /// Failed, and its error moved into the attempt's error.
    Reported,
    /// The group of the object's lane prepared the object's work. The object
    /// reports to the lane before its phase 2.
    Voted(Voter<B>),
    /// The lane commits the group. Its flush is the object's phase-2 step.
    Committed(Committer<B>),
}

/// The votes of phase 1 over a set of objects.
#[derive(Clone, Copy, Default)]
pub struct Tally {
    pub(super) prepared: bool,
    pub(super) failed: bool,
}

/// Proof that every phase-1 step of a run returned `Ok`. Only `phases` makes
/// it. An object reports `ready` to its lane only with it.
pub struct Joined(pub(super) ());

/// Proof that every phase-1 step of a run succeeded, and that each lane that
/// prepared the run's work decided. Phase 2 takes it, and only `phases` makes
/// it, from the votes and the decisions of the same run. So a prepared
/// object flushes only after every other step of phase 1 succeeded, and
/// after each prepared lane of the run decided.
pub struct Ready(pub(super) ());

impl Tally {
    pub(super) fn with(self, other: Self) -> Self {
        Self {
            prepared: self.prepared || other.prepared,
            failed: self.failed || other.failed,
        }
    }
}

impl<B: Batch> Step<B> {
    /// The step after a call of `method` that returned `result`.
    fn after(method: Method, result: Result<(), BatchFailure<B::Error>>) -> Self {
        match result {
            Ok(()) if method == Method::PreFlush => Self::Prepared,
            Ok(()) => Self::Flushed,
            Err(failure) => Self::Failed(failure),
        }
    }

    /// The category of a failed step.
    pub(super) fn category(&self) -> Option<ErrorCategory> {
        match self {
            Self::Failed(failure) => Some(failure.category),
            _ => None,
        }
    }
}

impl<B: Batch> Entry<B> {
    /// A locked slot that holds an object of a definition with `lane`.
    pub(crate) fn new(slot: OwnedMutexGuard<Option<B>>, lane: Option<Arc<Lane<B>>>) -> Self {
        Self {
            slot,
            step: Step::Fresh,
            lane,
            scope: Scope::Attempt,
        }
    }

    /// Phase 1. An object of a lane that `share` lets join waits for its
    /// lane's vote, and runs its step alone when the lane returns it.
    pub(super) async fn phase_one(&mut self, share: Share<'_>, signal: Signal<'_>) -> Tally {
        if let Some(lane) = self.lane.as_ref().filter(|_| share.join())
            && let Some(batch) = self.slot.take()
        {
            let vote = match lane.join(batch) {
                Ok(seated) => {
                    let _wait = share.wait();
                    seated.vote(signal).await
                }
                Err(batch) => (batch, Vote::Alone),
            };
            let (batch, vote) = vote;
            *self.slot = Some(batch);
            match vote {
                Vote::Flushed => self.step = Step::Flushed,
                Vote::Prepared(voter) => self.step = Step::Voted(voter),
                Vote::Alone => return self.alone(signal).await,
            }
            return self.tally();
        }
        self.step_one(signal).await
    }

    /// Reports `ready` to the lane of a voted object, and waits for the
    /// decision. After an abort, the object prepares alone.
    pub(super) async fn decide(
        &mut self,
        joined: &Joined,
        share: Share<'_>,
        signal: Signal<'_>,
    ) -> Tally {
        match replace(&mut self.step, Step::Fresh) {
            Step::Voted(voter) => {
                let decision = {
                    let _wait = share.wait();
                    voter.ready(joined).await
                };
                match decision {
                    Decision::Commit(committer) => self.step = Step::Committed(committer),
                    Decision::Abort => return self.alone(signal).await,
                }
            }
            step => self.step = step,
        }
        self.tally()
    }

    /// Phase 2: flushes a prepared object, or waits for the flush of a
    /// committed group. After a failed group flush, the object prepares and
    /// flushes alone.
    pub(super) async fn phase_two(&mut self, share: Share<'_>, signal: Signal<'_>) {
        match replace(&mut self.step, Step::Fresh) {
            Step::Committed(committer) => {
                let landed = {
                    let _wait = share.wait();
                    committer.landed().await
                };
                if landed {
                    self.step = Step::Flushed;
                    return;
                }
                self.alone(signal).await;
            }
            step => self.step = step,
        }
        if let (Step::Prepared, Some(batch)) = (&self.step, self.slot.as_mut()) {
            let name = type_name::<B>();
            let flush = batch.flush(signal);
            let span = span(name, Method::Flush);
            let result = run(span, name, Method::Flush, self.scope, signal, flush).await;
            self.step = Step::after(Method::Flush, result);
        }
    }

    /// The object's phase-1 step alone, after its lane returned it.
    async fn alone(&mut self, signal: Signal<'_>) -> Tally {
        self.scope = Scope::Alone;
        self.step_one(signal).await
    }

    /// Prepares the object when it has a prepare, and flushes it otherwise.
    async fn step_one(&mut self, signal: Signal<'_>) -> Tally {
        if let Some(batch) = self.slot.as_mut() {
            let name = type_name::<B>();
            let (method, result) = if let Some(prepare) = batch.pre_flush(signal) {
                let span = span(name, Method::PreFlush);
                let result = run(span, name, Method::PreFlush, self.scope, signal, prepare).await;
                (Method::PreFlush, result)
            } else {
                let flush = batch.flush(signal);
                let span = span(name, Method::Flush);
                let result = run(span, name, Method::Flush, self.scope, signal, flush).await;
                (Method::Flush, result)
            };
            self.step = Step::after(method, result);
        }
        self.tally()
    }

    /// The votes of this object. A lane step counts as prepared.
    pub(super) fn tally(&self) -> Tally {
        Tally {
            prepared: matches!(
                self.step,
                Step::Prepared
                    | Step::Voted(_)
                    | Step::Committed(_)
                    | Step::Failed(BatchFailure {
                        method: Method::PreFlush,
                        ..
                    })
            ),
            failed: !matches!(
                self.step,
                Step::Prepared | Step::Flushed | Step::Voted(_) | Step::Committed(_)
            ),
        }
    }

    /// The category of a failed step.
    pub(super) fn category(&self) -> Option<ErrorCategory> {
        self.step.category()
    }

    pub(super) fn take_failure(&mut self) -> Option<BatchFailure<B::Error>> {
        match replace(&mut self.step, Step::Reported) {
            Step::Failed(failure) => Some(failure),
            step => {
                self.step = step;
                None
            }
        }
    }

    pub(super) fn object(mut self) -> Option<B> {
        self.slot.take()
    }

    /// Aborts the object, unless its flush at the end of the attempt returned
    /// `Ok`. A flushed object ends by a drop. An object whose lane commits
    /// waits for the group flush first: a group flush that returned `Ok`
    /// flushed the object. A voted object leaves its lane first, which is a
    /// "no".
    pub(super) async fn abort(mut self, gate: &HoldGate) {
        let flushed = match replace(&mut self.step, Step::Fresh) {
            Step::Flushed => true,
            Step::Committed(committer) => {
                let _wait = gate.wait();
                committer.landed().await
            }
            _ => false,
        };
        if let Some(batch) = self.slot.take()
            && !flushed
        {
            release::<B, _>("abort", self.scope, batch.abort()).await;
        }
    }
}
