//! The state of one object in one run of the phases.

use super::error::{BatchFailure, Method};
use super::hold::Share;
use super::lane::{Committer, Lane, Out, Voter};
use super::step::{Scope, call, release};
use super::tables::{Joined, Ready};
use super::{Batch, Limit, Signal};
use futures::future::Either;
use std::any::type_name;
use std::mem::replace;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::OwnedMutexGuard;

/// The locked slot of one used definition, and the state of its object in
/// the current run of the phases.
///
/// The slot is empty from the join of a lane until the lane gives the
/// object back. Meanwhile the object waits in its seat, and the member's lane
/// token owns it.
pub struct Entry<B: Batch> {
    slot: OwnedMutexGuard<Option<B>>,
    step: Step<B>,
    /// The lane of the definition, if it has one.
    lane: Option<Arc<Lane<B>>>,
    /// The size limit of the definition.
    limit: Limit,
    /// The scope of the object's own steps: `Alone` once a failed group
    /// returned the object.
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
    /// The group of the object's lane prepared the object's work. The member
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
}

impl<B: Batch> Entry<B> {
    /// A locked slot that holds an object of a definition with `lane` and
    /// `limit`.
    pub(crate) fn new(
        slot: OwnedMutexGuard<Option<B>>,
        lane: Option<Arc<Lane<B>>>,
        limit: Limit,
    ) -> Self {
        Self {
            slot,
            step: Step::Fresh,
            lane,
            limit,
            scope: Scope::Attempt,
        }
    }

    /// Phase 1. An object of a lane that `share` lets join waits for its
    /// lane's vote. Without its own size, it counts the messages of `share`.
    /// An object at its limit does not join, and runs its own step. When the
    /// lane gives the object back, `exit` decides its step.
    pub(super) async fn phase_one(&mut self, share: Share, signal: Signal<'_>) -> Tally {
        if let Some(messages) = share.messages()
            && let Some(lane) = self.lane.as_ref()
            && let Some(size) =
                (self.slot.as_ref()).and_then(|batch| self.limit.member(batch, messages))
            && let Some(batch) = self.slot.take()
        {
            let turn = match lane.join(batch, size) {
                Ok(seated) => seated.vote(signal).await,
                Err(batch) => Err((batch, Out::Returned)),
            };
            return match turn {
                Ok(voter) => {
                    self.step = Step::Voted(voter);
                    self.tally()
                }
                Err(left) => self.exit(left, signal).await,
            };
        }
        self.step_one(signal).await
    }

    /// Reports `ready` to the lane of a voted object, and waits for the
    /// decision. After an abort, the object prepares alone.
    pub(super) async fn decide(&mut self, joined: &Joined, signal: Signal<'_>) -> Tally {
        match replace(&mut self.step, Step::Fresh) {
            Step::Voted(voter) => match voter.ready(joined).await {
                Ok(committer) => self.step = Step::Committed(committer),
                Err(left) => return self.exit(left, signal).await,
            },
            step => self.step = step,
        }
        self.tally()
    }

    /// Phase 2: flushes a prepared object, or waits for the flush of a
    /// committed group. After a failed group flush, the object prepares and
    /// flushes alone.
    pub(super) async fn phase_two(&mut self, _ready: &Ready, signal: Signal<'_>) {
        match replace(&mut self.step, Step::Fresh) {
            Step::Committed(committer) => {
                self.exit(committer.landed().await, signal).await;
            }
            step => self.step = step,
        }
        if let (Step::Prepared, Some(batch)) = (&self.step, self.slot.as_mut()) {
            let flush = batch.flush(signal);
            let result = call(type_name::<B>(), Method::Flush, self.scope, signal, flush).await;
            self.step = Step::after(Method::Flush, result);
        }
    }

    /// Puts an object that left its lane back in the slot. A covered object
    /// counts as flushed. Any other object runs its phase-1 step on its own.
    async fn exit(&mut self, (batch, out): (B, Out), signal: Signal<'_>) -> Tally {
        *self.slot = Some(batch);
        match out {
            Out::Flushed => {
                self.step = Step::Flushed;
                self.tally()
            }
            Out::Returned => self.step_one(signal).await,
            Out::Alone => {
                self.scope = Scope::Alone;
                self.step_one(signal).await
            }
        }
    }

    /// Prepares the object when it has a prepare, and flushes it otherwise.
    async fn step_one(&mut self, signal: Signal<'_>) -> Tally {
        if let Some(batch) = self.slot.as_mut() {
            let (method, step) = if let Some(prepare) = batch.pre_flush(signal) {
                (Method::PreFlush, Either::Left(prepare))
            } else {
                (Method::Flush, Either::Right(batch.flush(signal)))
            };
            let result = call(type_name::<B>(), method, self.scope, signal, step).await;
            self.step = Step::after(method, result);
        }
        self.tally()
    }

    /// The votes of this object. A lane step counts as prepared.
    fn tally(&self) -> Tally {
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

    pub(super) fn take_failure(&mut self) -> Option<BatchFailure<B::Error>> {
        match replace(&mut self.step, Step::Reported) {
            Step::Failed(failure) => Some(failure),
            step => {
                self.step = step;
                None
            }
        }
    }

    /// The longest wait of the object in its lane, or zero without a lane.
    pub(super) fn lane_wait(&self) -> Duration {
        self.lane
            .as_deref()
            .map_or(Duration::ZERO, Lane::longest_wait)
    }

    /// Whether the slot's object reached its limit after `calls` calls of a
    /// run.
    pub(super) fn at_limit(&self, calls: usize) -> bool {
        (self.slot.as_ref()).is_some_and(|batch| self.limit.reached(self.limit.size(batch, calls)))
    }

    pub(super) fn object(mut self) -> Option<B> {
        self.slot.take()
    }

    /// Aborts the object, unless its flush at the end of the attempt returned
    /// `Ok`. A flushed object ends by a drop. An object whose lane commits
    /// waits for the group flush first: a group flush that returned `Ok`
    /// flushed the object. A voted object leaves its lane, which is a "no",
    /// and the lane ends the object in its seat.
    pub(super) async fn abort(mut self) {
        let flushed = match replace(&mut self.step, Step::Fresh) {
            Step::Flushed => true,
            Step::Committed(committer) => {
                let (batch, out) = committer.landed().await;
                *self.slot = Some(batch);
                out == Out::Flushed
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
