//! The phase state of one batch object.

use super::error::{BatchFailure, Method};
use super::gate::Sharing;
use super::merge::{Approved, Exit, Merger, PreparedMember};
use super::method::{Scope, call, end_object};
use super::tables::{AllDecided, PhaseOneOk};
use super::{Batch, Limit, Signal};
use futures::future::Either;
use std::any::type_name;
use std::mem::replace;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::OwnedMutexGuard;

/// The locked slot of one used definition, and the state of its object in
/// the phases of the attempt.
///
/// The slot is empty from the join of a merger until the merger gives the
/// object back. Meanwhile the object waits in its member, and the token of
/// the member owns it.
pub struct Entry<B: Batch> {
    slot: OwnedMutexGuard<Option<B>>,
    step: Progress<B>,
    /// The merger of the definition, if it has one.
    merger: Option<Arc<Merger<B>>>,
    /// The size limit of the definition.
    limit: Limit,
    /// The scope of the object's own steps: `Fallback` once a failed group
    /// returned the object.
    scope: Scope,
}

/// The phase-1 and phase-2 step of one object.
enum Progress<B: Batch> {
    Fresh,
    Prepared,
    Flushed,
    Failed(BatchFailure<B::Error>),
    /// A step failed. The error of the attempt keeps the failure.
    Reported,
    /// The group of the object's merger prepared the object's work. The member
    /// reports `ready` to the merger before phase 2.
    GroupPrepared(PreparedMember<B>),
    /// The merger approved the group. The group flush is the object's phase-2
    /// step.
    Approved(Approved<B>),
}

/// What phase 1 reached over a set of objects: whether any object prepared
/// and whether any object failed.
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

impl<B: Batch> Progress<B> {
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
    /// A locked slot that holds an object of a definition with `merger` and
    /// `limit`.
    pub(crate) fn new(
        slot: OwnedMutexGuard<Option<B>>,
        merger: Option<Arc<Merger<B>>>,
        limit: Limit,
    ) -> Self {
        Self {
            slot,
            step: Progress::Fresh,
            merger,
            limit,
            scope: Scope::Own,
        }
    }

    /// Phase 1. An object of a merger that `share` lets join waits for the
    /// group prepare of its merger. An object at its limit does not join, and
    /// runs its own step. When the merger gives the object back, `exit`
    /// decides its step.
    pub(super) async fn phase_one(&mut self, share: Sharing, signal: Signal<'_>) -> Tally {
        if let Some(messages) = share.messages()
            && let Some(merger) = self.merger.as_ref()
            && let Some(size) =
                (self.slot.as_ref()).and_then(|batch| self.limit.member(batch, messages))
            && let Some(batch) = self.slot.take()
        {
            let turn = match merger.join(batch, size) {
                Ok(queued) => queued.wait_prepared(signal).await,
                Err(batch) => Err((batch, Exit::Returned)),
            };
            return match turn {
                Ok(prepared_member) => {
                    self.step = Progress::GroupPrepared(prepared_member);
                    self.tally()
                }
                Err(left) => self.exit(left, signal).await,
            };
        }
        self.own_step(signal).await
    }

    /// Reports `ready` to the merger of a waiting object, and waits for the
    /// approval. After a failed group, the object prepares alone.
    pub(super) async fn decide(&mut self, joined: &PhaseOneOk, signal: Signal<'_>) -> Tally {
        match replace(&mut self.step, Progress::Fresh) {
            Progress::GroupPrepared(prepared_member) => match prepared_member.ready(joined).await {
                Ok(committer) => self.step = Progress::Approved(committer),
                Err(left) => return self.exit(left, signal).await,
            },
            step => self.step = step,
        }
        self.tally()
    }

    /// Phase 2: flushes a prepared object, or waits for the flush of an
    /// approved group. After a failed group flush, the object prepares and
    /// flushes alone.
    pub(super) async fn phase_two(&mut self, _ready: &AllDecided, signal: Signal<'_>) {
        match replace(&mut self.step, Progress::Fresh) {
            Progress::Approved(committer) => {
                self.exit(committer.wait_for_flush().await, signal).await;
            }
            step => self.step = step,
        }
        if let (Progress::Prepared, Some(batch)) = (&self.step, self.slot.as_mut()) {
            let flush = batch.flush(signal);
            let result = call(type_name::<B>(), Method::Flush, self.scope, signal, flush).await;
            self.step = Progress::after(Method::Flush, result);
        }
    }

    /// Puts an object that left its merger back in the slot. A covered object
    /// counts as flushed. Any other object runs its phase-1 step on its own.
    async fn exit(&mut self, (batch, out): (B, Exit), signal: Signal<'_>) -> Tally {
        *self.slot = Some(batch);
        match out {
            Exit::Covered => {
                self.step = Progress::Flushed;
                self.tally()
            }
            Exit::Returned => self.own_step(signal).await,
            Exit::NotApproved | Exit::NotFlushed => {
                self.scope = Scope::Fallback;
                self.own_step(signal).await
            }
        }
    }

    /// Prepares the object when it has a prepare, and flushes it otherwise.
    async fn own_step(&mut self, signal: Signal<'_>) -> Tally {
        if let Some(batch) = self.slot.as_mut() {
            let (method, step) = if let Some(prepare) = batch.pre_flush(signal) {
                (Method::PreFlush, Either::Left(prepare))
            } else {
                (Method::Flush, Either::Right(batch.flush(signal)))
            };
            let result = call(type_name::<B>(), method, self.scope, signal, step).await;
            self.step = Progress::after(method, result);
        }
        self.tally()
    }

    /// The phase-1 result of this object. A step in a merger counts as
    /// prepared.
    fn tally(&self) -> Tally {
        Tally {
            prepared: matches!(
                self.step,
                Progress::Prepared
                    | Progress::GroupPrepared(_)
                    | Progress::Approved(_)
                    | Progress::Failed(BatchFailure {
                        method: Method::PreFlush,
                        ..
                    })
            ),
            failed: !matches!(
                self.step,
                Progress::Prepared
                    | Progress::Flushed
                    | Progress::GroupPrepared(_)
                    | Progress::Approved(_)
            ),
        }
    }

    pub(super) fn take_failure(&mut self) -> Option<BatchFailure<B::Error>> {
        match replace(&mut self.step, Progress::Reported) {
            Progress::Failed(failure) => Some(failure),
            step => {
                self.step = step;
                None
            }
        }
    }

    /// The longest wait of the object in its merger, or zero without a merger.
    pub(super) fn group_wait(&self) -> Duration {
        self.merger
            .as_deref()
            .map_or(Duration::ZERO, Merger::longest_wait)
    }

    /// Whether the slot's object has reached its limit after `calls` calls of
    /// a run.
    pub(super) fn at_limit(&self, calls: usize) -> bool {
        (self.slot.as_ref()).is_some_and(|batch| self.limit.reached(self.limit.size(batch, calls)))
    }

    pub(super) fn object(mut self) -> Option<B> {
        self.slot.take()
    }

    /// Aborts the object, unless its flush at the end of the attempt returned
    /// `Ok`. A flushed object ends by a drop. An object whose merger approved
    /// the group waits for the group flush first. A group flush that returned
    /// `Ok` flushed the object. A waiting object leaves its merger without a
    /// flush, and the merger aborts the object in its member.
    pub(super) async fn abort(mut self) {
        let flushed = match replace(&mut self.step, Progress::Fresh) {
            Progress::Flushed => true,
            Progress::Approved(committer) => {
                let (batch, out) = committer.wait_for_flush().await;
                *self.slot = Some(batch);
                out == Exit::Covered
            }
            _ => false,
        };
        if let Some(batch) = self.slot.take()
            && !flushed
        {
            end_object::<B, _>("abort", self.scope, batch.abort()).await;
        }
    }
}
