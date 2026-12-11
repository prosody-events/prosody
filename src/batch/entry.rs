//! The phase state of one batch object.

use super::error::{BatchFailure, Method};
use super::gate::JoinFacts;
use super::merge::{Approved, Exit, Merger, PreFlushedMember};
use super::method::{Scope, call, end_object};
use super::table::{Retired, Slot};
use super::tables::{AllDecided, PhaseOneOk};
use super::{Batch, CancelSignal, Limit};
use futures::future::Either;
use std::mem::replace;
use std::sync::Arc;
use std::time::Duration;
use tokio::select;

/// The current object of one used definition, taken out of its slot, and
/// its state in the phases of a commit or of the end of the attempt.
///
/// The object is out of the entry from the join of a group until the merger
/// gives it back. Meanwhile the object waits in its member, and the token of
/// the member owns it.
pub struct Entry<B: Batch> {
    /// The slot that the object came from. A commit retires the object there.
    slot: Arc<Slot<B>>,
    /// The name of the batch in errors, logs, and spans.
    name: Arc<str>,
    object: Option<B>,
    /// The calls of the run that had returned when the factory made the
    /// object.
    made_at: usize,
    step: Progress<B>,
    /// The merger of the definition, if it has one.
    merger: Option<Arc<Merger<B>>>,
    /// The limits of the definition.
    limit: Limit<B>,
    /// The scope of the object's own steps: `Fallback` once a failed group
    /// returned the object.
    scope: Scope,
}

/// The phase-1 and phase-2 step of one object.
enum Progress<B: Batch> {
    Fresh,
    PreFlushed,
    Flushed,
    Failed(BatchFailure<B::Error>),
    /// A step failed. The error of the attempt keeps the failure.
    Reported,
    /// The group of the object's merger ran the pre-flush of the object's work.
    /// The member reports `ready` to the merger before phase 2.
    GroupPreFlushed(PreFlushedMember<B>),
    /// The merger approved the group. The group flush is the object's phase-2
    /// step.
    Approved(Approved<B>),
}

/// What phase 1 reached over a set of objects: whether any object ran a
/// pre-flush and whether any object failed.
#[derive(Clone, Copy, Default)]
pub struct Tally {
    pub(super) pre_flushed: bool,
    pub(super) failed: bool,
}

impl Tally {
    pub(super) fn with(self, other: Self) -> Self {
        Self {
            pre_flushed: self.pre_flushed || other.pre_flushed,
            failed: self.failed || other.failed,
        }
    }
}

impl<B: Batch> Progress<B> {
    /// The step after a call of `method` that returned `result`.
    fn after(method: Method, result: Result<(), BatchFailure<B::Error>>) -> Self {
        match result {
            Ok(()) if method == Method::PreFlush => Self::PreFlushed,
            Ok(()) => Self::Flushed,
            Err(failure) => Self::Failed(failure),
        }
    }
}

impl<B: Batch> Entry<B> {
    /// The entry of `object` from `slot`, made after `made_at` calls of the
    /// run, of the definition `name` with `merger` and `limit`.
    pub(crate) fn new(
        slot: Arc<Slot<B>>,
        name: Arc<str>,
        object: B,
        made_at: usize,
        merger: Option<Arc<Merger<B>>>,
        limit: Limit<B>,
    ) -> Self {
        Self {
            slot,
            name,
            object: Some(object),
            made_at,
            step: Progress::Fresh,
            merger,
            limit,
            scope: Scope::Own,
        }
    }

    /// Phase 1. An object of a merger that `facts` lets join waits for the
    /// group pre-flush. An object at a limit does not join, and runs its own
    /// step. So does an object whose size read the signal cuts. When the
    /// merger gives the object back, `exit` decides its step.
    pub(super) async fn phase_one(&mut self, facts: JoinFacts, cancel: CancelSignal<'_>) -> Tally {
        let member = match (facts.messages(), &self.merger, &self.object) {
            (Some(messages), Some(_), Some(batch)) => {
                let messages = messages.saturating_sub(self.made_at);
                let member = self.limit.member(batch, messages);
                select! {
                    biased;
                    member = member => member,
                    () = cancel.on_cancel() => None,
                }
            }
            _ => None,
        };
        if let Some(size) = member
            && let Some(merger) = self.merger.as_ref()
            && let Some(batch) = self.object.take()
        {
            let turn = match merger.join(batch, size) {
                Ok(queued) => queued.wait_pre_flushed(cancel).await,
                Err(batch) => Err((batch, Exit::Returned)),
            };
            return match turn {
                Ok(pre_flushed) => {
                    self.step = Progress::GroupPreFlushed(pre_flushed);
                    self.tally()
                }
                Err(left) => self.exit(left, cancel).await,
            };
        }
        self.own_step(cancel).await
    }

    /// Reports `ready` to the merger of a waiting object, and waits for the
    /// approval. After a failed group, the object runs its pre-flush alone.
    pub(super) async fn decide(&mut self, joined: &PhaseOneOk, cancel: CancelSignal<'_>) -> Tally {
        match replace(&mut self.step, Progress::Fresh) {
            Progress::GroupPreFlushed(pre_flushed) => match pre_flushed.ready(joined).await {
                Ok(approved) => self.step = Progress::Approved(approved),
                Err(left) => return self.exit(left, cancel).await,
            },
            step => self.step = step,
        }
        self.tally()
    }

    /// Phase 2: flushes a pre-flushed object, or waits for the flush of an
    /// approved group. After a failed group flush, the object runs its
    /// pre-flush and flushes alone.
    pub(super) async fn phase_two(&mut self, _ready: &AllDecided, cancel: CancelSignal<'_>) {
        match replace(&mut self.step, Progress::Fresh) {
            Progress::Approved(approved) => {
                self.exit(approved.wait_for_flush().await, cancel).await;
            }
            step => self.step = step,
        }
        if let (Progress::PreFlushed, Some(batch)) = (&self.step, self.object.as_mut()) {
            let flush = batch.flush(cancel);
            let result = call(&self.name, Method::Flush, self.scope, cancel, flush).await;
            self.step = Progress::after(Method::Flush, result);
        }
    }

    /// Puts an object that left its merger back in the entry. A covered object
    /// counts as flushed. Any other object runs its phase-1 step on its own.
    async fn exit(&mut self, (batch, out): (B, Exit), cancel: CancelSignal<'_>) -> Tally {
        self.object = Some(batch);
        match out {
            Exit::Covered => {
                self.step = Progress::Flushed;
                self.tally()
            }
            Exit::Returned => self.own_step(cancel).await,
            Exit::NotApproved | Exit::NotFlushed => {
                self.scope = Scope::Fallback;
                self.own_step(cancel).await
            }
        }
    }

    /// Runs the pre-flush of an object that has one, and flushes it
    /// otherwise.
    async fn own_step(&mut self, cancel: CancelSignal<'_>) -> Tally {
        if let Some(batch) = self.object.as_mut() {
            let (method, step) = if let Some(pre_flush) = batch.pre_flush(cancel) {
                (Method::PreFlush, Either::Left(pre_flush))
            } else {
                (Method::Flush, Either::Right(batch.flush(cancel)))
            };
            let result = call(&self.name, method, self.scope, cancel, step).await;
            self.step = Progress::after(method, result);
        }
        self.tally()
    }

    /// The phase-1 result of this object. A step in a merger counts as
    /// a pre-flush.
    fn tally(&self) -> Tally {
        Tally {
            pre_flushed: matches!(
                self.step,
                Progress::PreFlushed
                    | Progress::GroupPreFlushed(_)
                    | Progress::Approved(_)
                    | Progress::Failed(BatchFailure {
                        method: Method::PreFlush,
                        ..
                    })
            ),
            failed: !matches!(
                self.step,
                Progress::PreFlushed
                    | Progress::Flushed
                    | Progress::GroupPreFlushed(_)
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

    /// Ends the entry of a commit. A flushed object retires in its slot, where
    /// it waits for `post_flush`. Any other object aborts, because the failed
    /// commit fails the attempt.
    pub(super) async fn retire(mut self) {
        if let Progress::Flushed = self.step
            && let Some(batch) = self.object.take()
        {
            self.slot.objects.lock().retire(batch);
        } else {
            self.abort().await;
        }
    }

    /// Adds the object of an attempt whose phases all succeeded to
    /// `retired`.
    pub(super) fn flushed(self, mut retired: Retired<B>) -> Retired<B> {
        retired.0.extend(self.object);
        retired
    }

    /// Aborts the object, unless its flush at the end of the attempt returned
    /// `Ok`. A flushed object ends by a drop. An object whose merger approved
    /// the group waits for the group flush first. A group flush that returned
    /// `Ok` flushed the object. A waiting object leaves its merger without a
    /// flush, and the merger aborts the object in its member.
    pub(super) async fn abort(mut self) {
        let flushed = match replace(&mut self.step, Progress::Fresh) {
            Progress::Flushed => true,
            Progress::Approved(approved) => {
                let (batch, out) = approved.wait_for_flush().await;
                self.object = Some(batch);
                out == Exit::Covered
            }
            _ => false,
        };
        if let Some(batch) = self.object.take()
            && !flushed
        {
            end_object::<B, _>(&self.name, "abort", self.scope, batch.abort()).await;
        }
    }
}
