//! A group: one group object and its members, through the group's phases.
//!
//! The states of a group are types. Only a [`Group`] that prepared makes a
//! [`PreparedGroup`]. Only the `ready` report of every member makes an
//! [`ApprovedGroup`]. A group therefore flushes only after every member
//! reported `ready`.

use super::{Answer, Members, Merger, Report, ReturnReason};
use crate::batch::error::Method;
use crate::batch::method::{Scope, end_object, timed};
use crate::batch::{Batch, Merge, Signal};
use futures::FutureExt;
use opentelemetry::global::meter;
use opentelemetry::metrics::Histogram;
use std::any::type_name;
use std::pin::pin;
use std::sync::LazyLock;
use tokio::select;
use tracing::info_span;
use tracing_opentelemetry::OpenTelemetrySpanExt;

/// The member count of each group.
static KEYS: LazyLock<Histogram<u64>> = LazyLock::new(|| {
    meter("prosody")
        .u64_histogram("prosody.batch.group.keys")
        .with_description("Members of each shared flush")
        .build()
});

/// The merger's answer in one member. Only a group moves an answer forward.
/// Other writers can only give the object back, through [`Self::returned`]
/// or [`Self::stop`], or reset the answer of a new member with
/// [`Self::WAITING`]. No other writer can tell a member that its group
/// prepared, was approved, or flushed.
pub(super) struct Reply(Answer);

/// A group that ran no step.
struct Group<'a, B> {
    merger: &'a Merger<B>,
    signal: Signal<'a>,
    object: B,
}

/// A group that prepared. Each member now reports `ready` or leaves.
struct PreparedGroup<'a, B>(Group<'a, B>);

/// A group whose members all reported `ready`. The merger now flushes it.
struct ApprovedGroup<'a, B>(Group<'a, B>);

impl Reply {
    pub(super) const WAITING: Self = Self(Answer::Waiting);

    pub(super) fn get(&self) -> Answer {
        self.0
    }

    /// Gives back the object of a member that no group holds. Returns
    /// whether the answer changed.
    pub(super) fn returned(&mut self) -> bool {
        let waiting = self.0 == Answer::Waiting;
        if waiting {
            self.0 = Answer::Returned(ReturnReason::NoGroup);
        }
        waiting
    }

    /// Ends the answer of a member whose group did not flush. Before the
    /// approval, the member runs its object alone. After the approval, it
    /// prepares and flushes alone in phase 2. A final answer does not change.
    /// Returns whether the answer changed.
    pub(super) fn stop(&mut self) -> bool {
        let back = match self.0 {
            Answer::Waiting | Answer::Prepared => ReturnReason::NotApproved,
            Answer::Approved => ReturnReason::NotFlushed,
            Answer::Covered | Answer::Returned(_) => return false,
        };
        self.0 = Answer::Returned(back);
        true
    }
}

impl<'a, B: Merge> Group<'a, B> {
    /// Runs the first step of the group. A group without a prepare flushes,
    /// and each member gets `Covered` when the flush returns `Ok`. A group
    /// that prepared waits for each member to report `ready`.
    async fn start(mut self) -> Option<PreparedGroup<'a, B>> {
        let Self { merger, signal, .. } = self;
        if merger.mock {
            self.end().await;
            return None;
        }

        let prepared = match self.object.pre_flush(signal) {
            Some(prepare) => Some(step(Method::PreFlush, merger, signal, prepare).await),
            None => None,
        };
        match prepared {
            None if step(Method::Flush, merger, signal, self.object.flush(signal)).await => {
                merger.give(Answer::Covered);
            }
            None => self.fail("flush").await,
            Some(false) => self.fail("pre_flush").await,
            Some(true) => {
                merger.give(Answer::Prepared);
                return Some(PreparedGroup(self));
            }
        }
        None
    }

    /// Logs the failed `step` of the group, and ends the group.
    async fn fail(self, step: &'static str) {
        let keys = self.merger.members.lock().flushing.len();
        self.merger.log_failure(step, keys, None);
        self.end().await;
    }

    /// Aborts the group, which did not flush, on a detached task. Waits for
    /// the abort until the signal cancels. The `ActiveGroup` guard of the
    /// merge task then ends each answer that is not final.
    async fn end(self) {
        let Self {
            signal,
            object: group,
            ..
        } = self;
        let abort = tokio::spawn(end_object::<B, _>("abort", Scope::Group, group.abort()));
        select! {
            _ = abort => {}
            () = signal.on_cancel() => {}
        }
    }
}

impl<'a, B: Merge> PreparedGroup<'a, B> {
    /// Approves the group when every member reported `ready`. Fails the group
    /// when a member leaves before it reports `ready`, or when the signal
    /// cancels. Each member then prepares alone.
    async fn approve(self) -> Option<ApprovedGroup<'a, B>> {
        let Group { merger, signal, .. } = self.0;
        if merger.all_ready(signal).await {
            merger.give(Answer::Approved);
            return Some(ApprovedGroup(self.0));
        }
        self.0.fail("ready").await;
        None
    }
}

impl<B: Merge> ApprovedGroup<'_, B> {
    /// Flushes the group, and gives each member `Covered` when the flush
    /// returns `Ok`.
    async fn flush(mut self) {
        let Group { merger, signal, .. } = self.0;
        let flush = self.0.object.flush(signal);
        if step(Method::Flush, merger, signal, flush).await {
            merger.give(Answer::Covered);
        } else {
            self.0.fail("flush").await;
        }
    }
}

impl<B> Merger<B> {
    /// Gives `answer` to each member of the group. A group gives only
    /// `Prepared`, `Approved`, and `Covered`. Only this module makes a
    /// [`Reply`].
    fn give(&self, answer: Answer) {
        let mut guard = self.members.lock();
        let Members {
            records, flushing, ..
        } = &mut *guard;
        for &index in &*flushing {
            records[index].answer = Reply(answer);
            self.wake_members[index].notify_one();
        }
    }

    /// Waits until each member of the group reports `ready`. Returns `true`
    /// when every member reported `ready`. Returns `false` when a member
    /// leaves first, or when the signal cancels.
    async fn all_ready(&self, signal: Signal<'_>) -> bool {
        loop {
            let mut woken = pin!(self.wake_task.notified());
            woken.as_mut().enable();
            {
                let members = self.members.lock();
                let mut reports =
                    (members.flushing.iter()).map(|&index| &members.records[index].report);
                if reports.clone().all(Report::ready) {
                    return true;
                }
                if reports.any(|report| report.left() && !report.ready()) {
                    return false;
                }
            }
            select! {
                () = woken => {}
                () = signal.on_cancel() => return false,
            }
        }
    }
}

/// Runs the phases of `group` for the members of the group. The group gives
/// each answer that moves forward. The `ActiveGroup` guard of the merge task
/// ends each other answer.
pub(super) async fn flush_group<B: Merge>(merger: &Merger<B>, signal: Signal<'_>, group: B) {
    let keys = merger.members.lock().flushing.len();
    KEYS.record(u64::try_from(keys).unwrap_or(u64::MAX), &[]);
    let formed = Group {
        merger,
        signal,
        object: group,
    };
    if let Some(prepared) = formed.start().await
        && let Some(approved) = prepared.approve().await
    {
        approved.flush().await;
    }
}

/// Runs one step of the group in a root span, with a link to the span of
/// each member's attempt. Returns `true` when the step returned `Ok`.
fn step<B: Batch, S>(
    method: Method,
    merger: &Merger<B>,
    signal: Signal<'_>,
    step: S,
) -> impl Future<Output = bool>
where
    S: Future<Output = Result<(), B::Error>>,
{
    let batch = type_name::<B>();
    let members = merger.members.lock();
    let keys = i64::try_from(members.flushing.len()).unwrap_or(i64::MAX);
    let span = match method {
        Method::PreFlush => info_span!(parent: None, "batch.pre_flush", batch, batch.keys = keys),
        Method::Flush => info_span!(parent: None, "batch.flush", batch, batch.keys = keys),
    };
    let links = (members.flushing.iter()).map(|&index| &members.records[index].link);
    for link in links.filter(|link| link.is_valid()) {
        span.add_link(link.clone());
    }
    drop(members);

    timed(span, batch, method, Scope::Group, signal, step).map(|result| result.is_ok())
}
