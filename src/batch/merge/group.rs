//! A group: one group object and its members, through the group's phases.
//!
//! Only this module makes a [`Reply`] that moves an answer forward, and
//! [`steps`] gives the answers in order. A group therefore flushes only after
//! every member reported `ready`.

use super::{Answer, Exit, Members, Merger, Report};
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
            self.0 = Answer::Exit(Exit::Returned);
        }
        waiting
    }

    /// Ends the answer of a member whose group did not flush. Before the
    /// approval, the member runs its object alone. After the approval, it
    /// prepares and flushes alone in phase 2. A final answer does not change.
    /// Returns whether the answer changed.
    pub(super) fn stop(&mut self) -> bool {
        let exit = match self.0 {
            Answer::Waiting | Answer::Prepared => Exit::NotApproved,
            Answer::Approved => Exit::NotFlushed,
            Answer::Exit(_) => return false,
        };
        self.0 = Answer::Exit(exit);
        true
    }
}

impl<B> Merger<B> {
    /// Gives `answer` to each member of the group. A group gives only
    /// `Prepared`, `Approved`, and `Covered`.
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
/// each answer that moves forward. A group that did not flush aborts on a
/// detached task, and waits for the abort until the signal cancels. The
/// `ActiveGroup` guard of the merge task then ends each other answer.
pub(super) async fn flush_group<B: Merge>(merger: &Merger<B>, signal: Signal<'_>, mut group: B) {
    let keys = merger.members.lock().flushing.len();
    KEYS.record(u64::try_from(keys).unwrap_or(u64::MAX), &[]);
    if !merger.mock {
        match steps(merger, signal, &mut group).await {
            Ok(()) => return,
            Err(step) => merger.log_failure(step, keys, None),
        }
    }
    let abort = tokio::spawn(end_object::<B, _>("abort", Scope::Group, group.abort()));
    select! {
        _ = abort => {}
        () = signal.on_cancel() => {}
    }
}

/// Runs the steps of `group`, and gives each member the answer of each step.
/// A group with a prepare flushes only after every member reported `ready`.
/// Returns the name of the step that failed.
async fn steps<B: Merge>(
    merger: &Merger<B>,
    signal: Signal<'_>,
    group: &mut B,
) -> Result<(), &'static str> {
    if let Some(prepare) = group.pre_flush(signal) {
        if !step(Method::PreFlush, merger, signal, prepare).await {
            return Err("pre_flush");
        }
        merger.give(Answer::Prepared);
        if !merger.all_ready(signal).await {
            return Err("ready");
        }
        merger.give(Answer::Approved);
    }
    if !step(Method::Flush, merger, signal, group.flush(signal)).await {
        return Err("flush");
    }
    merger.give(Answer::Exit(Exit::Covered));
    Ok(())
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
