//! A flight: one group object and its members, through the group's phases.
//!
//! The states of a flight are types. Only a group that prepared makes a
//! [`Prepared`] flight, and only its vote makes a [`Committed`] flight. So
//! the group of a prepared flight flushes only after every member reported
//! `ready`.

use super::{Answer, Back, Lane, Report, Seating};
use crate::batch::error::Method;
use crate::batch::step::{Scope, release, run};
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

/// The member count of each flight.
static KEYS: LazyLock<Histogram<u64>> = LazyLock::new(|| {
    meter("prosody")
        .u64_histogram("prosody.batch.group.keys")
        .with_description("Members of each shared flush")
        .build()
});

/// The lane's answer in one seat. Only a flight moves an answer forward.
/// Other writers can only give the object back, through [`Self::returned`]
/// or [`Self::stop`], or reset the answer of a new seat with
/// [`Self::WAITING`]. So no other writer can tell a member that its group
/// prepared, commits, or flushed. A stop gives a committed object back as
/// `Unlanded`, never as `Failed`.
pub(super) struct Reply(Answer);

/// A flight whose group ran no step.
struct Flight<'a, B> {
    lane: &'a Lane<B>,
    signal: Signal<'a>,
    group: B,
}

/// A flight whose group prepared. Its members vote.
struct Prepared<'a, B>(Flight<'a, B>);

/// A flight whose members all reported `ready`. Its group flushes.
struct Committed<'a, B>(Flight<'a, B>);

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
            self.0 = Answer::Back(Back::Returned);
        }
        waiting
    }

    /// Stops the answer of a member whose group did not flush. Before the
    /// commit, the member runs its object alone. After the commit, it
    /// prepares and flushes alone in its phase 2. A final answer stays.
    /// Returns whether the answer changed.
    pub(super) fn stop(&mut self) -> bool {
        let back = match self.0 {
            Answer::Waiting | Answer::Prepared => Back::Failed,
            Answer::Commit => Back::Unlanded,
            Answer::Flushed | Answer::Back(_) => return false,
        };
        self.0 = Answer::Back(back);
        true
    }
}

impl<'a, B: Merge> Flight<'a, B> {
    /// Runs the group's first step. A group without a prepare flushes, and
    /// each member gets `Flushed` when the flush returns `Ok`. A group that
    /// prepared goes to the vote.
    async fn start(mut self) -> Option<Prepared<'a, B>> {
        let Self { lane, signal, .. } = self;
        if lane.mock {
            self.end().await;
            return None;
        }

        let prepared = match self.group.pre_flush(signal) {
            Some(prepare) => Some(step(Method::PreFlush, lane, signal, prepare).await),
            None => None,
        };
        match prepared {
            None if step(Method::Flush, lane, signal, self.group.flush(signal)).await => {
                lane.give(Answer::Flushed);
            }
            None => self.fail("flush").await,
            Some(false) => self.fail("pre_flush").await,
            Some(true) => {
                lane.give(Answer::Prepared);
                return Some(Prepared(self));
            }
        }
        None
    }

    /// Logs the failed `step` of the group, and ends the flight.
    async fn fail(self, step: &'static str) {
        let keys = self.lane.seats.lock().flight.len();
        self.lane.failed(step, keys, None);
        self.end().await;
    }

    /// Aborts the group, which did not flush, on a detached task, and waits
    /// for the abort until the clock fires. The manifest of the flight then
    /// stops each answer.
    async fn end(self) {
        let Self { signal, group, .. } = self;
        let abort = tokio::spawn(release::<B, _>("abort", Scope::Group, group.abort()));
        select! {
            _ = abort => {}
            () = signal.on_cancel() => {}
        }
    }
}

impl<'a, B: Merge> Prepared<'a, B> {
    /// Commits the flight when every member reported `ready`. A member that
    /// left before it reported `ready`, or the clock, fails the flight, and
    /// each member prepares alone.
    async fn vote(self) -> Option<Committed<'a, B>> {
        let Flight { lane, signal, .. } = self.0;
        if lane.votes(signal).await {
            lane.give(Answer::Commit);
            return Some(Committed(self.0));
        }
        self.0.fail("vote").await;
        None
    }
}

impl<B: Merge> Committed<'_, B> {
    /// Flushes the group, and gives each member `Flushed` when the flush
    /// returns `Ok`.
    async fn land(mut self) {
        let Flight { lane, signal, .. } = self.0;
        let flush = self.0.group.flush(signal);
        if step(Method::Flush, lane, signal, flush).await {
            lane.give(Answer::Flushed);
        } else {
            self.0.fail("flush").await;
        }
    }
}

impl<B> Lane<B> {
    /// Gives `answer` to each member of the flight. A flight gives only
    /// `Prepared`, `Commit`, and `Flushed`, and the manifest of the flight
    /// gives the object back. An enum of these three answers adds no
    /// guarantee, because this module owns the [`Reply`] constructor.
    fn give(&self, answer: Answer) {
        let mut guard = self.seats.lock();
        let Seating { seats, flight, .. } = &mut *guard;
        for &index in &*flight {
            seats[index].answer = Reply(answer);
            self.wakes[index].notify_one();
        }
    }

    /// Waits until each member of the flight reported `ready`, or one left
    /// before it did. Returns `true` when every member reported `ready`. The
    /// clock ends the wait with `false`.
    async fn votes(&self, signal: Signal<'_>) -> bool {
        loop {
            let mut woken = pin!(self.task.notified());
            woken.as_mut().enable();
            {
                let seating = self.seats.lock();
                let mut reports =
                    (seating.flight.iter()).map(|&index| &seating.seats[index].report);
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

/// Runs the phases of `group` for the members of the flight. The flight
/// gives each answer that moves forward, and the manifest of the flight stops
/// each other answer.
pub(super) async fn fly<B: Merge>(lane: &Lane<B>, signal: Signal<'_>, group: B) {
    let keys = lane.seats.lock().flight.len();
    KEYS.record(u64::try_from(keys).unwrap_or(u64::MAX), &[]);
    let flight = Flight {
        lane,
        signal,
        group,
    };
    if let Some(prepared) = flight.start().await
        && let Some(committed) = prepared.vote().await
    {
        committed.land().await;
    }
}

/// Runs one step of the group in a root span, with a link to the span of
/// each member's attempt. Returns `true` when the step returned `Ok`.
fn step<B: Batch, S>(
    method: Method,
    lane: &Lane<B>,
    signal: Signal<'_>,
    step: S,
) -> impl Future<Output = bool>
where
    S: Future<Output = Result<(), B::Error>>,
{
    let batch = type_name::<B>();
    let seating = lane.seats.lock();
    let keys = i64::try_from(seating.flight.len()).unwrap_or(i64::MAX);
    let span = match method {
        Method::PreFlush => info_span!(parent: None, "batch.pre_flush", batch, batch.keys = keys),
        Method::Flush => info_span!(parent: None, "batch.flush", batch, batch.keys = keys),
    };
    let links = (seating.flight.iter()).map(|&index| &seating.seats[index].link);
    for link in links.filter(|link| link.is_valid()) {
        span.add_link(link.clone());
    }
    drop(seating);

    run(span, batch, method, Scope::Group, signal, step).map(|result| result.is_ok())
}
