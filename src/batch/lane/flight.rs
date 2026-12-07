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

/// The lane's answer in one seat. Outside a flight, a writer can only reset
/// the answer to `Waiting` or give the object back. So no other writer can
/// tell a member that its group prepared, commits, or flushed its work.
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

    /// Gives the object back with no flush, for `back`.
    pub(super) fn back(&mut self, back: Back) {
        self.0 = Answer::Back(back);
    }
}

impl<'a, B: Merge> Flight<'a, B> {
    /// Runs the group's first step. A group without a prepare flushes, and
    /// each member gets the result. A group that prepared goes to the vote.
    async fn start(mut self) -> Option<Prepared<'a, B>> {
        let Self { lane, signal, .. } = self;
        if lane.mock {
            self.end(Back::Failed).await;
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
            None => self.fail("flush", Back::Failed).await,
            Some(false) => self.fail("pre_flush", Back::Failed).await,
            Some(true) => {
                lane.give(Answer::Prepared);
                return Some(Prepared(self));
            }
        }
        None
    }

    /// Logs the failed `step` of the group, and ends the flight with `back`.
    async fn fail(self, step: &'static str, back: Back) {
        let keys = self.lane.seats.lock().flight.len();
        self.lane.failed(step, keys, None);
        self.end(back).await;
    }

    /// Aborts the group, which did not flush, on a detached task, and waits
    /// for the abort until the clock fires. Then gives each member `back`.
    async fn end(self, back: Back) {
        let Self {
            lane,
            signal,
            group,
            ..
        } = self;
        let abort = tokio::spawn(release::<B, _>("abort", Scope::Group, group.abort()));
        select! {
            _ = abort => {}
            () = signal.on_cancel() => {}
        }
        lane.give(Answer::Back(back));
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
        self.0.fail("vote", Back::Failed).await;
        None
    }
}

impl<B: Merge> Committed<'_, B> {
    /// Flushes the group, and gives each member the result.
    async fn land(mut self) {
        let Flight { lane, signal, .. } = self.0;
        let flush = self.0.group.flush(signal);
        if step(Method::Flush, lane, signal, flush).await {
            lane.give(Answer::Flushed);
        } else {
            self.0.fail("flush", Back::Unlanded).await;
        }
    }
}

impl<B> Lane<B> {
    /// Gives `answer` to each member of the flight.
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
            let (ready, left) = {
                let seating = self.seats.lock();
                let mut reports =
                    (seating.flight.iter()).map(|&index| &seating.seats[index].report);
                let ready = reports.clone().all(Report::ready);
                (
                    ready,
                    reports.any(|report| report.left() && !report.ready()),
                )
            };
            if ready || left {
                return ready;
            }
            select! {
                () = woken => {}
                () = signal.on_cancel() => return false,
            }
        }
    }
}

/// Runs the phases of `group` for the members of the flight, and answers
/// each member.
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
