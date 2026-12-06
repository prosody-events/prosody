//! A flight: one group object and its members, through the group's phases.
//!
//! The states of a flight are types, and each state gives its members only
//! the answers of that state. Only a group that prepared makes a
//! [`Prepared`] flight, and only its vote makes a [`Committed`] flight. So
//! the group of a prepared flight flushes only after every member reported
//! `ready`.

use super::{Answer, Failure, Lane};
use crate::batch::error::Method;
use crate::batch::step::{Scope, release, run};
use crate::batch::{Batch, Merge, Signal};
use futures::FutureExt;
use opentelemetry::global::meter;
use opentelemetry::metrics::Histogram;
use opentelemetry::trace::SpanContext;
use std::any::type_name;
use std::pin::pin;
use std::sync::LazyLock;
use tokio::select;
use tracing::{Span, info_span};
use tracing_opentelemetry::OpenTelemetrySpanExt;

/// The member count of each flight.
static KEYS: LazyLock<Histogram<u64>> = LazyLock::new(|| {
    meter("prosody")
        .u64_histogram("prosody.batch.group.keys")
        .with_description("Members of each shared flush")
        .build()
});

/// A flight whose group ran no step.
struct Flight<'a, B> {
    lane: &'a Lane<B>,
    /// The seats of the members, in join order.
    seats: &'a [usize],
    /// The spans of the members' attempts.
    links: &'a [SpanContext],
    signal: Signal<'a>,
    group: B,
}

/// A flight whose group prepared. Its members vote.
struct Prepared<'a, B>(Flight<'a, B>);

/// A flight whose members all reported `ready`. Its group flushes.
struct Committed<'a, B>(Flight<'a, B>);

impl<'a, B: Merge> Flight<'a, B> {
    /// Runs the group's first step. A group without a prepare flushes, and
    /// each member gets the result. A group that prepared goes to the vote.
    async fn start(mut self) -> Option<Prepared<'a, B>> {
        let Self { links, signal, .. } = self;
        KEYS.record(u64::try_from(self.seats.len()).unwrap_or(u64::MAX), &[]);
        if self.lane.mock {
            self.end(Failure::Alone).await;
            return None;
        }

        let prepared = match self.group.pre_flush(signal) {
            Some(prepare) => Some(step::<B, _>(Method::PreFlush, links, signal, prepare).await),
            None => None,
        };
        match prepared {
            None if step::<B, _>(Method::Flush, links, signal, self.group.flush(signal)).await => {
                self.lane.give(self.seats, Answer::Flushed);
            }
            None => self.fail("flush", Failure::Alone).await,
            Some(false) => self.fail("pre_flush", Failure::Alone).await,
            Some(true) => {
                self.lane.give(self.seats, Answer::Prepared);
                return Some(Prepared(self));
            }
        }
        None
    }

    /// Logs the failed `step` of the group, and ends the flight with
    /// `failure`.
    async fn fail(self, step: &'static str, failure: Failure) {
        self.lane.failed(step, self.seats.len(), None);
        self.end(failure).await;
    }

    /// Aborts the group, which did not flush, on a detached task, and waits
    /// for the abort until the clock fires. Then gives each member `failure`.
    async fn end(self, failure: Failure) {
        let Self {
            lane,
            seats,
            signal,
            group,
            ..
        } = self;
        let abort = tokio::spawn(release::<B, _>("abort", Scope::Group, group.abort()));
        select! {
            _ = abort => {}
            () = signal.on_cancel() => {}
        }
        lane.give(seats, Answer::Failed(failure));
    }
}

impl<'a, B: Merge> Prepared<'a, B> {
    /// Commits the flight when every member reported `ready`. A member that
    /// left before it reported `ready`, or the clock, fails the flight, and
    /// each member prepares alone.
    async fn vote(self) -> Option<Committed<'a, B>> {
        let Flight {
            lane,
            seats,
            signal,
            ..
        } = self.0;
        if lane.votes(seats, signal).await {
            lane.give(seats, Answer::Commit);
            return Some(Committed(self.0));
        }
        self.0.fail("vote", Failure::Abort).await;
        None
    }
}

impl<B: Merge> Committed<'_, B> {
    /// Flushes the group, and gives each member the result.
    async fn land(mut self) {
        let Flight {
            lane,
            seats,
            links,
            signal,
            ..
        } = self.0;
        if step::<B, _>(Method::Flush, links, signal, self.0.group.flush(signal)).await {
            lane.give(seats, Answer::Landed);
        } else {
            self.0.fail("flush", Failure::Unlanded).await;
        }
    }
}

impl<B> Lane<B> {
    /// Gives `answer` to the member of each seat in `seats`.
    fn give(&self, seats: &[usize], answer: Answer) {
        let mut seating = self.seats.lock();
        for &index in seats {
            seating.seats[index].answer = answer;
            self.wakes[index].notify_one();
        }
    }

    /// Waits until each member of `seats` reported `ready`, or one left
    /// before it did. Returns `true` when every member reported `ready`. The
    /// clock ends the wait with `false`.
    async fn votes(&self, seats: &[usize], signal: Signal<'_>) -> bool {
        loop {
            let mut woken = pin!(self.task.notified());
            woken.as_mut().enable();
            {
                let seating = self.seats.lock();
                let mut ready = true;
                for &index in seats {
                    let seat = &seating.seats[index];
                    if !seat.ready && !seat.held {
                        return false;
                    }
                    ready &= seat.ready;
                }
                if ready {
                    return true;
                }
            }
            select! {
                () = woken => {}
                () = signal.on_cancel() => return false,
            }
        }
    }
}

/// Runs the phases of `group` for the members of `seats`, and answers each
/// member.
pub(super) async fn fly<B: Merge>(
    lane: &Lane<B>,
    seats: &[usize],
    links: &[SpanContext],
    signal: Signal<'_>,
    group: B,
) {
    let flight = Flight {
        lane,
        seats,
        links,
        signal,
        group,
    };
    if let Some(prepared) = flight.start().await
        && let Some(committed) = prepared.vote().await
    {
        committed.land().await;
    }
}

/// Runs one step of the group in a root span. Returns `true` when the step
/// returned `Ok`.
fn step<B: Batch, S>(
    method: Method,
    links: &[SpanContext],
    signal: Signal<'_>,
    step: S,
) -> impl Future<Output = bool>
where
    S: Future<Output = Result<(), B::Error>>,
{
    let span = span::<B>(method, links);
    run(span, type_name::<B>(), method, Scope::Group, signal, step).map(|result| result.is_ok())
}

/// A root span of one group step, with a link to each member's span.
fn span<B>(method: Method, links: &[SpanContext]) -> Span {
    let batch = type_name::<B>();
    let keys = i64::try_from(links.len()).unwrap_or(i64::MAX);
    let span = match method {
        Method::PreFlush => info_span!(parent: None, "batch.pre_flush", batch, batch.keys = keys),
        Method::Flush => info_span!(parent: None, "batch.flush", batch, batch.keys = keys),
    };
    for link in links.iter().filter(|link| link.is_valid()) {
        span.add_link(link.clone());
    }
    span
}
