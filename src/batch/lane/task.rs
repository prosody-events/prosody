//! The lane task: it gathers members, builds the group object at each join,
//! and runs one flight at a time.
//!
//! The task merges the members that join behind a flight when the flight
//! ends, in join order. So each gathering has the same members as with a
//! merge at each join.

use super::{Answer, Lane};
use crate::batch::error::Method;
use crate::batch::set::sealed::Kind;
use crate::batch::signal::Clock;
use crate::batch::step::{Scope, release, run};
use crate::batch::table::Table;
use crate::batch::{Batch, Merge, Signal};
use opentelemetry::global::meter;
use opentelemetry::metrics::Histogram;
use opentelemetry::trace::SpanContext;
use std::any::type_name;
use std::mem::take;
use std::pin::pin;
use std::sync::{Arc, LazyLock};
use tokio::select;
use tokio::sync::Notify;
use tokio::time::{Instant, sleep_until};
use tracing::{Span, error, info_span};
use tracing_opentelemetry::OpenTelemetrySpanExt;

/// The member count of each flight.
static KEYS: LazyLock<Histogram<u64>> = LazyLock::new(|| {
    meter("prosody")
        .u64_histogram("prosody.batch.group.keys")
        .with_description("Members of each shared flush")
        .build()
});

/// What the lane task does next.
enum Next {
    /// Waits for a join, a leave, or the deadline.
    Wait(Option<Instant>),
    /// Makes the group object. The clock fires at the deadline.
    Make(Instant),
    /// Flies the group. The clock fires at the deadline.
    Fly(Instant),
    /// The lane closed.
    Exit,
}

/// Marks its lane closed on every exit of the lane task, and wakes each
/// member.
struct Closing<'a, B>(&'a Lane<B>);

/// Serves `lane` until its subscription closes it. The factory of `table`
/// makes the group objects.
///
/// One clock covers each flight: the factory, the merges, every group phase,
/// and `group.abort()`. It fires at the flight's first join plus the linger
/// plus the lane limit, or when the lane closes. A member waits on the lane
/// at most that long. With the handler timeout and the phase floor, which is
/// one lane limit, no attempt passes the timeout plus three lane limits,
/// beside the time that a flight takes to obey its clock.
pub(crate) async fn serve<K>(lane: Arc<Lane<K::Batch>>, table: Arc<Table<K, K::Batch>>)
where
    K: Kind<Batch: Merge>,
{
    let lane = &*lane;
    let _closing = Closing(lane);
    let places = lane.wakes.len();
    let mut flight = Vec::with_capacity(places);
    let mut links = Vec::with_capacity(places);
    let mut ended = Vec::with_capacity(places);
    while let Some((group, deadline)) =
        gather(lane, table.kind(), &mut flight, &mut links, &mut ended).await
    {
        let clock = Clock::default();
        let fire = async {
            select! {
                () = sleep_until(deadline) => {}
                () = lane.close.cancelled() => {}
            }
        };
        clock
            .race(
                fire,
                pin!(fly(lane, group, &flight, &links, clock.signal())),
            )
            .await;
        land(lane, &mut flight, &mut ended);
        links.clear();
        end(&mut ended);
    }
}

/// Gathers the next flight into `flight` and builds its group object.
/// Returns the group and the deadline of the flight's clock, or `None` when
/// the lane closes.
async fn gather<K>(
    lane: &Lane<K::Batch>,
    kind: &K,
    flight: &mut Vec<usize>,
    links: &mut Vec<SpanContext>,
    ended: &mut Vec<K::Batch>,
) -> Option<(K::Batch, Instant)>
where
    K: Kind<Batch: Merge>,
{
    let mut group = None;
    loop {
        let mut woken = pin!(lane.task.notified());
        woken.as_mut().enable();
        let (next, stale) = lane.next(&mut group, flight, links, ended);
        end(ended);
        if let Some(stale) = stale {
            tokio::spawn(abort(stale, Scope::Group));
        }
        match next {
            Next::Exit => return None,
            Next::Fly(deadline) => return group.map(|group| (group, deadline)),
            Next::Wait(until) => select! {
                () = woken => {}
                () = sleep_until(until.unwrap_or_else(Instant::now)), if until.is_some() => {}
                () = lane.close.cancelled() => {}
            },
            Next::Make(deadline) => {
                let made = select! {
                    made = kind.make() => made.map_err(Some),
                    () = sleep_until(deadline) => Err(None),
                    () = lane.close.cancelled() => Err(None),
                };
                group = match made {
                    Ok(made) => Some(made),
                    Err(error) => {
                        lane.alone(error.as_ref());
                        None
                    }
                };
            }
        }
    }
}

/// Runs the group's phases, and answers each member.
async fn fly<B: Merge>(
    lane: &Lane<B>,
    mut group: B,
    flight: &[usize],
    links: &[SpanContext],
    signal: Signal<'_>,
) {
    let keys = flight.len();
    KEYS.record(u64::try_from(keys).unwrap_or(u64::MAX), &[]);
    if lane.mock {
        discard(group, signal).await;
        lane.give(flight, Answer::Alone);
        return;
    }

    let prepared = match group.pre_flush(signal) {
        Some(prepare) => {
            let span = span::<B>(Method::PreFlush, keys, links);
            let name = type_name::<B>();
            let result = run(span, name, Method::PreFlush, Scope::Group, signal, prepare);
            Some(result.await.is_ok())
        }
        None => None,
    };
    let result = match prepared {
        None if flush(&mut group, links, signal).await => Ok(Answer::Flushed),
        None => Err(("flush", Answer::Alone)),
        Some(false) => Err(("pre_flush", Answer::Alone)),
        Some(true) => {
            lane.give(flight, Answer::Prepared);
            if lane.votes(flight, signal).await {
                lane.give(flight, Answer::Commit);
                if flush(&mut group, links, signal).await {
                    Ok(Answer::Landed(true))
                } else {
                    Err(("flush", Answer::Landed(false)))
                }
            } else {
                Err(("vote", Answer::Abort))
            }
        }
    };

    match result {
        Ok(answer) => lane.give(flight, answer),
        Err((method, answer)) => {
            lane.failed(method, keys, None);
            discard(group, signal).await;
            lane.give(flight, answer);
        }
    }
}

/// Flushes the group. Returns `true` when the flush returned `Ok`.
async fn flush<B: Batch>(group: &mut B, links: &[SpanContext], signal: Signal<'_>) -> bool {
    let span = span::<B>(Method::Flush, links.len(), links);
    let flush = group.flush(signal);
    run(
        span,
        type_name::<B>(),
        Method::Flush,
        Scope::Group,
        signal,
        flush,
    )
    .await
    .is_ok()
}

/// Aborts a group that did not flush on a detached task, and waits for the
/// abort until the clock fires.
async fn discard<B: Batch>(group: B, signal: Signal<'_>) {
    let abort = tokio::spawn(abort(group, Scope::Group));
    select! {
        _ = abort => {}
        () = signal.on_cancel() => {}
    }
}

/// Aborts one object that no flush finished.
fn abort<B: Batch>(object: B, scope: Scope) -> impl Future<Output = ()> + Send + 'static {
    release::<B, _>("abort", scope, object.abort())
}

/// Ends the objects of members that left: each gets `abort` on a detached
/// task.
fn end<B: Batch>(ended: &mut Vec<B>) {
    for object in ended.drain(..) {
        tokio::spawn(abort(object, Scope::Attempt));
    }
}

/// Ends a flight: frees the seats of members that left, and takes the
/// objects that no group flush covered into `ended`.
fn land<B>(lane: &Lane<B>, flight: &mut Vec<usize>, ended: &mut Vec<B>) {
    let mut seats = lane.seats.lock();
    seats.flying = false;
    for index in flight.drain(..) {
        seats.seats[index].named = false;
        let covered = matches!(
            seats.seats[index].answer,
            Answer::Flushed | Answer::Landed(true)
        );
        if let Some(object) = seats.release(index, &lane.subscription)
            && !covered
        {
            ended.push(object);
        }
    }
}

/// A root span of one group step, with a link to each member's span.
fn span<B>(method: Method, keys: usize, links: &[SpanContext]) -> Span {
    let batch = type_name::<B>();
    let keys = i64::try_from(keys).unwrap_or(i64::MAX);
    let span = match method {
        Method::PreFlush => info_span!(parent: None, "batch.pre_flush", batch, batch.keys = keys),
        Method::Flush => info_span!(parent: None, "batch.flush", batch, batch.keys = keys),
    };
    for link in links.iter().filter(|link| link.is_valid()) {
        span.add_link(link.clone());
    }
    span
}

impl<B: Merge> Lane<B> {
    /// Decides the next step of the gathering, under the seat mutex. Takes
    /// out the members that left, merges the members that joined, and moves
    /// a due gathering into `flight`. Also returns a group object that a
    /// leave made stale, for a detached abort.
    fn next(
        &self,
        group: &mut Option<B>,
        flight: &mut Vec<usize>,
        links: &mut Vec<SpanContext>,
        ended: &mut Vec<B>,
    ) -> (Next, Option<B>) {
        let closing = self.close.is_cancelled();
        let mut guard = self.seats.lock();
        let seats = &mut *guard;

        let mut position = 0;
        while let Some(&index) = seats.gathering.get(position) {
            if seats.seats[index].held {
                position += 1;
                continue;
            }
            seats.gathering.remove(position);
            seats.stale |= position < seats.merged;
            seats.seats[index].named = false;
            ended.extend(seats.release(index, &self.subscription));
        }
        let mut stale = None;
        if seats.stale {
            seats.stale = false;
            seats.merged = 0;
            stale = group.take();
        }

        if closing {
            seats.closed = true;
            seats.answer(&self.wakes, Answer::Alone);
            return (Next::Exit, stale.or_else(|| group.take()));
        }
        let Some(earliest) = seats.earliest() else {
            return (Next::Wait(None), stale);
        };
        let mut full = false;
        if let Some(group) = group.as_mut() {
            while let Some(&index) = seats.gathering.get(seats.merged)
                && !full
            {
                if let Some(other) = &seats.seats[index].object {
                    group.merge(other);
                }
                seats.merged += 1;
                full = group.should_flush();
            }
        }

        let lingered = earliest + self.linger;
        let deadline = lingered + self.limit;
        let due = full || self.subscription.free() == 0 || Instant::now() >= lingered;
        let next = match (group.is_some(), seats.gathering.len()) {
            (true, _) if due => {
                flight.extend(seats.gathering.drain(..take(&mut seats.merged)));
                links.extend(flight.iter().map(|&index| seats.seats[index].link.clone()));
                seats.flying = true;
                for &index in &seats.gathering {
                    self.wakes[index].notify_one();
                }
                Next::Fly(deadline)
            }
            (false, 1) if due => {
                seats.answer(&self.wakes, Answer::Alone);
                Next::Wait(None)
            }
            (false, 2..) => Next::Make(deadline),
            _ => Next::Wait(Some(lingered)),
        };
        (next, stale)
    }

    /// Returns the object of each member of the gathering, which then runs
    /// alone. A factory that failed with `error` or met the clock ends the
    /// gathering so.
    fn alone(&self, error: Option<&B::Error>) {
        let mut seats = self.seats.lock();
        let keys = seats.gathering.len();
        seats.answer(&self.wakes, Answer::Alone);
        drop(seats);
        self.failed("open", keys, error);
    }

    /// Gives `answer` to each member of `flight`.
    fn give(&self, flight: &[usize], answer: Answer) {
        let mut seats = self.seats.lock();
        for &index in flight {
            seats.seats[index].answer = answer;
            self.wakes[index].notify_one();
        }
    }

    /// Waits until each member of `flight` reported `ready`, or one left
    /// before it did. Returns `true` when every member reported `ready`. The
    /// clock ends the wait with `false`.
    async fn votes(&self, flight: &[usize], signal: Signal<'_>) -> bool {
        loop {
            let mut woken = pin!(self.task.notified());
            woken.as_mut().enable();
            {
                let seats = self.seats.lock();
                let mut ready = true;
                for &index in flight {
                    let seat = &seats.seats[index];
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

impl<B> Drop for Closing<'_, B> {
    fn drop(&mut self) {
        let lane = self.0;
        {
            let mut guard = lane.seats.lock();
            let seats = &mut *guard;
            seats.closed = true;
            seats.flying = false;
            seats.merged = 0;
            seats.gathering.clear();
            for index in 0..seats.seats.len() {
                if take(&mut seats.seats[index].named) {
                    drop(seats.release(index, &lane.subscription));
                }
            }
        }
        lane.wakes.iter().for_each(Notify::notify_one);
        if !lane.close.is_cancelled() {
            error!(
                batch = type_name::<B>(),
                "The lane of a shared batch stopped before its subscription closed it, so each \
                 member flushes alone from now on. Find the batch method that panicked."
            );
        }
    }
}
