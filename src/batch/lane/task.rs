//! The lane task: it gathers members, builds the group object at each join,
//! and runs one flight at a time.
//!
//! The task merges the members that join behind a flight when the flight
//! ends, in join order.

use super::flight::fly;
use super::{Gathered, Lane, abort};
use crate::batch::set::Kind;
use crate::batch::signal::Clock;
use crate::batch::step::Scope;
use crate::batch::table::Table;
use crate::batch::{Batch, Merge};
use crate::error::log_at;
use opentelemetry::trace::SpanContext;
use std::any::type_name;
use std::mem::take;
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use tokio::select;
use tokio::sync::Notify;
use tokio::task::coop::consume_budget;
use tokio::time::{Instant, sleep_until};
use tracing::{Level, error};

/// What the lane task does next.
enum Next<'a, B: Batch> {
    /// Waits for a join, a leave, or the deadline.
    Wait(Option<Instant>),
    /// Merges the object of the next member into the group.
    Merge(Merging<'a, B>),
    /// Makes the group object. The clock fires at the deadline.
    Make(Instant),
    /// Flies the group. The clock fires at the deadline.
    Fly(Instant),
    /// The lane closed.
    Exit,
}

/// Marks its lane closed on every exit of the lane task, and wakes each
/// member.
struct Closing<'a, B: Batch>(&'a Lane<B>);

/// The object of the member at `index`, out of its seat while the lane task
/// merges it outside the seat mutex. The member waits until the object is
/// back. The drop puts the object back, also when the merge panics.
struct Merging<'a, B: Batch> {
    lane: &'a Lane<B>,
    index: usize,
    object: Option<B>,
}

impl<B: Merge> Lane<B> {
    /// Decides the next step of the gathering, under the seat mutex. Takes
    /// out the members that left, gives out the next member that joined for
    /// a merge, and moves a due gathering into `flight`. Also returns a stale
    /// group object, for a detached abort.
    fn next(
        &self,
        group: &mut Option<B>,
        flight: &mut Vec<usize>,
        links: &mut Vec<SpanContext>,
        ended: &mut Vec<B>,
    ) -> (Next<'_, B>, Option<B>) {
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
        if seats.stale || seats.gathering.len() < 2 {
            seats.stale = false;
            seats.merged = 0;
            stale = group.take();
        }

        if closing {
            return (Next::Exit, stale.or_else(|| group.take()));
        }
        let full = seats.merged >= 2 && group.as_ref().is_some_and(B::should_flush);
        if group.is_some()
            && !full
            && let Some(&index) = seats.gathering.get(seats.merged)
        {
            let object = seats.seats[index].object.take();
            let merging = Merging {
                lane: self,
                index,
                object,
            };
            return (Next::Merge(merging), stale);
        }

        // Members join the gathering in time order, so the first one joined
        // earliest.
        let Some(&first) = seats.gathering.first() else {
            return (Next::Wait(None), stale);
        };
        let lingered = seats.seats[first].joined + self.linger;
        let deadline = lingered + self.limit;
        let due = full || self.subscription.unplaced() == 0 || Instant::now() >= lingered;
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
                seats.answer(&self.wakes, Gathered::Returned, &self.subscription, ended);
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
    fn alone(&self, error: Option<&B::Error>, ended: &mut Vec<B>) {
        let mut seats = self.seats.lock();
        let keys = seats.gathering.len();
        seats.answer(&self.wakes, Gathered::Alone, &self.subscription, ended);
        drop(seats);
        self.failed("open", keys, error);
    }

    /// Logs a failed group, with the factory's `error` when the factory
    /// failed. The first failure of the lane logs at warn, and each later one
    /// at debug, because each member flushes alone and decides its own
    /// outcome. A close logs at debug. The span of a failed group step holds
    /// that step's error.
    pub(super) fn failed(&self, step: &'static str, keys: usize, error: Option<&B::Error>) {
        let level = if self.close.is_cancelled() || self.failed.swap(true, Ordering::Relaxed) {
            Level::DEBUG
        } else {
            Level::WARN
        };
        log_at!(
            level,
            batch = type_name::<B>(),
            step,
            keys = i64::try_from(keys).unwrap_or(i64::MAX),
            error = error.map(display),
            "A shared flush of a batch failed, so each member flushes its own object alone. No \
             event fails because of it. If it repeats, find why that step of the group failed."
        );
    }
}

impl<B: Batch> Drop for Merging<'_, B> {
    /// Puts the object back, and counts it as merged. A member that left
    /// the front of the gathering meanwhile made the group stale, so the
    /// count is right whenever the group stays.
    fn drop(&mut self) {
        let mut seats = self.lane.seats.lock();
        seats.seats[self.index].object = self.object.take();
        seats.merged += 1;
        drop(seats);
        self.lane.wakes[self.index].notify_one();
    }
}

impl<B: Batch> Drop for Closing<'_, B> {
    fn drop(&mut self) {
        let lane = self.0;
        let ended: Vec<_> = {
            let mut guard = lane.seats.lock();
            let seats = &mut *guard;
            seats.closed = true;
            seats.gathering.clear();
            (0..seats.seats.len())
                .filter_map(|index| {
                    take(&mut seats.seats[index].named)
                        .then(|| seats.release(index, &lane.subscription))
                        .flatten()
                })
                .collect()
        };
        abort(ended, Scope::Attempt);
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

/// Serves `lane` until its subscription closes it. The factory of `table`
/// makes the group objects.
///
/// One clock covers each flight: the factory, the merges, every group phase,
/// and `group.abort()`. It fires at the flight's first join plus the linger
/// plus the lane limit, or when the lane closes. A member waits on the lane
/// at most that long. The phase floor is one lane limit, and lane time does
/// not count against the handler timeout. So no attempt passes the timeout
/// plus three lane limits, plus the time that a flight takes to obey its
/// clock.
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
                pin!(fly(lane, &flight, &links, clock.signal(), group)),
            )
            .await;
        land(lane, &mut flight, &mut ended);
        links.clear();
        abort(ended.drain(..), Scope::Attempt);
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
    // The group stays a plain `Option`. `serve` is its only user, so a
    // gathering type would add a type and close no reachable state.
    let mut group = None;
    loop {
        let mut woken = pin!(lane.task.notified());
        woken.as_mut().enable();
        let (next, stale) = lane.next(&mut group, flight, links, ended);
        abort(ended.drain(..), Scope::Attempt);
        abort(stale, Scope::Group);
        match next {
            Next::Merge(merging) => {
                if let (Some(group), Some(other)) = (&mut group, &merging.object) {
                    group.merge(other);
                }
                drop(merging);
                // The merges of a large gathering yield to other tasks.
                consume_budget().await;
            }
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
                    () = lane.close.cancelled() => continue,
                };
                group = match made {
                    Ok(made) => Some(made),
                    Err(error) => {
                        lane.alone(error.as_ref(), ended);
                        None
                    }
                };
            }
        }
    }
}

/// Ends a flight: frees the seats of members that left, and takes the
/// objects that no group flush covered into `ended`.
fn land<B>(lane: &Lane<B>, flight: &mut Vec<usize>, ended: &mut Vec<B>) {
    let mut seats = lane.seats.lock();
    seats.flying = false;
    for index in flight.drain(..) {
        seats.seats[index].named = false;
        ended.extend(seats.release(index, &lane.subscription));
    }
}
