//! The lane task: it gathers members, merges them into a group object, and
//! runs one flight at a time.
//!
//! The task merges the members that join behind a flight when the flight
//! ends, in join order. Each gathering is `Empty`, `One`, or `Many`. Only
//! `Many` holds a group object, and only `Many` flies.

use super::flight::fly;
use super::{Answer, Back, Lane, abort};
use crate::batch::set::Kind;
use crate::batch::signal::Clock;
use crate::batch::step::Scope;
use crate::batch::table::Table;
use crate::batch::{Batch, Limit, MemberSize, Merge};
use crate::error::log_at;
use std::any::type_name;
use std::mem::replace;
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
    /// Merges the object of the next member into the group of a `Many`
    /// gathering.
    Merge(Merging<'a, B>),
    /// Makes the group object for a `One` gathering and the member behind
    /// it. The clock fires at the deadline.
    Make(Instant),
    /// Flies the group. The clock fires at the deadline.
    Fly(B, Instant),
    /// The lane closed.
    Exit,
}

/// The gathering of the next flight, as the lane task sees it. Its members
/// are the first seats of the lane's gathering, in join order, and `sum`
/// adds their sizes from their joins.
///
/// Only a gathering of two or more members flies, and no merge takes a group
/// past the limit. Only `Many` holds a group object, so only `Many` can fly.
/// [`form`] makes `Many` with two members, and each later merge adds one. A
/// member that does not fit the limit closes the gathering, and starts the
/// next one.
enum Gathering<B> {
    Empty,
    /// One member, and no group object.
    One {
        sum: usize,
    },
    /// The group object, which holds the first `2 + more` members.
    Many {
        group: B,
        more: usize,
        sum: usize,
    },
}

/// Marks its lane closed on every exit of the lane task. Answers each seat
/// that the lane holds, and wakes each member.
struct Closing<'a, B: Batch>(&'a Lane<B>);

/// The object of the member at `index`, out of its seat while the lane task
/// merges it outside the seat mutex, and the member's size. The member waits
/// until the object is back. The drop puts the object back, also when the
/// merge panics.
struct Merging<'a, B: Batch> {
    lane: &'a Lane<B>,
    index: usize,
    object: Option<B>,
    size: MemberSize,
}

impl<B: Batch> Gathering<B> {
    /// The number of members.
    fn len(&self) -> usize {
        match self {
            Self::Empty => 0,
            Self::One { .. } => 1,
            Self::Many { more, .. } => 2 + more,
        }
    }

    /// The sum of the members' sizes.
    fn sum(&self) -> usize {
        match self {
            Self::Empty => 0,
            Self::One { sum } | Self::Many { sum, .. } => *sum,
        }
    }

    /// Ends the gathering. Aborts its group object on a detached task.
    fn discard(&mut self) {
        if let Self::Many { group, .. } = replace(self, Self::Empty) {
            abort([group], Scope::Group);
        }
    }
}

impl<B: Merge> Lane<B> {
    /// Decides the next step of `gathering` by the size `limit`, under the
    /// seat mutex. Takes out the members that left or took their object
    /// back, and ends a gathering that held one of them. Admits the next
    /// members by the size rule, and moves a due `Many` into the flight. A
    /// due `One` gets its object back.
    fn next(&self, gathering: &mut Gathering<B>, limit: Limit) -> Next<'_, B> {
        let closing = self.close.is_cancelled();
        let mut guard = self.seats.lock();
        let seats = &mut *guard;

        let mut position = 0;
        while let Some(&index) = seats.gathering.get(position) {
            let seat = &seats.seats[index];
            if seat.object.is_some() && !seat.report.left() {
                position += 1;
                continue;
            }
            seats.gathering.remove(position);
            if position < gathering.len() {
                gathering.discard();
            }
            seats.release(index, &self.subscription);
        }
        if closing {
            gathering.discard();
            return Next::Exit;
        }

        loop {
            // Members join the gathering in time order, so the first one
            // joined earliest.
            let Some(&first) = seats.gathering.first() else {
                return Next::Wait(None);
            };
            let lingered = seats.seats[first].joined + self.linger;
            let deadline = seats.seats[first].joined + self.longest_wait();

            let mut full = limit.reached(gathering.sum());
            while !full && let Some(&index) = seats.gathering.get(gathering.len()) {
                let size = seats.seats[index].size;
                if !limit.takes(gathering.sum(), size) {
                    // The member closes the gathering, and starts the next.
                    full = true;
                    break;
                }
                match gathering {
                    Gathering::Empty => *gathering = Gathering::One { sum: size.get() },
                    Gathering::One { .. } => return Next::Make(deadline),
                    Gathering::Many { .. } => {
                        // The cleanup above left only members with objects.
                        let object = seats.seats[index].object.take();
                        return Next::Merge(Merging {
                            lane: self,
                            index,
                            object,
                            size,
                        });
                    }
                }
            }

            let due = full || self.subscription.unplaced() == 0 || Instant::now() >= lingered;
            match replace(gathering, Gathering::Empty) {
                Gathering::Many { group, more, .. } if due => {
                    seats.flight.extend(seats.gathering.drain(..2 + more));
                    for &index in &seats.gathering {
                        self.wakes[index].notify_one();
                    }
                    return Next::Fly(group, deadline);
                }
                // The member flushes alone, and the next one starts a new
                // gathering.
                Gathering::One { .. } if due => {
                    let index = seats.gathering.remove(0);
                    seats.give_back(index, &self.wakes, Back::Returned, &self.subscription);
                }
                kept => {
                    *gathering = kept;
                    return Next::Wait(Some(lingered));
                }
            }
        }
    }

    /// Returns the object of each member of the gathering, which then runs
    /// alone. A factory that failed with `error` or met the clock ends the
    /// gathering so.
    fn alone(&self, error: Option<&B::Error>) {
        let mut seats = self.seats.lock();
        let keys = seats.gathering.len();
        seats.answer(&self.wakes, Back::Failed, &self.subscription);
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

impl<B: Merge> Merging<'_, B> {
    /// Merges the member's object into `group`, puts it back, and gives the
    /// member's size.
    fn merge_into(self, group: &mut B) -> usize {
        if let Some(object) = &self.object {
            group.merge(object);
        }
        self.size.get()
    }
}

impl<B: Batch> Drop for Merging<'_, B> {
    /// Puts the object back, and wakes the member.
    fn drop(&mut self) {
        let mut seats = self.lane.seats.lock();
        seats.seats[self.index].object = self.object.take();
        drop(seats);
        self.lane.wakes[self.index].notify_one();
    }
}

impl<B: Batch> Drop for Closing<'_, B> {
    fn drop(&mut self) {
        let lane = self.0;
        let mut seats = lane.seats.lock();
        seats.closed = true;
        seats.answer(&lane.wakes, Back::Returned, &lane.subscription);
        // A final answer of the flight stays, so a covered object never
        // aborts.
        while let Some(index) = seats.flight.pop() {
            let answer = &mut seats.seats[index].answer;
            match answer.get() {
                Answer::Waiting | Answer::Prepared => answer.back(Back::Failed),
                Answer::Commit => answer.back(Back::Unlanded),
                Answer::Flushed | Answer::Back(_) => {}
            }
            seats.release(index, &lane.subscription);
        }
        drop(seats);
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
/// and `group.abort()`. It fires at the flight's first join plus
/// [`Lane::longest_wait`], or when the lane closes. A member waits on the
/// lane at most that long, and the phase floor of a member covers this wait. So
/// no attempt passes the timeout plus three lane limits, plus the time that a
/// flight takes to obey its clock.
pub(crate) async fn serve<K>(lane: Arc<Lane<K::Batch>>, table: Arc<Table<K, K::Batch>>)
where
    K: Kind<Batch: Merge>,
{
    let lane = &*lane;
    let _closing = Closing(lane);
    while let Some((group, deadline)) = gather(lane, &table).await {
        let clock = Clock::default();
        let fire = async {
            select! {
                () = sleep_until(deadline) => {}
                () = lane.close.cancelled() => {}
            }
        };
        clock
            .race(fire, pin!(fly(lane, clock.signal(), group)))
            .await;
        land(lane);
    }
}

/// Gathers the next flight and builds its group object with the factory of
/// `table`. Returns the group and the deadline of the flight's clock, or
/// `None` when the lane closes.
async fn gather<K>(lane: &Lane<K::Batch>, table: &Table<K, K::Batch>) -> Option<(K::Batch, Instant)>
where
    K: Kind<Batch: Merge>,
{
    let mut gathering = Gathering::Empty;
    loop {
        let mut woken = pin!(lane.task.notified());
        woken.as_mut().enable();
        match lane.next(&mut gathering, table.limit()) {
            Next::Merge(merging) => {
                if let Gathering::Many { group, more, sum } = &mut gathering {
                    *sum += merging.merge_into(group);
                    *more += 1;
                }
                // The merges of a large gathering yield to other tasks.
                consume_budget().await;
            }
            Next::Exit => return None,
            Next::Fly(group, deadline) => return Some((group, deadline)),
            Next::Wait(until) => select! {
                () = woken => {}
                () = sleep_until(until.unwrap_or_else(Instant::now)), if until.is_some() => {}
                () = lane.close.cancelled() => {}
            },
            Next::Make(deadline) => {
                let made = select! {
                    made = table.kind().make() => made.map_err(Some),
                    () = sleep_until(deadline) => Err(None),
                    () = lane.close.cancelled() => continue,
                };
                gathering = match made {
                    Ok(group) => form(lane, group).await,
                    Err(error) => {
                        lane.alone(error.as_ref());
                        Gathering::Empty
                    }
                };
            }
        }
    }
}

/// Merges the first two members of the gathering into `group`. Gives `Many`,
/// or `Empty` after it aborts the group when either member left or took its
/// object back. The lane task then admits the members again, and makes a
/// new group object for them.
async fn form<B: Merge>(lane: &Lane<B>, mut group: B) -> Gathering<B> {
    let mut sum = 0;
    for position in 0..2 {
        let lent = lane.seats.lock().lend(position);
        let Some((index, object, size)) = lent else {
            abort([group], Scope::Group);
            return Gathering::Empty;
        };
        let object = Some(object);
        sum += Merging {
            lane,
            index,
            object,
            size,
        }
        .merge_into(&mut group);
        consume_budget().await;
    }
    Gathering::Many {
        group,
        more: 0,
        sum,
    }
}

/// Ends a flight: frees the seats of members that left, and aborts the
/// objects that no group flush covered.
fn land<B: Batch>(lane: &Lane<B>) {
    let mut seats = lane.seats.lock();
    while let Some(index) = seats.flight.pop() {
        seats.release(index, &lane.subscription);
    }
}
