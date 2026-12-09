//! The lane task: it gathers members, merges them into a group object, and
//! runs one flight at a time.
//!
//! The task merges the members that join behind a flight when the flight
//! ends, in join order.

use super::flight::{Reply, fly};
use super::{Lane, abort};
use crate::batch::set::Kind;
use crate::batch::signal::Clock;
use crate::batch::step::Scope;
use crate::batch::table::Table;
use crate::batch::{Batch, Limit, Merge};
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
    /// Merges the object of the first queued member into the group of a
    /// `Many` gathering. The group stays in the gathering, because a move out
    /// needs an else branch that cannot run, and a borrow of the group in the
    /// variant fails the borrow checker.
    Merge(Merging<'a, B>),
    /// Makes the group object for the first two queued members. The clock
    /// fires at the deadline.
    Make(Instant),
    /// Flies the group. The manifest ends the flight. The clock fires at the
    /// deadline.
    Fly(Manifest<'a, B>, B, Instant),
    /// The lane closed.
    Exit,
}

/// The group object of the next flight, as the lane task sees it. Its
/// members are the boarded seats of the lane.
///
/// Only `Many` holds a group object, so only a gathering of two or more
/// members flies. Only a merge boards a member, so the group holds the work
/// of each boarded member. [`form`] merges the first two, and each later
/// merge boards one. No merge takes a group past the limit: a member that
/// does not fit closes the gathering, and starts the next one. `Option<B>`
/// is shorter, but these names carry that rule.
enum Gathering<B> {
    Empty,
    Many { group: B },
}

/// Marks its lane closed on every exit of the lane task. Gives back the
/// object of each member that waits for a flight, and wakes each member. The
/// manifest of a flight that runs drops first, and ends that flight.
struct Closing<'a, B: Batch>(&'a Lane<B>);

/// The members of the flight that runs. Its drop ends the flight on every
/// exit of the lane task, also a panic or an abort. It stops each answer
/// that is not final, wakes that member, and frees the seats of members that
/// left. Only the step that fills the flight list makes it.
struct Manifest<'a, B: Batch>(&'a Lane<B>);

/// The object of the first queued member, seat `index`, out of its seat
/// while the lane task merges it outside the seat mutex. The member stays
/// in the queue, so the lane holds its seat, and it waits until the object
/// is back. The drop puts the object back, also when the merge panics. Only
/// a merge that finished boards the member.
struct Merging<'a, B: Batch> {
    lane: &'a Lane<B>,
    index: usize,
    object: Option<B>,
}

impl<B: Batch> Gathering<B> {
    /// Ends the gathering. Aborts its group object on a detached task.
    fn discard(&mut self) {
        if let Self::Many { group } = replace(self, Self::Empty) {
            abort([group], Scope::Group);
        }
    }
}

impl<B: Merge> Lane<B> {
    /// Decides the next step of `gathering` by the size `limit`, under the
    /// seat mutex. Takes out the members that left or took their object
    /// back, and ends a boarding that held one of them. Picks the next merge
    /// or make by the size rule, and moves a due `Many` into the flight. A
    /// due member that no group holds gets its object back.
    fn next(&self, gathering: &mut Gathering<B>, limit: Limit) -> Next<'_, B> {
        let closing = self.close.is_cancelled();
        let mut guard = self.seats.lock();
        let seats = &mut *guard;

        let left = seats
            .boarded
            .iter()
            .any(|&(index, _)| seats.seats[index].gone());
        if left {
            gathering.discard();
            seats.unboard();
        }
        let mut position = 0;
        while let Some(&(index, _)) = seats.queue.get(position) {
            if seats.seats[index].gone() {
                seats.queue.remove(position);
                seats.release(index, &self.subscription);
            } else {
                position += 1;
            }
        }
        if closing {
            gathering.discard();
            return Next::Exit;
        }

        loop {
            // Members board in join order, so the first one joined earliest.
            let Some(&(first, _)) = seats.boarded.first().or(seats.queue.front()) else {
                return Next::Wait(None);
            };
            let lingered = seats.seats[first].joined + self.linger;
            let deadline = seats.seats[first].joined + self.longest_wait();

            let sum = seats.boarded.iter().map(|(_, size)| size.get()).sum();
            let mut full = limit.reached(sum);
            let next = (seats.queue.front().copied(), seats.queue.get(1).copied());
            match (&*gathering, next) {
                (Gathering::Many { .. }, (Some((index, size)), _)) if limit.takes(sum, size) => {
                    let object = seats.seats[index].object.take();
                    return Next::Merge(Merging {
                        lane: self,
                        index,
                        object,
                    });
                }
                (Gathering::Empty, (Some((_, a)), Some((_, b)))) if limit.takes(a.get(), b) => {
                    return Next::Make(deadline);
                }
                (Gathering::Empty, (Some(_), None)) | (_, (None, _)) => {}
                // The next member does not fit. It closes the gathering, and
                // starts the next one.
                _ => full = true,
            }

            let due = full || self.subscription.unplaced() == 0 || Instant::now() >= lingered;
            if !due {
                return Next::Wait(Some(lingered));
            }
            if let Gathering::Many { group } = replace(gathering, Gathering::Empty) {
                let boarded = seats.boarded.drain(..).map(|(index, _)| index);
                seats.flight.extend(boarded);
                for &(index, _) in &seats.queue {
                    self.wakes[index].notify_one();
                }
                return Next::Fly(Manifest(self), group, deadline);
            }
            // A due member that no group holds flushes alone, and the next
            // member starts a new gathering.
            if let Some((index, _)) = seats.queue.pop_front() {
                seats.give_back(index, &self.wakes, Reply::returned, &self.subscription);
            }
        }
    }

    /// Returns the object of each member that waits for a flight, which then
    /// runs alone. A factory that failed with `error` or met the clock ends
    /// the gathering so.
    fn alone(&self, error: Option<&B::Error>) {
        let keys = self
            .seats
            .lock()
            .answer(&self.wakes, Reply::stop, &self.subscription);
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
    /// Merges the member's object into `group`, boards the member, and puts
    /// the object back. While no flight runs, only the lane task takes a
    /// seat out of the queue, so the member is still first.
    fn merge_into(self, group: &mut B) {
        if let Some(object) = &self.object {
            group.merge(object);
        }
        let mut seats = self.lane.seats.lock();
        if let Some(entry) = seats.queue.pop_front() {
            seats.boarded.push(entry);
        }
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

impl<B: Batch> Drop for Manifest<'_, B> {
    fn drop(&mut self) {
        let lane = self.0;
        let mut seats = lane.seats.lock();
        while let Some(index) = seats.flight.pop() {
            if seats.seats[index].answer.stop() {
                lane.wakes[index].notify_one();
            }
            seats.release(index, &lane.subscription);
        }
    }
}

impl<B: Batch> Drop for Closing<'_, B> {
    fn drop(&mut self) {
        let lane = self.0;
        let mut seats = lane.seats.lock();
        seats.closed = true;
        seats.answer(&lane.wakes, Reply::returned, &lane.subscription);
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
    while let Some((_manifest, group, deadline)) = gather(lane, &table).await {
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
    }
}

/// Gathers the next flight and builds its group object with the factory of
/// `table`. Returns the manifest of the flight, the group, and the deadline
/// of the flight's clock, or `None` when the lane closes.
async fn gather<'a, K>(
    lane: &'a Lane<K::Batch>,
    table: &Table<K, K::Batch>,
) -> Option<(Manifest<'a, K::Batch>, K::Batch, Instant)>
where
    K: Kind<Batch: Merge>,
{
    let mut gathering = Gathering::Empty;
    loop {
        let mut woken = pin!(lane.task.notified());
        woken.as_mut().enable();
        match lane.next(&mut gathering, table.limit()) {
            Next::Merge(merging) => {
                if let Gathering::Many { group } = &mut gathering {
                    merging.merge_into(group);
                }
                // The merges of a large gathering yield to other tasks.
                consume_budget().await;
            }
            Next::Exit => return None,
            Next::Fly(manifest, group, deadline) => return Some((manifest, group, deadline)),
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

/// Merges the first two queued members into `group`. Gives `Many`, or
/// `Empty` after it aborts the group and ends the boarding when either
/// member left or took its object back.
async fn form<B: Merge>(lane: &Lane<B>, mut group: B) -> Gathering<B> {
    for _ in 0_u8..2 {
        let lent = lane.seats.lock().lend();
        let Some((index, object)) = lent else {
            abort([group], Scope::Group);
            lane.seats.lock().unboard();
            return Gathering::Empty;
        };
        Merging {
            lane,
            index,
            object: Some(object),
        }
        .merge_into(&mut group);
        consume_budget().await;
    }
    Gathering::Many { group }
}
