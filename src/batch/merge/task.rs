//! The merge task: it gathers members, merges them into a group object, and
//! runs one group at a time.
//!
//! The task merges the members that join behind a group when the group
//! ends, in join order.

use super::group::{Reply, flush_group};
use super::{Merger, abort};
use crate::batch::method::Scope;
use crate::batch::set::Kind;
use crate::batch::signal::Canceller;
use crate::batch::table::Table;
use crate::batch::{Batch, Limit, Merge};
use crate::error::log_at;
use std::any::type_name;
use std::mem::replace;
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use tokio::select;
use tokio::task::coop::consume_budget;
use tokio::time::{Instant, sleep_until};
use tracing::{Level, error};

/// What the merge task does next.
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
    /// Flies the group. The active ends the group. The clock fires at the
    /// deadline.
    Flush(ActiveGroup<'a, B>, B, Instant),
    /// The merger closed.
    Exit,
}

/// The group object of the next group, as the merge task sees it. Its
/// members are the grouped members of the merger.
///
/// Only `Many` holds a group object, so only a gathering of two or more
/// members flushes. [`form`] merges the first two, and each later merge joins
/// one. No merge takes a group past the limit: a member that does not fit
/// closes the gathering, and starts the next one. `Option<B>` is shorter,
/// but these names carry that rule.
enum NextGroup<B> {
    Empty,
    Formed { group: B },
}

/// Marks its merger closed on every exit of the merge task. Gives back the
/// object of each member that waits for a group, and wakes that member. The
/// active of a group that runs drops first, and ends that group.
struct Closing<'a, B: Batch>(&'a Merger<B>);

/// The members of the group that runs. Its drop ends the group on every
/// exit of the merge task, also a panic or an abort. It stops each answer
/// that is not final, wakes that member, and frees the members of members that
/// left. Only the step that fills the group list makes it.
struct ActiveGroup<'a, B: Batch>(&'a Merger<B>);

/// The object of the first queued member, member `index`, out of its member
/// while the merge task merges it outside the member mutex. The member stays
/// in the queue, so the merger holds its member, and it waits until the object
/// is back. The drop puts the object back, also when the merge panics. Only
/// a merge that finished joins the member.
struct Merging<'a, B: Batch> {
    merger: &'a Merger<B>,
    index: usize,
    object: Option<B>,
}

impl<B: Batch> NextGroup<B> {
    /// Ends the gathering. Aborts its group object on a detached task.
    fn discard(&mut self) {
        if let Self::Formed { group } = replace(self, Self::Empty) {
            abort([group], Scope::Group);
        }
    }
}

impl<B: Merge> Merger<B> {
    /// Decides the next step of `gathering` by the size `limit`, under the
    /// member mutex. Takes out the members that left or took their object
    /// back, and ends a grouping that held one of them. Picks the next merge
    /// or make by the size rule, and moves a due `Many` into the group. A
    /// due member that no group holds gets its object back.
    fn next(&self, gathering: &mut NextGroup<B>, limit: Limit) -> Next<'_, B> {
        let closing = self.close.is_cancelled();
        let mut guard = self.members.lock();
        let members = &mut *guard;

        let left = members
            .grouped
            .iter()
            .any(|&(index, _)| members.records[index].gone());
        if left {
            gathering.discard();
            members.ungroup();
        }
        let mut position = 0;
        while let Some(&(index, _)) = members.queue.get(position) {
            if members.records[index].gone() {
                members.queue.remove(position);
                members.free(index, &self.subscription);
            } else {
                position += 1;
            }
        }
        if closing {
            gathering.discard();
            return Next::Exit;
        }

        loop {
            // Members join in join order, so the first one joined earliest.
            let Some(&(first, _)) = members.grouped.first().or(members.queue.front()) else {
                return Next::Wait(None);
            };
            let lingered = members.records[first].joined + self.linger;
            let deadline = members.records[first].joined + self.longest_wait();

            let sum = members.grouped.iter().map(|(_, size)| size.get()).sum();
            let next = (
                members.queue.front().copied(),
                members.queue.get(1).copied(),
            );
            let full = match (&*gathering, next) {
                (NextGroup::Formed { .. }, (Some((index, size)), _)) if limit.takes(sum, size) => {
                    let object = members.records[index].object.take();
                    return Next::Merge(Merging {
                        merger: self,
                        index,
                        object,
                    });
                }
                (NextGroup::Empty, (Some((_, a)), Some((_, b)))) if limit.takes(a.get(), b) => {
                    return Next::Make(deadline);
                }
                (NextGroup::Empty, (Some(_), None)) | (_, (None, _)) => limit.reached(sum),
                // The next member does not fit. It closes the gathering, and
                // starts the next one.
                _ => true,
            };

            let due = full || self.subscription.free_places() == 0 || Instant::now() >= lingered;
            if !due {
                return Next::Wait(Some(lingered));
            }
            if let NextGroup::Formed { group } = replace(gathering, NextGroup::Empty) {
                let grouped = members.grouped.drain(..).map(|(index, _)| index);
                members.flushing.extend(grouped);
                for &(index, _) in &members.queue {
                    self.wake_members[index].notify_one();
                }
                return Next::Flush(ActiveGroup(self), group, deadline);
            }
            // A due member that no group holds flushes alone, and the next
            // member starts a new gathering.
            if let Some((index, _)) = members.queue.pop_front() {
                members.give_back(
                    index,
                    &self.wake_members,
                    Reply::returned,
                    &self.subscription,
                );
            }
        }
    }

    /// Returns the object of each member that waits for a group, which then
    /// runs alone. A factory that failed with `error` or met the clock ends
    /// the gathering so.
    fn give_all_back(&self, error: Option<&B::Error>) {
        let keys = self
            .members
            .lock()
            .answer(&self.wake_members, Reply::stop, &self.subscription);
        self.log_failure("factory", keys, error);
    }

    /// Logs a failed group, with the factory's `error` when the factory
    /// failed. The first failure of the merger logs at warn, and each later one
    /// at debug, because each member flushes alone and decides its own
    /// outcome. A close logs at debug. The span of a failed group step holds
    /// that step's error.
    pub(super) fn log_failure(&self, step: &'static str, keys: usize, error: Option<&B::Error>) {
        let level = if self.close.is_cancelled() || self.failed_before.swap(true, Ordering::Relaxed)
        {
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
    /// Merges the member's object into `group`, joins the member, and puts
    /// the object back. While no group runs, only the merge task takes a
    /// member out of the queue, so the member is still first.
    fn merge_into(self, group: &mut B) {
        if let Some(object) = &self.object {
            group.merge(object);
        }
        let mut members = self.merger.members.lock();
        if let Some(entry) = members.queue.pop_front() {
            members.grouped.push(entry);
        }
    }
}

impl<B: Batch> Drop for Merging<'_, B> {
    /// Puts the object back, and wakes the member.
    fn drop(&mut self) {
        let mut members = self.merger.members.lock();
        members.records[self.index].object = self.object.take();
        drop(members);
        self.merger.wake_members[self.index].notify_one();
    }
}

impl<B: Batch> Drop for ActiveGroup<'_, B> {
    fn drop(&mut self) {
        let merger = self.0;
        let mut members = merger.members.lock();
        while let Some(index) = members.flushing.pop() {
            members.give_back(
                index,
                &merger.wake_members,
                Reply::stop,
                &merger.subscription,
            );
        }
    }
}

impl<B: Batch> Drop for Closing<'_, B> {
    fn drop(&mut self) {
        let merger = self.0;
        let mut members = merger.members.lock();
        members.closed = true;
        members.answer(&merger.wake_members, Reply::returned, &merger.subscription);
        drop(members);
        if !merger.close.is_cancelled() {
            error!(
                batch = type_name::<B>(),
                "The merge task of a shared batch stopped before its subscription closed it, so \
                 each member flushes alone from now on. Find the batch method that panicked."
            );
        }
    }
}

/// Serves `merger` until its subscription closes it. The factory of `table`
/// makes the group objects.
///
/// One clock covers each group: the factory, the merges, every group phase,
/// and `group.abort()`. It fires at the group's first join plus
/// [`Merger::longest_wait`], or when the merger closes. A member waits on the
/// merger at most that long, and the phase floor of a member covers this wait. So
/// no attempt passes the timeout plus three flush budgets, plus the time that a
/// group takes to obey its clock.
pub(crate) async fn serve<K>(merger: Arc<Merger<K::Batch>>, table: Arc<Table<K, K::Batch>>)
where
    K: Kind<Batch: Merge>,
{
    let merger = &*merger;
    let _closing = Closing(merger);
    while let Some((_active, group, deadline)) = next_group(merger, &table).await {
        let clock = Canceller::default();
        let fire = async {
            select! {
                () = sleep_until(deadline) => {}
                () = merger.close.cancelled() => {}
            }
        };
        clock
            .race(fire, pin!(flush_group(merger, clock.signal(), group)))
            .await;
    }
}

/// Gathers the next group and builds its group object with the factory of
/// `table`. Returns the active of the group, the group, and the deadline
/// of the group's clock, or `None` when the merger closes.
async fn next_group<'a, K>(
    merger: &'a Merger<K::Batch>,
    table: &Table<K, K::Batch>,
) -> Option<(ActiveGroup<'a, K::Batch>, K::Batch, Instant)>
where
    K: Kind<Batch: Merge>,
{
    let mut gathering = NextGroup::Empty;
    loop {
        let mut woken = pin!(merger.wake_task.notified());
        woken.as_mut().enable();
        match merger.next(&mut gathering, table.limit()) {
            Next::Merge(merging) => {
                if let NextGroup::Formed { group } = &mut gathering {
                    merging.merge_into(group);
                }
                // The merges of a large gathering yield to other tasks.
                consume_budget().await;
            }
            Next::Exit => return None,
            Next::Flush(active, group, deadline) => return Some((active, group, deadline)),
            Next::Wait(until) => select! {
                () = woken => {}
                () = sleep_until(until.unwrap_or_else(Instant::now)), if until.is_some() => {}
                () = merger.close.cancelled() => {}
            },
            Next::Make(deadline) => {
                let made = select! {
                    made = table.kind().make() => made.map_err(Some),
                    () = sleep_until(deadline) => Err(None),
                    () = merger.close.cancelled() => continue,
                };
                gathering = match made {
                    Ok(group) => start_group(merger, group).await,
                    Err(error) => {
                        merger.give_all_back(error.as_ref());
                        NextGroup::Empty
                    }
                };
            }
        }
    }
}

/// Merges the first two queued members into `group`. Gives `Many`, or
/// `Empty` after it aborts the group and ends the grouping when either
/// member left or took its object back.
async fn start_group<B: Merge>(merger: &Merger<B>, mut group: B) -> NextGroup<B> {
    for _ in 0_u8..2 {
        let taken = merger.members.lock().take_for_merge();
        let Some((index, object)) = taken else {
            abort([group], Scope::Group);
            merger.members.lock().ungroup();
            return NextGroup::Empty;
        };
        Merging {
            merger,
            index,
            object: Some(object),
        }
        .merge_into(&mut group);
        consume_budget().await;
    }
    NextGroup::Formed { group }
}
