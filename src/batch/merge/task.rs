//! The merge task: it forms groups from members, merges them into a group
//! object, and runs one group at a time.
//!
//! The members that join during a group form the next group, in join order.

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
    /// Merges the object of the first queued member into the group object of
    /// a `Formed` next group.
    Merge(Merging<'a, B>),
    /// Makes the group object for the first two queued members. The group
    /// ends at the deadline.
    Make(Instant),
    /// Runs the phases of the group. The guard ends the group. The group ends
    /// at the deadline.
    Flush(ActiveGroup<'a, B>, B, Instant),
    /// The merger closed.
    Exit,
}

/// The group object of the next group, as the merge task sees it. Its
/// members are the grouped members of the merger.
///
/// Only `Formed` holds a group object, so only a group of two or more members
/// flushes. [`start_group`] merges the first two members, and each later merge
/// adds one. No merge takes a group past the limit: a member that does not fit
/// closes the group, and starts the next one.
enum NextGroup<B> {
    Empty,
    Formed { group: B },
}

/// Marks its merger closed on every exit of the merge task. Gives back the
/// object of each member that waits for a group, and wakes that member. The
/// `ActiveGroup` of a group that runs drops first, and ends that group.
struct Closing<'a, B: Batch>(&'a Merger<B>);

/// The guard of the group that runs. Its drop ends the group on every exit of
/// the merge task, including a panic or an abort. It ends each answer that is
/// not final, wakes that member, and frees the record of each member that has
/// left. Only the step that fills the list of flushing members makes it.
struct ActiveGroup<'a, B: Batch>(&'a Merger<B>);

/// The object of the first queued member, at `index`, out of its record while
/// the merge task merges it outside the mutex. The member stays in the queue,
/// so the merger holds its record, and the member waits until the object is
/// back. The drop puts the object back, including when the merge panics. Only
/// a merge that finished groups the member.
struct Merging<'a, B: Batch> {
    merger: &'a Merger<B>,
    index: usize,
    object: Option<B>,
}

impl<B: Batch> NextGroup<B> {
    /// Drops the next group. Aborts its group object on a detached task.
    fn discard(&mut self) {
        if let Self::Formed { group } = replace(self, Self::Empty) {
            abort([group], Scope::Group);
        }
    }
}

impl<B: Merge> Merger<B> {
    /// Decides the next step of the merge task, under the mutex of the
    /// members. Removes the members that left or took their object back, and
    /// ungroups the members when a grouped member left. Picks the next merge or
    /// make by the size `limit`. Starts the flush of `next_group` when it is
    /// due. A due member that no group holds gets its object back.
    fn next(&self, next_group: &mut NextGroup<B>, limit: Limit) -> Next<'_, B> {
        let closing = self.close.is_cancelled();
        let mut guard = self.members.lock();
        let members = &mut *guard;

        let left = members
            .grouped
            .iter()
            .any(|&(index, _)| members.records[index].gone());
        if left {
            next_group.discard();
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
            next_group.discard();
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
            let full = match (&*next_group, next) {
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
                // The next member does not fit. It closes the group, and
                // starts the next one.
                _ => true,
            };

            let due = full || self.subscription.free_places() == 0 || Instant::now() >= lingered;
            if !due {
                return Next::Wait(Some(lingered));
            }
            if let NextGroup::Formed { group } = replace(next_group, NextGroup::Empty) {
                let grouped = members.grouped.drain(..).map(|(index, _)| index);
                members.flushing.extend(grouped);
                for &(index, _) in &members.queue {
                    self.wake_members[index].notify_one();
                }
                return Next::Flush(ActiveGroup(self), group, deadline);
            }
            // A due member that no group holds flushes alone. The next
            // member starts a new group.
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

    /// Returns the object of each member that waits for a group. Each member
    /// then runs alone. A factory that failed with `error`, or ran past the
    /// deadline, ends the wait this way.
    fn give_all_back(&self, error: Option<&B::Error>) {
        let keys = self
            .members
            .lock()
            .answer(&self.wake_members, Reply::stop, &self.subscription);
        self.log_failure("factory", keys, error);
    }

    /// Logs a failed group, with the factory's `error` when the factory
    /// failed. The first failure of the merger logs at warn. Each later one
    /// logs at debug. Each member flushes alone and decides its own outcome. A
    /// close logs at debug. The span of a failed group step holds the error of
    /// that step.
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
    /// Merges the member's object into `group`, groups the member, and puts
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
/// No attempt waits longer than the timeout plus three flush budgets, plus the
/// time that a group takes to react to its cancel signal.
///
/// One canceller covers each group: the factory, the merges, every group
/// phase, and `group.abort()`. It fires at the first join of the group plus
/// [`Merger::longest_wait`], or when the merger closes. A member waits on the
/// merger at most that long, and the phase floor of the member covers this
/// wait.
pub(crate) async fn serve<K>(merger: Arc<Merger<K::Batch>>, table: Arc<Table<K, K::Batch>>)
where
    K: Kind<Batch: Merge>,
{
    let merger = &*merger;
    let _closing = Closing(merger);
    while let Some((_active, group, deadline)) = next_group(merger, &table).await {
        let canceller = Canceller::default();
        let fire = async {
            select! {
                () = sleep_until(deadline) => {}
                () = merger.close.cancelled() => {}
            }
        };
        canceller
            .race(fire, pin!(flush_group(merger, canceller.signal(), group)))
            .await;
    }
}

/// Forms the next group and builds its group object with the factory of
/// `table`. Returns the `ActiveGroup` guard, the group object, and the
/// deadline of the group, or `None` when the merger closes.
async fn next_group<'a, K>(
    merger: &'a Merger<K::Batch>,
    table: &Table<K, K::Batch>,
) -> Option<(ActiveGroup<'a, K::Batch>, K::Batch, Instant)>
where
    K: Kind<Batch: Merge>,
{
    let mut next_group = NextGroup::Empty;
    loop {
        let mut woken = pin!(merger.wake_task.notified());
        woken.as_mut().enable();
        match merger.next(&mut next_group, table.limit()) {
            Next::Merge(merging) => {
                if let NextGroup::Formed { group } = &mut next_group {
                    merging.merge_into(group);
                }
                // The merges of a large group yield to other tasks.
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
                next_group = match made {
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

/// Merges the first two queued members into `group`. Returns `Formed` when
/// both merges succeed. Returns `Empty` when a member has left or took its
/// object back. It then aborts the group and ungroups the members.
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
