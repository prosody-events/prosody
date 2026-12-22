//! The task of one batch. It owns the lease of the batch, and runs the steps
//! that the batch takes once for all its members: the send, the decision
//! write, the Kafka commit, and the return of the writer.

use super::batch::{Batch, End, INLINE, Member, Progress, Step, departed};
use super::error::PartitionError;
use super::join::Open;
use super::{Idle, Inner, Row, Settings, Slot, confirm};
use crate::batch::{Record, Sends};
use crate::coordinator::Undecided;
use crate::decision::store::{DecisionStore, DecisionWriter, Update};
use crate::decision::{BatchId, Decision, Destination, Output, RecordFingerprint};
use crate::error::RetryAlert;
use crate::producer::transaction::{Coordinates, Factory, Lease, Ownership, Reservation};
use crate::timers::datetime::CompactDateTime;
use smallvec::SmallVec;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::{ptr, slice};
use tokio::select;
use tokio::sync::watch;
use tracing::{error, warn};

/// The members of a batch after its freeze, in member order.
type Members = SmallVec<[Member; INLINE]>;

/// Each member has one set of records. Only the send needs their payloads.
struct Frozen {
    members: Members,
    sends: SmallVec<[Arc<Sends>; INLINE]>,
    reservations: SmallVec<[Reservation; INLINE]>,
}

/// The records of the members of a batch, in member order.
///
/// Do not swap in a `flat_map`. Its function returns a borrow, and the
/// compiler then cannot prove that the spawned task of the batch is `Send`.
#[derive(Clone)]
struct Records<'a> {
    members: slice::Iter<'a, Arc<Sends>>,
    records: slice::Iter<'a, Record>,
}

impl<F, O, S> Inner<F, O, S>
where
    F: Factory,
    O: Ownership,
    S: DecisionStore,
{
    /// The new batch started its recovery window before it sent the records.
    /// Check after the send so that the wait for a producer also counts.
    pub(super) fn can_rejoin(&self, limit: CompactDateTime) -> bool {
        let now = CompactDateTime::now();
        #[cfg(test)]
        let now = self.probe.clock.lock().map_or(now, Ok);
        if matches!(now, Ok(time) if time <= limit) {
            return true;
        }
        self.stopped.store(true, Ordering::Release);
        error!(
            segment = ?self.segment,
            %limit,
            ?now,
            "A deferred timer cannot cover another recovery window. Prosody stops the \
             partition and aborts the batch. Check timer retention."
        );
        false
    }

    /// Runs `batch` to its end. The first reservation starts checkout.
    /// Then, as the last task of the partition, clears a retired row.
    pub(super) async fn run(
        self: Arc<Self>,
        batch: Arc<Batch>,
        progress: watch::Sender<Progress>,
        reservation: Reservation,
    ) {
        self.drive(&batch, &progress, reservation).await;
        drop((progress, batch));
        self.finish().await;
    }

    /// Takes the steps of `batch` that run once for every member.
    async fn drive(
        &self,
        batch: &Batch,
        progress: &watch::Sender<Progress>,
        reservation: Reservation,
    ) {
        let lease = select! {
            biased;
            () = self.close_empty(batch) => return,
            lease = self.requester.begin(reservation) => lease,
        };
        let Frozen {
            members,
            sends,
            reservations,
        } = self.freeze(batch);
        let mut lease = match lease {
            Ok(lease) => lease,
            Err(error) => return fail(batch, progress, &members, None, error.into()),
        };
        for reservation in reservations {
            lease.join(reservation);
        }
        if members.is_empty() {
            return confirm(lease.abort().await);
        }

        // The clock read comes before the first enqueue, so the deadline
        // never counts from a later time than the oldest record.
        let now = CompactDateTime::now();
        #[cfg(test)]
        let now = self.probe.clock.lock().map_or(now, Ok);
        let deadline = now.and_then(|now| now.add_duration(self.settings.window));
        let deadline = match deadline {
            Ok(deadline) => deadline,
            Err(clock) => {
                drop(sends);
                confirm(lease.abort().await);
                return fail(batch, progress, &members, None, clock.into());
            }
        };
        let Some((lease, outputs)) = self.send(batch, progress, &members, sends, lease).await
        else {
            return;
        };
        progress.send_replace(Progress::Sent);

        if !batch.gather(&members, Step::Decided).await {
            confirm(lease.abort().await);
            return batch.release(progress, &members, |_| End::Again);
        }
        // Each run stays with its member until the writer is free. A member
        // that leaves during the wait sends the other runs to a new batch.
        #[cfg(test)]
        self.probe.ready.send_modify(|ready| *ready += 1);
        let guard = select! {
            biased;
            () = batch.departed(&members) => {
                confirm(lease.abort().await);
                return batch.release(progress, &members, |_| End::Again);
            }
            guard = self.writer.clone().lock_owned() => guard,
        };
        let mut slot = Slot {
            guard,
            stopped: self.stopped.clone(),
        };
        let update = match self.decision(batch, &members, &outputs, deadline) {
            Ok(update) => update,
            Err(end) => {
                drop(slot);
                confirm(lease.abort().await);
                return batch.release(progress, &members, |_| end.clone());
            }
        };
        let Some(Idle { writer, row }) = slot.guard.take() else {
            confirm(lease.abort().await);
            return batch.release(progress, &members, undecided(Undecided::Aborted));
        };
        // From this write on, the batch belongs to recovery until it retires.
        let alert = RetryAlert::default();
        let decide = writer.write(update, &alert, || self.revoked());
        let Ok(writer) = decide.await else {
            warn!(
                segment = ?self.segment,
                "The client lost the partition during the decision write of a transactional \
                 batch. Prosody stops the batch. The next owner of the partition finishes it."
            );
            // The partition stops before a member learns of the failure.
            drop(slot);
            return batch.release(progress, &members, undecided(Undecided::Lost));
        };
        row.replaced();
        progress.send_replace(Progress::Decided);

        if !self.publish(batch, &members, lease).await {
            // The partition stops before a member learns of the failure.
            drop(slot);
            progress.send_replace(Progress::Stopped);
            return;
        }
        progress.send_replace(Progress::Committed);
        if batch.gather(&members, Step::Retired).await {
            self.hand_back(&mut slot, writer, progress).await;
        }
    }

    /// Cancel checkout when every member left. Hold the admission lock
    /// across the check and removal so no new member can join in between.
    async fn close_empty(&self, batch: &Batch) {
        loop {
            batch.changed.notified().await;
            let mut open = self.open.lock();
            if batch.with(|entries| entries.iter().all(|entry| entry.left)) {
                close(&mut open, batch);
                return;
            }
        }
    }

    /// Closes the batch to later members. Returns each member that did not
    /// leave, with its sends and reservation.
    fn freeze(&self, batch: &Batch) -> Frozen {
        close(&mut self.open.lock(), batch);
        batch.with(|entries| {
            let mut frozen = Frozen {
                members: SmallVec::with_capacity(entries.len()),
                sends: SmallVec::with_capacity(entries.len()),
                reservations: SmallVec::with_capacity(entries.len()),
            };
            for (index, entry) in entries.iter_mut().enumerate() {
                if let Some(reservation) = entry.reservation.take()
                    && let Some(sends) = entry.sends.upgrade()
                {
                    frozen.reservations.push(reservation);
                    frozen.members.push((index, sends.len()));
                    frozen.sends.push(sends);
                }
            }
            frozen
        })
    }

    /// Sends the records of `members` in member order, and returns the lease
    /// with the output of each record. A failure releases every member.
    async fn send(
        &self,
        batch: &Batch,
        progress: &watch::Sender<Progress>,
        members: &Members,
        sends: SmallVec<[Arc<Sends>; INLINE]>,
        lease: Lease<F>,
    ) -> Option<(Lease<F>, SmallVec<[Output; 1]>)> {
        let records = Records {
            members: sends.iter(),
            records: [].iter(),
        };
        let count: usize = members.iter().map(|(_, count)| count).sum();
        let mut outputs = SmallVec::with_capacity(count);
        let mut unplaced = records.clone();
        let place = |placed: Coordinates| {
            if let Some(record) = unplaced.next() {
                outputs.push(Output {
                    destination: Destination { name: record.topic },
                    partition: placed.partition(),
                    offset: placed.offset(),
                    record: RecordFingerprint::from(&record.id),
                });
            }
        };
        let sent = lease.send(records, place).await;
        // Capacity returns at commit or abort. A slow retirement must
        // retain no payload after another batch takes that capacity.
        drop(sends);
        let lease = match sent {
            Ok(lease) => lease,
            Err(failed) => {
                let owner = owner(members, failed.at);
                let (error, aborted) = failed.abort().await;
                confirm(aborted);
                fail(batch, progress, members, owner, PartitionError::Send(error));
                return None;
            }
        };
        if outputs.len() != count {
            confirm(lease.abort().await);
            fail(batch, progress, members, None, PartitionError::Unplaced);
            return None;
        }
        Some((lease, outputs))
    }

    /// Take all the runs under one lock. If a member left before this
    /// point, each survivor needs its run to join the next batch.
    fn decision(
        &self,
        batch: &Batch,
        members: &Members,
        outputs: &[Output],
        deadline: CompactDateTime,
    ) -> Result<Update, End> {
        let aborted = || End::Undecided(Undecided::Aborted);
        if self.stopped() {
            return Err(aborted());
        }

        let runs = batch.with(|entries| {
            if departed(entries, members) {
                return Err(End::Again);
            }
            let mut start = 0;
            let mut runs = SmallVec::with_capacity(members.len());
            for (at, count) in members {
                let mut run = entries[*at].run.take().ok_or_else(aborted)?;
                let end = start + count;
                run.outputs = outputs
                    .get(start..end)
                    .ok_or_else(aborted)?
                    .iter()
                    .copied()
                    .collect();
                runs.push(run);
                start = end;
            }
            Ok(runs)
        })?;
        let Settings {
            version, limits, ..
        } = &self.settings;
        let decision = Decision::new(BatchId::new(), version.clone(), deadline, runs, *limits);
        let decision = decision
            .inspect_err(|invalid| {
                error!(
                    segment = ?self.segment,
                    %invalid,
                    "The decision of a transactional batch does not match the runs that its \
                     prepares checked. This is a defect. Prosody aborts the batch, restores the \
                     keyed state of each run, and abandons its events. Report this defect."
                );
            })
            .map_err(|_| aborted())?;
        let update = Update::decide(&decision);
        drop(decision);

        // Check the deadline only before the first write. The store can
        // apply a write and lose its acknowledgment. Each retry must send
        // the same bytes even after the deadline.
        let now = CompactDateTime::now();
        #[cfg(test)]
        let now = self.probe.clock.lock().map_or(now, Ok);
        if !matches!(now, Ok(time) if time < deadline) {
            self.stopped.store(true, Ordering::Release);
            error!(
                segment = ?self.segment,
                %deadline,
                ?now,
                "Prosody cannot verify that the recovery deadline is in the future. It stops \
                 the partition and aborts the batch. Check the clock and the delay before \
                 the decision write."
            );
            return Err(aborted());
        }
        Ok(update)
    }

    /// Commits the Kafka transaction of a decided batch after every member
    /// promoted its stage. Returns whether Kafka committed. Only a complete
    /// send returns `lease`, so no record publishes before every delivery.
    async fn publish(&self, batch: &Batch, members: &Members, lease: Lease<F>) -> bool {
        if !batch.gather(members, Step::Promoted).await {
            return false;
        }
        let Err(failure) = lease.commit().await else {
            return true;
        };
        error!(
            segment = ?self.segment,
            %failure,
            "Kafka did not commit a decided transaction. The partition processes no more events \
             in this assignment. The next owner publishes the batch."
        );
        false
    }

    /// Puts `writer` back after every member retired. While another batch
    /// task lives, the row keeps the retired decision, and the next decision
    /// replaces it. Otherwise the row clears.
    async fn hand_back(
        &self,
        slot: &mut Slot<S>,
        writer: DecisionWriter<S>,
        progress: &watch::Sender<Progress>,
    ) {
        if self.batches.load(Ordering::Acquire) > 1 {
            progress.send_replace(Progress::Retained);
            *slot.guard = Some(Idle {
                writer,
                row: Row::Retired(progress.clone()),
            });
            return;
        }
        *slot.guard = self.clear(writer).await;
        if slot.guard.is_some() {
            progress.send_replace(Progress::Ended);
        }
    }

    /// Ends the task. The last batch task of the partition clears a retired
    /// row, so the row never keeps a retired decision while no batch runs.
    async fn finish(&self) {
        // A cancelled batch must not queue behind a slow retirement.
        if self.batches.fetch_sub(1, Ordering::AcqRel) != 1 {
            return;
        }
        let mut slot = Slot {
            guard: self.writer.clone().lock_owned().await,
            stopped: self.stopped.clone(),
        };
        // A new batch can start before this task gets the writer.
        let last = self.batches.load(Ordering::Acquire) == 0;
        let retired = matches!(
            &*slot.guard,
            Some(Idle {
                row: Row::Retired(_),
                ..
            })
        );
        if last
            && retired
            && let Some(idle) = slot.guard.take()
        {
            *slot.guard = self.clear(idle.writer).await;
            if slot.guard.is_some() {
                idle.row.replaced();
            }
        }
    }

    /// Clears the row of `writer`. Returns `None` when the client lost the
    /// partition first.
    async fn clear(&self, writer: DecisionWriter<S>) -> Option<Idle<S>> {
        let alert = RetryAlert::default();
        let clear = writer.write(Update::CLEAR, &alert, || self.revoked());
        let writer = clear.await.ok()?;
        Some(Idle {
            writer,
            row: Row::Clear,
        })
    }
}

impl<'a> Iterator for Records<'a> {
    type Item = &'a Record;

    fn next(&mut self) -> Option<&'a Record> {
        loop {
            if let Some(record) = self.records.next() {
                return Some(record);
            }
            let sends = self.members.next()?;
            self.records = sends.records().iter();
        }
    }
}

/// Close only this batch. A larger run can already have opened another.
fn close(open: &mut Option<Open>, batch: &Batch) {
    if open
        .as_ref()
        .is_some_and(|open| ptr::eq(Arc::as_ptr(&open.batch), batch))
    {
        *open = None;
    }
}

/// Releases each member of `members` after a failure before its decision.
/// The member that `owner` names gets `error`, and every other member joins a
/// later batch. Without an owner, every member gets `error`.
fn fail(
    batch: &Batch,
    progress: &watch::Sender<Progress>,
    members: &Members,
    owner: Option<usize>,
    error: PartitionError,
) {
    let error = Arc::new(error);
    batch.release(progress, members, |at| match owner {
        Some(owner) if owner != at => End::Again,
        _ => End::Failed(error.clone()),
    });
}

/// Gives each member the end `undecided`.
fn undecided(undecided: Undecided) -> impl FnMut(usize) -> End {
    move |_| End::Undecided(undecided)
}

/// The index of the member that sent the record at position `at` of the
/// send of `members`.
fn owner(members: &Members, at: usize) -> Option<usize> {
    let mut start = 0;
    for (index, count) in members {
        start += count;
        if at < start {
            return Some(*index);
        }
    }
    None
}
