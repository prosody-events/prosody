//! The task of one batch. It owns the lease of the batch, and runs the steps
//! that the batch takes once for all its members: the send, the decision
//! write, the Kafka commit, and the return of the writer.

use super::batch::{Batch, End, INLINE, Progress, Step};
use super::error::PartitionError;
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
use tokio::sync::watch;
use tracing::{error, warn};

/// The members of a batch after its freeze: the index of each member and
/// its sends, in member order.
type Members = SmallVec<[(usize, Arc<Sends>); INLINE]>;

/// The records of the members of a batch, in member order.
///
/// Do not swap in a `flat_map`. Its function returns a borrow, and the
/// compiler then cannot prove that the spawned task of the batch is `Send`.
#[derive(Clone)]
struct Records<'a> {
    members: slice::Iter<'a, (usize, Arc<Sends>)>,
    records: slice::Iter<'a, Record>,
}

impl<F, O, S> Inner<F, O, S>
where
    F: Factory,
    O: Ownership,
    S: DecisionStore,
{
    /// Runs `batch` to its end. Its first member reserved `reservation`.
    /// Then, as the last task of the partition, clears a retired row.
    pub(super) async fn run(
        self: Arc<Self>,
        batch: Arc<Batch>,
        progress: watch::Sender<Progress>,
        reservation: Reservation,
    ) {
        self.drive(&batch, &progress, reservation).await;
        drop(progress);
        self.finish().await;
    }

    /// Takes the steps of `batch` that run once for every member.
    async fn drive(
        &self,
        batch: &Batch,
        progress: &watch::Sender<Progress>,
        reservation: Reservation,
    ) {
        let lease = self.requester.begin(reservation).await;
        let (members, reservations) = self.freeze(batch);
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
        let deadline =
            CompactDateTime::now().and_then(|now| now.add_duration(self.settings.window));
        let deadline = match deadline {
            Ok(deadline) => deadline,
            Err(clock) => {
                confirm(lease.abort().await);
                return fail(batch, progress, &members, None, clock.into());
            }
        };
        let Some((lease, outputs)) = self.send(batch, progress, &members, lease).await else {
            return;
        };
        progress.send_replace(Progress::Sent);

        if !batch.gather(&indices(&members), Step::Decided).await {
            confirm(lease.abort().await);
            return batch.release(progress, &indices(&members), |_| End::Again);
        }
        let Some(decision) = self.decision(batch, &members, &outputs, deadline) else {
            confirm(lease.abort().await);
            return batch.release(progress, &indices(&members), undecided(Undecided::Aborted));
        };
        let mut slot = Slot {
            guard: self.writer.clone().lock_owned().await,
            lost: self.lost.clone(),
        };
        let Some(Idle { writer, .. }) = slot.guard.take() else {
            confirm(lease.abort().await);
            return batch.release(progress, &indices(&members), undecided(Undecided::Aborted));
        };
        // From this write on, the batch belongs to recovery until it retires.
        let alert = RetryAlert::default();
        let decide = writer.write(Update::decide(&decision), &alert, || self.revoked());
        let Ok(writer) = decide.await else {
            warn!(
                segment = ?self.segment,
                "The client lost the partition during the decision write of a transactional \
                 batch. Prosody stops the batch. The next owner of the partition finishes it."
            );
            return batch.release(progress, &indices(&members), undecided(Undecided::Lost));
        };
        progress.send_replace(Progress::Decided);

        if !self.publish(batch, &members, lease).await {
            // The partition stops before a member learns of the failure.
            drop(slot);
            progress.send_replace(Progress::Stopped);
            return;
        }
        progress.send_replace(Progress::Committed);
        if batch.gather(&indices(&members), Step::Retired).await {
            self.hand_back(&mut slot, writer).await;
        }
        progress.send_replace(Progress::Ended);
    }

    /// Closes the batch to later members. Returns each member that did not
    /// leave, and the reservations of the members after the first.
    fn freeze(&self, batch: &Batch) -> (Members, SmallVec<[Reservation; INLINE]>) {
        let mut open = self.open.lock();
        if (open.as_ref()).is_some_and(|open| ptr::eq(Arc::as_ptr(&open.batch), batch)) {
            *open = None;
        }
        batch.with(|entries| {
            let reservations = (entries.iter_mut())
                .filter_map(|entry| entry.reservation.take())
                .collect();
            let members = (entries.iter().enumerate())
                .filter(|(_, entry)| !entry.left)
                .map(|(at, entry)| (at, entry.sends.clone()))
                .collect();
            (members, reservations)
        })
    }

    /// Sends the records of `members` in member order, and returns the lease
    /// with the output of each record. A failure releases every member.
    async fn send(
        &self,
        batch: &Batch,
        progress: &watch::Sender<Progress>,
        members: &Members,
        lease: Lease<F>,
    ) -> Option<(Lease<F>, SmallVec<[Output; 1]>)> {
        let records = Records {
            members: members.iter(),
            records: [].iter(),
        };
        let count: usize = members.iter().map(|(_, sends)| sends.len()).sum();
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

    /// The decision of the runs of `members` with `outputs`. `None` when the
    /// decision breaks an invariant. That is a defect, because admission
    /// checked each run and the combination.
    fn decision(
        &self,
        batch: &Batch,
        members: &Members,
        outputs: &[Output],
        deadline: CompactDateTime,
    ) -> Option<Decision> {
        let runs = batch.with(|entries| {
            let mut start = 0;
            let mut runs = SmallVec::with_capacity(members.len());
            for (at, sends) in members {
                let mut run = entries.get_mut(*at)?.run.take()?;
                let end = start + sends.len();
                run.outputs = outputs.get(start..end)?.iter().copied().collect();
                runs.push(run);
                start = end;
            }
            Some(runs)
        })?;
        let Settings {
            version, limits, ..
        } = &self.settings;
        let decision = Decision::new(BatchId::new(), version.clone(), deadline, runs, *limits);
        decision
            .inspect_err(|invalid| {
                error!(
                    segment = ?self.segment,
                    %invalid,
                    "The decision of a transactional batch does not match the runs that its \
                     prepares checked. This is a defect. Prosody aborts the batch, restores the \
                     keyed state of each run, and abandons its events. Report this defect."
                );
            })
            .ok()
    }

    /// Commits the Kafka transaction of a decided batch after every member
    /// promoted its stage. Returns whether Kafka committed.
    async fn publish(&self, batch: &Batch, members: &Members, lease: Lease<F>) -> bool {
        if !batch.gather(&indices(members), Step::Promoted).await {
            return false;
        }
        let Err(failure) = lease.commit().await else {
            return true;
        };
        error!(
            segment = ?self.segment,
            %failure,
            "Kafka did not commit a decided transaction. Prosody stops the transactional sends \
             of the partition. Recovery publishes the batch again when the partition is \
             reassigned."
        );
        false
    }

    /// Puts `writer` back after every member retired. While another batch
    /// task lives, the row keeps the retired decision, and the next decision
    /// replaces it. Otherwise the row clears.
    async fn hand_back(&self, slot: &mut Slot<S>, writer: DecisionWriter<S>) {
        if self.batches.load(Ordering::Acquire) > 1 {
            *slot.guard = Some(Idle {
                writer,
                row: Row::Retired,
            });
            return;
        }
        *slot.guard = self.clear(writer).await;
    }

    /// Ends the task. The last batch task of the partition clears a retired
    /// row, so the row never keeps a retired decision while no batch runs.
    async fn finish(&self) {
        let mut slot = Slot {
            guard: self.writer.clone().lock_owned().await,
            lost: self.lost.clone(),
        };
        let last = self.batches.fetch_sub(1, Ordering::AcqRel) == 1;
        let retired = matches!(
            &*slot.guard,
            Some(Idle {
                row: Row::Retired,
                ..
            })
        );
        if last
            && retired
            && let Some(idle) = slot.guard.take()
        {
            *slot.guard = self.clear(idle.writer).await;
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
            let (_, sends) = self.members.next()?;
            self.records = sends.records().iter();
        }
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
    batch.release(progress, &indices(members), |at| match owner {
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
    for (index, sends) in members {
        start += sends.len();
        if at < start {
            return Some(*index);
        }
    }
    None
}

/// The indices of `members`.
fn indices(members: &Members) -> SmallVec<[usize; INLINE]> {
    members.iter().map(|(at, _)| *at).collect()
}
