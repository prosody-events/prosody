//! How a member joins a batch.
//!
//! A partition keeps at most one open batch. A member checks its call alone,
//! reserves capacity for its records, and then asks admission where it
//! goes. It joins the open batch, starts the next batch, or runs alone. The
//! open batch never waits to fill: it closes when its lease arrives.

use super::batch::{Batch, Entry, Link};
use super::error::PartitionError;
use super::{Inner, Plan, Prepared};
use crate::batch::{Admission, Sends, Size, admit};
use crate::decision::Decision;
use crate::decision::store::DecisionStore;
use crate::producer::transaction::{CapacityError, Factory, Ownership, Reservation};
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use tokio::{select, spawn};
use tracing::error;

/// The size of a run before its outputs. Only a single call may exceed
/// the grouping targets. A commit excludes the current call from its IDs.
#[derive(Clone, Copy)]
pub(super) enum Planned {
    Single(usize),
    Combined(usize),
}

/// The batch that later members of the partition can join, with the size
/// that admission checks a joining run against.
pub(super) struct Open {
    pub(super) batch: Arc<Batch>,
    size: Size,
}

impl Planned {
    pub(super) fn new(plan: Plan, bytes: usize) -> Self {
        match plan {
            Plan::Attempt { later: 0 } | Plan::Commit { calls: 0 } => Self::Single(bytes),
            _ => Self::Combined(bytes),
        }
    }

    pub(super) fn bytes(self) -> usize {
        match self {
            Self::Single(bytes) | Self::Combined(bytes) => bytes,
        }
    }
}

impl<F, O, S> Inner<F, O, S>
where
    F: Factory,
    O: Ownership + 'static,
    S: DecisionStore,
{
    /// Join another batch if a peer fails before delivery. After placement,
    /// keep the link through cancellation so a retry waits for the abort.
    pub(super) async fn join_until_sent(
        self: &Arc<Self>,
        sends: Arc<Sends>,
        planned: Planned,
        cancel: impl Future<Output = ()>,
    ) -> Result<Prepared, PartitionError> {
        let mut cancel = pin!(cancel);
        loop {
            let link = select! {
                biased;
                () = &mut cancel => return Err(PartitionError::Cancelled),
                link = self.join(&sends, planned) => link?,
            };
            let delivery = async {
                #[cfg(test)]
                self.probe.joined(&sends).await;
                link.sent().await
            };
            let delivered = select! {
                biased;
                () = &mut cancel => {
                    link.abort(sends).await;
                    return Err(PartitionError::Cancelled);
                }
                sent = delivery => sent?,
            };
            if delivered {
                return Ok(Prepared {
                    link,
                    sends,
                    planned,
                });
            }
        }
    }

    /// A stopped partition, a decision over a limit, and an unsafe
    /// destination fail before any capacity is reserved. Capacity is
    /// reserved before the member joins, so no lease waits for it.
    ///
    /// # Errors
    ///
    /// Returns an error if a check, reservation or admission fails.
    async fn join(
        self: &Arc<Self>,
        sends: &Arc<Sends>,
        planned: Planned,
    ) -> Result<Link, PartitionError> {
        let records = sends.records();
        let destinations = self.destinations(records, planned)?;
        let reservation = select! {
            biased;
            () = self.owner.revoked() => return Err(self.ended()),
            reservation = self.transactions.reserve(records) => reservation,
        };
        let reservation = reservation.map_err(|error| match error {
            CapacityError::Closed(_) => {
                (self.owner.released()).map_or_else(|| error.into(), PartitionError::Released)
            }
            CapacityError::Exceeded => {
                error!(
                    segment = ?self.segment,
                    %error,
                    "A transactional send reached its prepare with more records than the client \
                     capacity holds. Each send checks the call limit, which the capacity holds, \
                     so this is a defect. Prosody abandons the event. Report this defect."
                );
                error.into()
            }
        })?;

        let version = &self.settings.version;
        let decision =
            Decision::planned_len(version, &destinations, planned.bytes(), records.len());
        let topics = destinations.iter().map(|destination| destination.name);
        let size = Size::run(reservation.budget(), decision, topics.collect());
        self.place(sends, reservation, size)
    }

    /// Places the member with `sends`, `reservation` and `size` in a batch.
    fn place(
        self: &Arc<Self>,
        sends: &Arc<Sends>,
        reservation: Reservation,
        size: Size,
    ) -> Result<Link, PartitionError> {
        let empty = Size::empty();
        let mut open = self.open.lock();
        let batch = open.as_ref().map_or(&empty, |open| &open.size);
        match admit(self.settings.limits, batch, size) {
            Admission::Reject(error) => Err(PartitionError::Refused(error)),
            Admission::Join(run) => match open.as_mut() {
                Some(open) => {
                    open.size.add(&run);
                    let entry = Entry::new(sends, reservation);
                    let index = open.batch.add(entry);
                    Ok(Link::new(open.batch.clone(), index))
                }
                None => Ok(self.start(&mut open, sends, reservation, Some(run.into_size()))),
            },
            // The open batch closes, and the run starts the next batch.
            Admission::Queue(run) => {
                Ok(self.start(&mut open, sends, reservation, Some(run.into_size())))
            }
            // The open batch closes, and the run runs alone.
            Admission::Alone(_) => Ok(self.start(&mut open, sends, reservation, None)),
        }
    }

    /// Starts a batch whose first member holds `sends` and `reservation`,
    /// and spawns its task. The batch becomes the open batch with `size`,
    /// or takes no other member without a size.
    fn start(
        self: &Arc<Self>,
        open: &mut Option<Open>,
        sends: &Arc<Sends>,
        reservation: Reservation,
        size: Option<Size>,
    ) -> Link {
        let checkout = reservation.for_checkout();
        let (batch, progress) = Batch::new(Entry::new(sends, reservation));
        *open = size.map(|size| Open {
            batch: batch.clone(),
            size,
        });
        self.batches.fetch_add(1, Ordering::AcqRel);
        spawn(self.clone().run(batch.clone(), progress, checkout));
        Link::new(batch, 0)
    }
}
