//! How a member joins a batch.
//!
//! A partition keeps at most one open batch. A member checks its call alone,
//! reserves capacity for its records, and then asks admission where it
//! goes. It joins the open batch, starts the next batch, or runs alone. The
//! open batch never waits to fill: it closes when its lease arrives.

use super::Inner;
use super::batch::{Batch, Entry, Link};
use super::error::PartitionError;
use crate::batch::{Admission, Sends, Size, admit};
use crate::decision::Decision;
use crate::decision::store::DecisionStore;
use crate::producer::transaction::{CapacityError, Factory, Ownership, Reservation};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use tokio::spawn;
use tracing::error;

/// The batch that later members of the partition can join, with the size
/// that admission checks a joining run against.
pub(super) struct Open {
    pub(super) batch: Arc<Batch>,
    size: Size,
}

impl<F, O, S> Inner<F, O, S>
where
    F: Factory,
    O: Ownership + 'static,
    S: DecisionStore,
{
    /// Joins a batch with `sends`, whose run takes `planned` bytes before its
    /// outputs, and waits until the batch delivered them. Returns `None`
    /// when another member's failure released this member: it then joins a
    /// later batch with the same sends.
    ///
    /// A stopped partition, a decision over a limit, and an unsafe
    /// destination fail before any capacity is reserved. Capacity is
    /// reserved before the member joins, so no lease waits for it.
    ///
    /// # Errors
    ///
    /// Returns the failure of the checks, of the reservation, or of the batch
    /// for this member.
    pub(super) async fn join(
        self: &Arc<Self>,
        sends: &Arc<Sends>,
        planned: usize,
    ) -> Result<Option<Link>, PartitionError> {
        if self.stopped() {
            return Err(PartitionError::Stopped);
        }
        let records = sends.records();
        let destinations = self.destinations(records, planned).await?;
        let reservation = self.transactions.reserve(records).await;
        let reservation = reservation.inspect_err(|error| {
            if matches!(error, CapacityError::Exceeded) {
                error!(
                    segment = ?self.segment,
                    %error,
                    "A transactional send reached its prepare with more records than the client \
                     capacity holds. Each send checks the call limit, which the capacity holds, \
                     so this is a defect. Prosody abandons the event. Report this defect."
                );
            }
        })?;

        let version = &self.settings.version;
        let decision = Decision::planned_len(version, &destinations, planned, records.len());
        let topics = destinations.iter().map(|destination| destination.name);
        let size = Size::run(reservation.budget(), decision, topics.collect());
        let link = self.place(sends, reservation, size)?;
        #[cfg(test)]
        self.placed.send_modify(|placed| *placed += 1);
        match link.sent().await {
            Ok(()) => Ok(Some(link)),
            Err(None) => Ok(None),
            Err(Some(error)) => Err(PartitionError::Shared(error)),
        }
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
                    let entry = Entry::new(sends.clone(), Some(reservation));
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
        let (batch, progress) = Batch::new(Entry::new(sends.clone(), None));
        *open = size.map(|size| Open {
            batch: batch.clone(),
            size,
        });
        self.batches.fetch_add(1, Ordering::AcqRel);
        spawn(self.clone().run(batch.clone(), progress, reservation));
        Link::new(batch, 0)
    }
}
