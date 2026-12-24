//! The recovery of a partition before its first admission.

use crate::SegmentId;
use crate::consumer::middleware::deduplication::DeduplicationStore;
use crate::consumer::partition::Stop;
use crate::state::store::CellStore;
use crate::timers::TimerManager;
use crate::timers::store::TriggerStore;
use std::convert::Infallible;
use std::error::Error;
use std::future::{Future, ready};

/// Finishes the transactional batch that an earlier owner of a source
/// partition decided and did not finish. `C` is the cell store and `D` the
/// message dedup store of the partition.
///
/// The partition runs it after its timer manager starts and before the first
/// admission, and no event dispatches until it returns. The partition runs it
/// again before each later admission. A later run takes no I/O. It fails when
/// a batch of this assignment gave up and stopped the partition.
pub trait Recover<C: CellStore, D: DeduplicationStore>: Send + Sync {
    /// The coordinator signals the event stream even if no new input arrives.
    fn stop(&self) -> Option<&Stop> {
        None
    }

    /// The error that stops the partition.
    type Error: Error + Send + Sync + 'static;

    /// Finishes the pending batch of the partition of `segment`, if any, with
    /// its keyed state and its timers. The implementer holds the collection
    /// registry of the consumer.
    ///
    /// # Errors
    ///
    /// Returns [`Self::Error`] when the batch cannot finish. The decision then
    /// stays for the next owner, and the partition must process no events.
    fn recover<'a, T: TriggerStore>(
        &'a self,
        cell: &'a C,
        segment: SegmentId,
        dedup: &'a D,
        timers: &'a TimerManager<T>,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send + 'a;
}

/// A partition that never sends transactionally has no pending batch.
impl<C: CellStore, D: DeduplicationStore> Recover<C, D> for () {
    type Error = Infallible;

    fn recover<'a, T: TriggerStore>(
        &'a self,
        _cell: &'a C,
        _segment: SegmentId,
        _dedup: &'a D,
        _timers: &'a TimerManager<T>,
    ) -> impl Future<Output = Result<(), Infallible>> + Send + 'a {
        ready(Ok(()))
    }
}
