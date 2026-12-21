//! The coordinator of one source partition over the broker of the test.

use super::{Broker, Owner};
use crate::SegmentId;
use crate::consumer::middleware::deduplication::DeduplicationStore;
use crate::coordinator::{Coordinator, Destinations, Settings};
use crate::decision::SegmentKey;
use crate::decision::limits::Limits;
use crate::decision::store::{DecisionStore, DecisionWriter, Pending};
use crate::producer::transaction::{Factory, TransactionConfiguration, Transactions};
use crate::state::manager::Recover;
use crate::state::store::CellStore;
use crate::timers::TimerManager;
use crate::timers::duration::CompactDuration;
use crate::timers::store::TriggerStore;
use color_eyre::eyre::{Result, ensure};
use std::convert::Infallible;
use std::future::{Future, ready};
use std::num::NonZeroU16;
use std::sync::Arc;
use std::time::Duration;

/// A client over `broker` with one producer and the capacity of `limits`.
/// Each coordinator of the client shares it.
pub(crate) fn client(broker: &Broker, limits: Limits) -> Result<Arc<Transactions<Broker>>> {
    let config = TransactionConfiguration {
        max_concurrent_transactions: NonZeroU16::MIN,
        timeout: Duration::from_secs(10),
        capacity: limits.queue(),
    };
    Ok(Arc::new(Transactions::new(broker.clone(), config)?))
}

/// The coordinator of the source partition of `segment` on the client
/// `transactions`, which `owner` holds. It sends under `limits`, saves its
/// decisions in `decisions`, and gives recovery `window` seconds from the
/// first send. The segment row must be idle.
pub(crate) async fn coordinator<S: DecisionStore>(
    transactions: Arc<Transactions<Broker>>,
    owner: Owner,
    decisions: S,
    segment: SegmentKey,
    window: u32,
    limits: Limits,
) -> Result<Coordinator<Broker, Owner, S>> {
    let (writer, pending) = DecisionWriter::open(decisions, segment, limits).await?;
    ensure!(pending == Pending::Idle, "the segment row is not idle");
    let settings = Settings {
        destinations: Destinations::new(),
        version: Arc::from("v1"),
        window: CompactDuration::new(window),
        limits,
    };
    Ok(Coordinator::new(
        transactions,
        owner,
        writer,
        segment,
        settings,
    ))
}

/// A coordinator of a test starts over the writer of an idle row, so it has
/// no batch to recover. Production recovers through
/// [`Recovering`](crate::recovery::Recovering).
impl<F, O, S, C, D> Recover<C, D> for Coordinator<F, O, S>
where
    F: Factory,
    O: Send + Sync,
    S: DecisionStore,
    C: CellStore,
    D: DeduplicationStore,
{
    type Error = Infallible;

    fn recover<'a, T: TriggerStore>(
        &'a self,
        _cell: &'a C,
        _segment: SegmentId,
        _dedup: &'a D,
        _timers: &'a TimerManager<T>,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send + 'a {
        ready(Ok(()))
    }
}
