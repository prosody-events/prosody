//! The coordinator of one source partition over the broker of the test.

use super::{Broker, Owner};
use crate::coordinator::{Coordinator, Settings};
use crate::decision::limits::Limits;
use crate::decision::store::{DecisionStore, DecisionWriter, Pending};
use crate::decision::{Destination, SegmentKey, TopicId};
use crate::producer::transaction::{TransactionConfiguration, Transactions};
use crate::timers::duration::CompactDuration;
use color_eyre::eyre::{Result, ensure};
use std::num::NonZeroU16;
use std::sync::Arc;
use std::time::Duration;
use uuid::Uuid;

/// The coordinator of the source partition of `segment` over `broker`, which
/// `owner` holds. It sends only to `topic` under `limits`, saves its
/// decisions in `decisions`, and gives recovery `window` seconds from the
/// first send. The segment row must be idle.
pub(crate) async fn coordinator<S: DecisionStore>(
    broker: &Broker,
    owner: Owner,
    decisions: S,
    segment: SegmentKey,
    topic: &str,
    window: u32,
    limits: Limits,
) -> Result<Coordinator<Broker, Owner, S>> {
    let config = TransactionConfiguration {
        max_concurrent_transactions: NonZeroU16::MIN,
        timeout: Duration::from_secs(10),
        capacity: limits.queue(),
    };
    let transactions = Arc::new(Transactions::new(broker.clone(), config)?);
    let destination = Destination {
        name: topic.into(),
        id: TopicId::from(Uuid::new_v4()),
    };
    let (writer, pending) = DecisionWriter::open(decisions, segment, limits).await?;
    ensure!(pending == Pending::Idle, "the segment row is not idle");
    let settings = Settings {
        destinations: Arc::from([destination]),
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
