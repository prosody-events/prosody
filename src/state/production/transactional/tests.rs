//! The choice of how each partition of a client sends.

use super::sending;
use crate::Topic;
use crate::decision::limits::Limits;
use crate::producer::transaction::{TransactionConfiguration, Transactions};
use crate::recovery::Sending;
use crate::tests::transactional::broker::Broker;
use color_eyre::eyre::Result;
use quickcheck::TestResult;
use quickcheck_macros::quickcheck;
use std::num::NonZeroU16;
use std::sync::Arc;
use std::time::Duration;
use tokio::runtime::Builder;

/// The topics that a case draws from.
const TOPICS: [&str; 4] = ["a", "b", "c", "d"];

/// A client without producers never sends and never checks out a producer.
/// A client with producers sends transactionally only from a selected
/// topic, and every partition shares its one pool. An unselected partition
/// keeps the pool only to finish a decided batch of an earlier owner.
///
/// Falsify: give an unselected topic `Selected`, or give each partition its
/// own pool.
#[quickcheck]
fn prop_selection_decides_only_new_sends(
    producer: bool,
    selected: Vec<u8>,
    topic: u8,
) -> Result<TestResult> {
    let pick = |index: u8| Topic::from(TOPICS[usize::from(index) % TOPICS.len()]);
    let selected: Vec<Topic> = selected.into_iter().map(pick).collect();
    let topic = pick(topic);
    let config = TransactionConfiguration {
        max_concurrent_transactions: NonZeroU16::MIN,
        timeout: Duration::from_secs(10),
        capacity: Limits::DEFAULT.queue(),
    };
    // The pool starts its idle release task on the current runtime.
    let runtime = Builder::new_current_thread().enable_time().build()?;
    let _runtime = runtime.enter();
    let shared = Arc::new(Transactions::new(Broker::default(), config)?);
    let transactions = producer.then_some(&shared);

    let chosen = sending(transactions, &selected, topic);
    let is_selected = selected.contains(&topic);
    let result = match (&chosen, producer, is_selected) {
        (Sending::NoProducer, false, _) => TestResult::passed(),
        (Sending::Selected(pool), true, true) | (Sending::Unselected(pool), true, false)
            if Arc::ptr_eq(pool, &shared) =>
        {
            TestResult::passed()
        }
        (Sending::NoProducer, ..) => TestResult::error(format!("{topic:?} got NoProducer")),
        (Sending::Selected(_), ..) => TestResult::error(format!(
            "{topic:?} got Selected with producer {producer} and selection {selected:?}"
        )),
        (Sending::Unselected(_), ..) => TestResult::error(format!(
            "{topic:?} got Unselected with producer {producer} and selection {selected:?}"
        )),
    };
    Ok(result)
}
