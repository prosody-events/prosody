//! The call limit of the coordinator: the limit that the held work of each
//! call checks.

use super::broker::{Broker, Owner, client, coordinator};
use super::dispatch::TOPIC;
use super::probes::Decisions;
use crate::batch::Weight;
use crate::coordinator::{Coordinator, Transactional};
use crate::decision::SegmentKey;
use crate::decision::limits::{Budget, Limits, TRANSACTION};
use crate::decision::store::DecisionStore;
use crate::test_util::TEST_RUNTIME;
use bytes::Bytes;
use color_eyre::eyre::{Result, ensure};

/// The coordinator reports the call limit of its client. The held work of
/// each call checks this limit, so a smaller report refuses calls that the
/// client allows.
#[test]
fn the_call_limit_is_the_client_limit() -> Result<()> {
    TEST_RUNTIME.block_on(async {
        let limits = Limits::new(Budget {
            records: 2 * TRANSACTION.records,
            bytes: 2 * TRANSACTION.bytes,
        })?;
        let coordinator = build("tx_limit_call", limits).await?;
        let reported = coordinator.call_limit();
        let expected = Weight::from(limits.call());
        ensure!(
            reported == Some(expected),
            "the call limit is {reported:?}, not the client limit {expected:?}"
        );
        Ok(())
    })
}

/// The recovery window of the coordinators, in seconds.
const WINDOW: u32 = 60;

/// A coordinator with `limits` whose decisions go to a new idle row.
async fn build(name: &str, limits: Limits) -> Result<Coordinator<Broker, Owner, Decisions>> {
    let owner = Owner::default();
    let decisions = Decisions::new(owner.clone());
    let segment = SegmentKey::new(TOPIC.into(), 0, name);
    decisions.write(segment, Bytes::new()).await?;
    let broker = Broker::default();
    coordinator(
        client(&broker, limits)?,
        owner,
        decisions,
        segment,
        WINDOW,
        limits,
    )
    .await
}
