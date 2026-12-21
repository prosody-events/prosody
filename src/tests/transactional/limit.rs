//! The call limit of the coordinator: the limit that the held work of each
//! call checks, and the record check of one call at its prepare.

use super::broker::{Broker, Owner, coordinator};
use super::dispatch::TOPIC;
use super::probes::Decisions;
use crate::batch::{Canceller, Record, Sends, Weight};
use crate::coordinator::{Coordinator, Transactional};
use crate::decision::limits::{Budget, Limits, TRANSACTION};
use crate::decision::store::DecisionStore;
use crate::decision::{InvalidDecision, OverLimit, SegmentKey};
use crate::error::{ClassifyError, ErrorCategory};
use crate::test_util::TEST_RUNTIME;
use bytes::Bytes;
use color_eyre::eyre::{Result, bail, ensure};
use uuid::Uuid;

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

/// One call with one record more than the call limit fails its prepare with
/// the record check of its decision. The failure is `Transient`, because a
/// larger limit lets the same call pass.
#[test]
fn a_call_over_the_limit_fails_its_prepare() -> Result<()> {
    TEST_RUNTIME.block_on(async {
        let limits = Limits::DEFAULT;
        let coordinator = build("tx_limit_prepare", limits).await?;
        let (count, limit) = (limits.call().records + 1, limits.call().records);
        let mut sends = Sends::default();
        for at in 0..count {
            let key = at.to_string();
            sends.push(Record::new(TOPIC.into(), &key, None, Uuid::nil().into()));
        }

        let canceller = Canceller::default();
        let Ok(prepare) = coordinator.prepare(sends, canceller.signal()) else {
            bail!("the coordinator did not take the sends");
        };
        let Err(error) = prepare.await else {
            bail!("the prepare of {count} records succeeded");
        };
        let expected = InvalidDecision::from(OverLimit {
            needed: count,
            limit,
        });
        ensure!(
            error.to_string() == expected.to_string()
                && error.classify_error() == ErrorCategory::Transient,
            "the prepare of {count} records failed with {error}, not {expected}"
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
    coordinator(&broker, owner, decisions, segment, TOPIC, WINDOW, limits).await
}
