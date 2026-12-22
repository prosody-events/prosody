//! Recovery confirms a decision row before the upgrade to V7.

use super::super::broker::{Broker, Owner};
use super::super::dispatch::{Dispatch, Setup};
use super::super::fixture::{INDEX, LEDGER};
use super::super::probes::Decisions;
use super::{Crash, Gated, Mode, VERSION, recover, stop_at};
use crate::decision::limits::Limits;
use crate::decision::store::{DecisionStore, DecisionWriter, Pending, Stored};
use crate::error::RetryAlert;
use crate::test_util::TEST_RUNTIME;
use crate::timers::store::{SegmentVersion, TriggerStore};
use crate::tracing::init_test_logging;
use bytes::Bytes;
use color_eyre::eyre::{Result, bail, ensure, eyre};
use std::future::pending;
use std::sync::atomic::Ordering;

/// The row of a segment at its assignment.
#[derive(Clone, Copy, Debug)]
enum Row {
    Missing,
    Idle,
    Decided,
}

/// Each assignment reads its row once. Recovery creates a missing row
/// only before V6. Otherwise it must stop without a version change.
/// A client without a producer must preserve a decision.
#[test]
fn recovery_upgrades_the_segment_in_its_read() -> Result<()> {
    init_test_logging();
    TEST_RUNTIME.block_on(async {
        let name = "tx_restart_upgrade";
        let broker = Broker::default();
        let setup = Setup {
            gated: &[LEDGER, INDEX],
            ..Setup::new(name, broker.clone())
        };
        let mut dispatch = Dispatch::start(setup).await?;
        stop_at(&dispatch, Crash::Decided).await?;
        let owner = broker.restarted();
        dispatch.handle.abort();
        drop((&mut dispatch.handle).await);
        let Stored::Value(saved) = dispatch.decisions.read(dispatch.segment).await? else {
            bail!("the first owner saved no decision");
        };

        let versions = [
            None,
            Some(SegmentVersion::V4),
            Some(SegmentVersion::V5),
            Some(SegmentVersion::V6),
            Some(SegmentVersion::V7),
        ];
        for version in versions {
            let start = version.map_or(0, i8::from);
            for row in [Row::Missing, Row::Idle, Row::Decided] {
                for mode in [Mode::NoProducer, Mode::Unselected, Mode::Selected] {
                    let case = format!("{name}_{start}_{row:?}_{mode:?}").to_lowercase();
                    upgrade(&dispatch, &owner, &saved, version, row, mode, &case)
                        .await
                        .map_err(|error| eyre!("{case}: {error:#}"))?;
                }
            }
        }
        Ok(())
    })
}

/// Recovers `row` on a segment of `version` with a client of `mode`, and
/// checks the row, the writes and the segment version after it.
async fn upgrade(
    dispatch: &Dispatch,
    owner: &Broker,
    saved: &Bytes,
    version: Option<SegmentVersion>,
    row: Row,
    mode: Mode,
    case: &str,
) -> Result<()> {
    let segment = dispatch.segment;
    let store = Gated {
        mode,
        ..Gated::over(Decisions::new(Owner::default()), Limits::DEFAULT)
    };
    if let Some(version) = version {
        store.triggers.insert_segment().await?;
        store.triggers.update_segment_version(version).await?;
    }

    match row {
        Row::Missing => {}
        Row::Idle => {
            let alert = RetryAlert::default();
            DecisionWriter::initialize(
                store.inner.clone(),
                segment,
                Limits::DEFAULT,
                &alert,
                || false,
            )
            .await?;
        }
        Row::Decided => store.inner.write(segment, saved.clone()).await?,
    }
    let before = store.inner.read(segment).await?;

    let never = pending::<Result<()>>();
    let recovered = recover(dispatch, owner, &store, case, VERSION, never).await;
    let stops = match (version, row, mode) {
        (Some(SegmentVersion::V6 | SegmentVersion::V7), Row::Missing, _) => {
            Some("the segment row is missing")
        }
        (_, Row::Decided, Mode::NoProducer) => Some("Run a client with a producer"),
        _ => None,
    };
    let reads = store.reads.load(Ordering::SeqCst);
    ensure!(reads == 1, "the assignment read the row {reads} times");
    let writes = store.writes.load(Ordering::SeqCst);
    let after = store.inner.read(segment).await?;
    let stored = store.triggers.get_segment().await?;
    let raised = stored.map(|stored| stored.version());
    match (stops, recovered) {
        (Some(reason), Err(error)) => {
            ensure!(
                format!("{error:#}").contains(reason),
                "the recovery stopped with {error:#}, not {reason}"
            );
            ensure!(writes == 0, "the stopped recovery wrote {writes} times");
            ensure!(after == before, "the stopped recovery changed the row");
        }
        (Some(reason), Ok(_)) => bail!("the recovery did not stop with {reason}"),
        (None, Err(error)) => bail!("the recovery stopped with {error:#}"),
        (None, Ok(_)) => {
            let (_, pending) = DecisionWriter::open(store.inner.clone(), segment, Limits::DEFAULT)
                .await
                .map_err(|error| eyre!("the row after recovery: {error}"))?;
            ensure!(
                pending == Pending::Idle,
                "the row after recovery is not idle"
            );
            let expected = usize::from(matches!(row, Row::Missing));
            if !matches!(row, Row::Decided) {
                ensure!(
                    writes == expected,
                    "the recovery wrote {writes} times, not {expected}"
                );
            }
        }
    }
    let expected = match (version, row) {
        (Some(SegmentVersion::V6), Row::Missing) => Some(SegmentVersion::V6),
        _ => Some(SegmentVersion::V7),
    };
    ensure!(
        raised == expected,
        "the segment has version {raised:?}, not {expected:?}"
    );
    Ok(())
}
