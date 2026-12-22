//! Recovery that stops on a row that no batch can explain. A stop makes no
//! change, and the next owner with the expected row finishes the batch.

use super::super::broker::{Broker, Owner};
use super::super::dispatch::{Dispatch, EVENT, Setup};
use super::super::fixture::{INDEX, LEDGER};
use super::super::oracle::expect;
use super::super::probes::Decisions;
use super::{Crash, Gated, VERSION, recover, stop_at, triggers};
use crate::decision::Decision;
use crate::decision::limits::{Budget, Limits, TRANSACTION};
use crate::decision::store::{DecisionStore, Stored};
use crate::test_util::TEST_RUNTIME;
use crate::timers::store::SegmentVersion;
use crate::tracing::init_test_logging;
use bytes::Bytes;
use color_eyre::eyre::{Result, bail, ensure};
use smallvec::smallvec;
use std::future::pending;
use std::sync::atomic::Ordering;

/// A row that no batch can explain stops recovery before any change: a
/// missing row, damaged bytes, an unsupported format, a decision of another
/// dedup version, or a decision over the limits of the client. The row keeps
/// its bytes, and the next owner with the expected row finishes the batch.
#[test]
fn a_recovery_stops_on_evidence_it_cannot_use() -> Result<()> {
    init_test_logging();
    TEST_RUNTIME.block_on(async {
        let name = "tx_restart_stops";
        let broker = Broker::default();
        let setup = Setup {
            gated: &[LEDGER, INDEX],
            ..Setup::new(name, broker.clone())
        };
        let call = setup.call();
        let mut dispatch = Dispatch::start(setup).await?;
        stop_at(&dispatch, Crash::Decided).await?;
        let owner = broker.restarted();
        dispatch.handle.abort();
        drop((&mut dispatch.handle).await);

        let segment = dispatch.segment;
        let Stored::Value(saved) = dispatch.decisions.read(segment).await? else {
            bail!("the first owner saved no decision");
        };
        stops(&dispatch, &owner, &saved).await?;

        let store = Gated::over(dispatch.decisions.clone(), Limits::DEFAULT);
        let never = pending::<Result<()>>();
        recover(
            &dispatch,
            &owner,
            &store,
            &format!("{name}_last"),
            VERSION,
            never,
        )
        .await?;
        let state = expect([&call]);
        let committed = dispatch.fixture.committed(state.keys()).await?;
        ensure!(
            committed == state,
            "the committed state is {committed:?}, not {state:?}"
        );
        ensure!(
            dispatch.fixture.recorded(EVENT).await?,
            "the event has no dedup record"
        );
        Ok(())
    })
}

/// Recovers `saved`, the decision of `dispatch`, from rows that no batch can
/// explain, and checks that each recovery stops without a write.
async fn stops(dispatch: &Dispatch, owner: &Broker, saved: &Bytes) -> Result<()> {
    let segment = dispatch.segment;
    let mut unsupported = saved.to_vec();
    if let Some(format) = unsupported.first_mut() {
        *format = 99;
    }
    let rows: [(&str, Option<Bytes>, &str, &str); 6] = [
        ("missing", None, VERSION, "the segment row is missing"),
        (
            "truncated",
            Some(saved.slice(..saved.len() / 2)),
            VERSION,
            "the batch decision ends inside a field",
        ),
        (
            "unsupported",
            Some(unsupported.into()),
            VERSION,
            "the batch decision has format 99",
        ),
        (
            "trailing",
            Some([&saved[..], &[0]].concat().into()),
            VERSION,
            "the batch decision has 1 bytes after its last field",
        ),
        (
            "version",
            Some(saved.clone()),
            "v2",
            "the decided batch uses dedup version v1",
        ),
        (
            "limits",
            Some(wider(saved)?),
            VERSION,
            "Raise max_transactional_sends_per_call to at least 2100",
        ),
    ];
    for (case, row, version, reason) in rows {
        // On V6 a missing row is lost evidence, never a new segment.
        let store = Gated {
            triggers: triggers(SegmentVersion::V6),
            ..Gated::over(Decisions::new(Owner::default()), Limits::DEFAULT)
        };
        if let Some(row) = &row {
            store.inner.write(segment, row.clone()).await?;
        }
        let never = pending::<Result<()>>();
        let name = format!("tx_restart_stops_{case}");
        let Err(error) = recover(dispatch, owner, &store, &name, version, never).await else {
            bail!("{case}: the recovery did not stop");
        };
        ensure!(
            format!("{error:#}").contains(reason),
            "{case}: the recovery stopped with {error:#}, not {reason}"
        );
        let writes = store.writes.load(Ordering::SeqCst);
        ensure!(
            writes == 0,
            "{case}: the stopped recovery wrote the row {writes} times"
        );
        let kept = store.inner.read(segment).await?;
        let row = row.map_or(Stored::Missing, Stored::Value);
        ensure!(kept == row, "{case}: the stopped recovery changed the row");
    }
    Ok(())
}

/// `saved` with 2,100 copies of its first output, which take more than
/// 64 KiB. Only a client whose call
/// limit allows 10,000 records writes it. The default limits reject it.
fn wider(saved: &Bytes) -> Result<Bytes> {
    let large = Limits::new(Budget {
        records: 10_000,
        bytes: TRANSACTION.bytes,
    })?;
    let decision = Decision::decode(saved.clone(), Limits::DEFAULT)?;
    let mut runs = decision.runs().to_vec();
    let Some(run) = runs.first_mut() else {
        bail!("the decision has no run");
    };
    let Some(&output) = run.outputs.first() else {
        bail!("the first run has no output");
    };
    run.outputs = smallvec![output; 2_100];
    let wide = Decision::new(
        decision.batch(),
        decision.version().clone(),
        decision.deadline(),
        runs.into(),
        large,
    )?;
    Ok(wide.encode())
}
