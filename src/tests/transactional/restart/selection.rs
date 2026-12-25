//! Recovery for each producer of a client: none, an ordinary one, or a
//! transactional one. Every assignment reads its row once. An idle row then
//! costs no reservation and no transaction, and an ordinary partition never
//! creates a row. A decided batch
//! finishes whenever the client has a producer, also after its input left
//! the selection.

use super::super::broker::Broker;
use super::super::dispatch::{Dispatch, EVENT, Setup};
use super::super::fixture::{INDEX, LEDGER};
use super::super::oracle::expect;
use super::super::probes::Decisions;
use super::{Crash, Gated, Mode, VERSION, recover, stop_at};
use crate::consumer::partition::Assignment;
use crate::decision::limits::Limits;
use crate::decision::store::{DecisionStore, DecisionWriter, Pending, Stored};
use crate::test_util::TEST_RUNTIME;
use crate::tracing::init_test_logging;
use color_eyre::eyre::{Result, bail, ensure};
use std::future::pending;
use std::num::NonZeroU16;
use std::sync::atomic::Ordering;

/// The producers of a client.
const MODES: [Mode; 3] = [Mode::NoProducer, Mode::Unselected, Mode::Selected];

/// For each producer, an idle row costs what [`settles`] checks, no reservation
/// and no transaction, also when the client can run two transactions at
/// once. A decided batch stops a client without a producer and keeps
/// its row. A client whose input left the selection finishes the batch, and
/// a selected owner after it finds the idle row.
#[test]
fn recovery_follows_the_producer_of_the_client() -> Result<()> {
    init_test_logging();
    TEST_RUNTIME.block_on(async {
        let name = "tx_restart_modes";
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

        idle_rows(&dispatch, &owner, name).await?;

        let store = Gated {
            mode: Mode::NoProducer,
            ..Gated::over(Decisions::new(Assignment::default()), Limits::DEFAULT)
        };
        store.inner.write(segment, saved.clone()).await?;
        let begins = owner.begins();
        let never = pending::<Result<()>>();
        let case = format!("{name}_none");
        let Err(error) = recover(&dispatch, &owner, &store, &case, VERSION, never).await else {
            bail!("a client without a producer finished a decided batch");
        };
        ensure!(
            format!("{error:#}").contains("Run a client with a producer"),
            "a client without a producer stopped with {error:#}"
        );
        let writes = store.writes.load(Ordering::SeqCst);
        ensure!(
            writes == 0,
            "a client without a producer wrote {writes} times"
        );
        let kept = store.inner.read(segment).await?;
        ensure!(
            kept == Stored::Value(saved),
            "a client without a producer changed the row"
        );
        ensure!(
            owner.begins() == begins,
            "a client without a producer began a transaction"
        );

        let store = Gated {
            mode: Mode::Unselected,
            ..Gated::over(dispatch.decisions.clone(), Limits::DEFAULT)
        };
        let never = pending::<Result<()>>();
        let case = format!("{name}_unselected");
        if recover(&dispatch, &owner, &store, &case, VERSION, never)
            .await?
            .is_some()
        {
            bail!("the unselected recovery stopped");
        }
        let state = expect([&call]);
        let committed = dispatch.fixture.committed(state.keys()).await?;
        ensure!(
            committed == state,
            "the state is {committed:?}, not {state:?}"
        );
        let sent = broker.sent();
        ensure!(
            broker.committed() == sent.get(..1).unwrap_or_default(),
            "a reader does not see the one original record"
        );
        ensure!(
            dispatch.fixture.recorded(EVENT).await?,
            "the event has no dedup record"
        );

        let store = Gated::over(dispatch.decisions.clone(), Limits::DEFAULT);
        settles(&dispatch, &owner, &store, &format!("{name}_reassigned")).await
    })
}

/// Recovers an idle row for each producer of a client that can run two
/// transactions at once. Each row costs what [`settles`] checks, and no
/// reservation.
async fn idle_rows(dispatch: &Dispatch, owner: &Broker, name: &str) -> Result<()> {
    let concurrency = NonZeroU16::MIN.saturating_add(1);
    for mode in MODES {
        let mut store = Gated {
            mode,
            ..Gated::over(Decisions::new(Assignment::default()), Limits::DEFAULT)
        };
        let client = store.producers(owner, concurrency)?;
        store.client = Some(client.clone());
        let case = format!("{name}_idle_{mode:?}").to_lowercase();
        settles(dispatch, owner, &store, &case).await?;
        let reserved = client.reservations();
        ensure!(
            reserved == 0,
            "{case}: an idle row made {reserved} reservations"
        );
    }
    Ok(())
}

/// Recovers the idle row of `store` and checks its cost: one read and no
/// transaction. It also costs one clear when the row exists or the owner can
/// save a decision. The clear replaces a decision that a failed write of the
/// last owner can still make visible.
async fn settles(dispatch: &Dispatch, owner: &Broker, store: &Gated, case: &str) -> Result<()> {
    let begins = owner.begins();
    let absent = store.inner.read(dispatch.segment).await? == Stored::Missing;
    let clears = !absent || store.mode == Mode::Selected;
    let never = pending::<Result<()>>();
    if recover(dispatch, owner, store, case, VERSION, never)
        .await?
        .is_some()
    {
        bail!("{case}: the recovery stopped");
    }
    let (reads, writes) = (
        store.reads.load(Ordering::SeqCst),
        store.writes.load(Ordering::SeqCst),
    );
    ensure!(
        (reads, writes) == (1, usize::from(clears)),
        "{case}: an idle row cost {reads} reads and {writes} writes"
    );
    ensure!(
        owner.begins() == begins,
        "{case}: an idle row began a transaction"
    );
    let (_, pending) =
        DecisionWriter::open(store.inner.clone(), dispatch.segment, store.limits).await?;
    let expected = if clears {
        Pending::Idle
    } else {
        Pending::Absent
    };
    ensure!(pending == expected, "{case}: the row is {pending:?}");
    Ok(())
}
