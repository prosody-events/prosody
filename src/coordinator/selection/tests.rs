//! Only a selected partition sends transactionally, and only a segment with
//! a `pending_sends` row recovers.

use crate::batch::{CancelSignal, Sends};
use crate::consumer::middleware::deduplication::DeduplicationStore;
use crate::consumer::middleware::deduplication::memory::MemoryDeduplicationStore;
use crate::consumer::partition::{Assignment, ShutdownPhase};
use crate::coordinator::{Completes, Decide, Selection, SessionStage, Start, Transactional};
use crate::decision::SegmentKey;
use crate::decision::store::{DecisionStore, MemoryDecisionStore};
use crate::state::manager::Recover;
use crate::state::memory::{MemoryCellStore, MemoryCells};
use crate::state::session::sealed::{MarkerIdentity, Persisted, StateLifecycle};
use crate::state::store::CellStore;
use crate::telemetry::Telemetry;
use crate::test_util::TEST_RUNTIME;
use crate::timers::TimerManager;
use crate::timers::store::memory::memory_store;
use crate::timers::store::{SegmentVersion, TriggerStore};
use crate::timers::test_support::{setup_timer_manager_with_store, test_segment};
use crate::{SegmentId, Topic};
use bytes::Bytes;
use color_eyre::eyre::{Result, ensure, eyre};
use quickcheck_macros::quickcheck;
use std::convert::Infallible;
use std::future::{Future, Pending, pending, ready};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::sync::watch;

/// A partition coordinator that reports a fixed selection and never sends.
#[derive(Clone, Copy)]
struct Fixed(bool);

/// A partition coordinator that counts its recoveries.
#[derive(Clone, Default)]
struct Counted(Arc<AtomicUsize>);

impl<C: CellStore, D: DeduplicationStore> Recover<C, D> for Counted {
    type Error = Infallible;

    fn recover<'a, T: TriggerStore>(
        &'a self,
        _cell: &'a C,
        _segment: SegmentId,
        _dedup: &'a D,
        _timers: &'a TimerManager<T>,
    ) -> impl Future<Output = Result<(), Infallible>> + Send + 'a {
        self.0.fetch_add(1, Ordering::SeqCst);
        ready(Ok(()))
    }
}

impl Transactional for Fixed {
    type Committed = Infallible;
    type Decided = Infallible;
    type Error = Infallible;
    type Prepared = Infallible;

    fn selected(&self) -> bool {
        self.0
    }

    fn prepare<'a>(
        &'a self,
        sends: Sends,
        _cancel: CancelSignal<'a>,
    ) -> Result<impl Future<Output = Result<Infallible, Infallible>> + Send + 'a, Sends> {
        Err::<Pending<_>, _>(sends)
    }

    fn abort(&self, _prepared: Infallible) -> impl Future<Output = ()> + Send + '_ {
        pending()
    }

    fn decide<'a, L>(
        &'a self,
        _prepared: Infallible,
        _session: &'a L,
        _stage: SessionStage<L>,
        _completes: Completes<'a>,
    ) -> impl Future<Output = Decide<Infallible, L>> + Send + 'a
    where
        L: StateLifecycle + MarkerIdentity,
    {
        pending()
    }

    fn commit<'a>(
        &'a self,
        _decided: Infallible,
        _promoted: &'a Persisted,
    ) -> impl Future<Output = Option<Infallible>> + Send + 'a {
        pending()
    }

    fn retire(&self, _committed: Infallible) -> impl Future<Output = ()> + Send + '_ {
        pending()
    }
}

/// A partition sends transactionally exactly when it is selected and its
/// coordinator is selected. A draining partition never sends.
///
/// Falsify: report a draining partition as selected.
#[quickcheck]
fn prop_only_a_selected_partition_sends(state: u8, inner: bool) -> bool {
    let (partition, expected) = match state % 3 {
        0 => (Selection::<Fixed, ()>::Off, false),
        1 => (Selection::Draining(Fixed(inner)), false),
        _ => (Selection::Selected(Fixed(inner), ()), inner),
    };
    partition.selected() == expected
}

/// One recovery of a partition in each state, over a segment at V5 or V6,
/// whose `pending_sends` row is missing, idle, or decided.
///
/// A selected segment below V6 writes an idle row and rises to V6. No other
/// recovery writes the row or the version, so a decision stays. The inner
/// recovery runs exactly when the segment then has a row: a removed input
/// at V6 finishes its batch, and a removed input below V6 does nothing.
///
/// Falsify: start a selected segment at V6 too, or recover a draining
/// segment below V6.
#[quickcheck]
fn prop_only_a_segment_with_a_row_recovers(state: u8, v6: bool, row: u8) -> Result<()> {
    TEST_RUNTIME.block_on(recover_once(state % 3, v6, row % 3))
}

async fn recover_once(state: u8, v6: bool, row: u8) -> Result<()> {
    let before = if v6 { SegmentVersion::V6 } else { SegmentVersion::V5 };
    let mut segment = test_segment("selection", 300_u32);
    segment.version = before;
    let triggers = memory_store(segment);
    triggers.insert_segment().await?;
    let (_stream, timers, _shutdown) =
        setup_timer_manager_with_store(triggers.clone(), ShutdownPhase::Running, &Telemetry::new())
            .await?;

    let decisions = MemoryDecisionStore::default();
    let key = SegmentKey::new(Topic::from("selection"), 0, "group");
    let saved = match row {
        0 => None,
        1 => Some(Bytes::new()),
        _ => Some(Bytes::from_static(b"decided")),
    };
    if let Some(bytes) = &saved {
        decisions.write(key, bytes.clone()).await?;
    }

    let (_phase, phase) = watch::channel(ShutdownPhase::Running);
    let start = Start {
        triggers: triggers.clone(),
        decisions: decisions.clone(),
        segment: key,
        owner: Assignment::new(phase),
    };
    let inner = Counted::default();
    let partition = match state {
        0 => Selection::Off,
        1 => Selection::Draining(inner.clone()),
        _ => Selection::Selected(inner.clone(), start),
    };
    let cell = MemoryCellStore::new(MemoryCells::new());
    let dedup = MemoryDeduplicationStore::new();
    let recovered = partition.recover(&cell, SegmentId::nil(), &dedup, &timers).await;
    recovered.map_err(|error| eyre!("{error}"))?;

    let starts = state == 2 && !v6;
    let after = (triggers.get_segment().await?)
        .ok_or_else(|| eyre!("the segment is gone"))?
        .version();
    let expected = if starts { SegmentVersion::V6 } else { before };
    ensure!(after == expected, "the segment is at {after:?}, not {expected:?}");

    let row_after = decisions.read(key).await?;
    let expected = if starts { Some(Bytes::new()) } else { saved };
    ensure!(row_after == expected, "the row is {row_after:?}, not {expected:?}");

    let recoveries = inner.0.load(Ordering::SeqCst);
    let pending = state == 2 || (state == 1 && v6);
    ensure!(
        recoveries == usize::from(pending),
        "state {state} at {before:?} recovered {recoveries} times"
    );
    Ok(())
}
