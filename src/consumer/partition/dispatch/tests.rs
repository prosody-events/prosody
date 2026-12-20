//! The drain check of admission.

use std::sync::Arc;
use std::time::Duration;

use color_eyre::eyre::{OptionExt, Result, ensure};
use futures::{StreamExt, join, pin_mut};
use serde_json::Value;
use tokio::sync::watch;
use tokio::time::{sleep, timeout};
use tracing::Span;
use uuid::Uuid;

use super::{Services, fire};
use crate::Key;
use crate::consumer::middleware::deduplication::MemoryDeduplicationStore;
use crate::consumer::middleware::tests::test_support::{cart, paused};
use crate::consumer::partition::ShutdownPhase;
use crate::error::ErrorCategory;
use crate::loader::MemoryLoader;
use crate::otel::SpanRelation;
use crate::state::backend::AdmissionChecks;
use crate::state::fjall::MarkerCheckSet;
use crate::state::fjall::test_db::cold_marker_checks;
use crate::state::manager::{Admission, PartitionStateManager, test_manager};
use crate::state::memory::{MemoryCellStore, MemoryCells};
use crate::state::registry::{CollectionDef, CollectionDefRegistry};
use crate::state::retry::DURABILITY_RETRY_DELAY;
use crate::state::tests::cell_suite::{FailingCellStore, Poison};
use crate::timers::duration::CompactDuration;
use crate::timers::test_support::setup_timer_manager;
use crate::timers::{CompactDateTime, TimerRequest, TimerType};

/// The deadline of one admission or one timer delivery. Time is paused, so a
/// wait that never ends fails at once.
const HANG_GUARD: Duration = Duration::from_secs(30);

/// When the partition drains.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Drain {
    Never,
    BeforeAdmission,
    DuringAdmission,
}

/// Admission abandons the event when the partition drains before it starts
/// or while it waits. A drain before it starts skips admission, so the key
/// stays unchecked. With no drain, the event is fresh.
#[test]
fn admission_abandons_at_a_drain() -> Result<()> {
    paused(async {
        for drain in [Drain::Never, Drain::BeforeAdmission, Drain::DuringAdmission] {
            admit(drain).await?;
        }
        Ok(())
    })
}

/// A `StateRecovery` timer whose admission a drain abandons stays scheduled.
/// Its next delivery runs admission and then commits it.
#[test]
fn a_drain_keeps_a_state_recovery_timer() -> Result<()> {
    paused(async {
        let (manager, _checks) = state()?;
        let (stream, timers, timer_shutdown) = setup_timer_manager().await?;
        pin_mut!(stream);
        let key: Key = Arc::from("key");
        let time = CompactDateTime::now()?.add_duration(CompactDuration::new(1))?;
        let request = TimerRequest::new(key.clone(), time, TimerType::StateRecovery, Span::none());
        timers.schedule(request).await?;
        let pending = timeout(HANG_GUARD, stream.next())
            .await?
            .ok_or_eyre("the timer stream ended")?;

        let shutdown_rx = watch::channel(ShutdownPhase::Draining).1;
        let services = Services {
            shutdown_rx: &shutdown_rx,
            timer_manager: &timers,
            state_manager: &manager,
        };
        let admission = services.admit(key.clone()).await;
        let fired = fire(pending, SpanRelation::default(), admission).await;
        ensure!(fired.is_none(), "a drained timer dispatched");
        let scheduled = timers
            .scheduled_times(&key, TimerType::StateRecovery)
            .await?;
        ensure!(scheduled == [time], "the drained timer left {scheduled:?}");
        timer_shutdown.send_replace(ShutdownPhase::Cancelling);
        Ok(())
    })
}

/// Admits one key while the partition drains at `drain`. The first marker
/// read fails once, so admission waits for its retry.
async fn admit(drain: Drain) -> Result<()> {
    let (manager, checks) = state()?;
    let (_stream, timers, timer_shutdown) = setup_timer_manager().await?;
    let (shutdown, shutdown_rx) = watch::channel(ShutdownPhase::default());
    let services = Services {
        shutdown_rx: &shutdown_rx,
        timer_manager: &timers,
        state_manager: &manager,
    };
    let key: Key = Arc::from("key");

    if drain == Drain::BeforeAdmission {
        shutdown.send_replace(ShutdownPhase::Draining);
    }
    let signal = async {
        if drain == Drain::DuringAdmission {
            sleep(DURABILITY_RETRY_DELAY / 2).await;
            shutdown.send_replace(ShutdownPhase::Draining);
        }
    };
    let both = async { join!(services.admit(key.clone()), signal) };
    let (admission, ()) = timeout(HANG_GUARD, both).await?;

    let expected = match drain {
        Drain::Never => Admission::Fresh,
        Drain::BeforeAdmission | Drain::DuringAdmission => Admission::Abandoned,
    };
    ensure!(admission == expected, "{drain:?}: admission {admission:?}");
    let checked = checks.contains(&key).await?;
    let skipped = drain == Drain::BeforeAdmission;
    ensure!(checked != skipped, "{drain:?}: key checked {checked}");
    timer_shutdown.send_replace(ShutdownPhase::Cancelling);
    Ok(())
}

/// A state manager with one collection and no admission checks. Its first
/// marker read fails with a transient error.
fn state() -> Result<(impl PartitionStateManager, MarkerCheckSet)> {
    let cell =
        FailingCellStore::with_handle(MemoryCellStore::new(MemoryCells::new()), Arc::default());
    cell.set_poison(Some(Poison::Limited(
        Box::new(Poison::MarkerRead(ErrorCategory::Transient)),
        1,
    )));
    let mut registry = CollectionDefRegistry::default();
    registry.register(&cart(), CollectionDef::new(None))?;
    let checks = cold_marker_checks()?;
    let manager = test_manager(
        cell,
        MemoryDeduplicationStore::new(),
        Arc::new(registry),
        Uuid::new_v4(),
        checks.clone(),
        MemoryLoader::<Value>::new(),
    );
    Ok((manager, checks))
}
