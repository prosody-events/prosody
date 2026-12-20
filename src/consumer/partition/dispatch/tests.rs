//! The drain check of admission.

use std::sync::Arc;

use color_eyre::eyre::{Result, ensure};
use futures::join;
use serde_json::Value;
use tokio::sync::watch;
use tokio::time::sleep;
use uuid::Uuid;

use super::Services;
use crate::Key;
use crate::consumer::middleware::deduplication::MemoryDeduplicationStore;
use crate::consumer::middleware::tests::test_support::{cart, paused};
use crate::consumer::partition::ShutdownPhase;
use crate::error::ErrorCategory;
use crate::loader::MemoryLoader;
use crate::state::backend::AdmissionChecks;
use crate::state::fjall::test_db::cold_marker_checks;
use crate::state::manager::{Admission, test_manager};
use crate::state::memory::{MemoryCellStore, MemoryCells};
use crate::state::registry::{CollectionDef, CollectionDefRegistry};
use crate::state::retry::DURABILITY_RETRY_DELAY;
use crate::state::tests::cell_suite::{FailingCellStore, Poison};
use crate::timers::test_support::setup_timer_manager;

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

/// Admits one key while the partition drains at `drain`. The first marker
/// read fails once, so admission waits for its retry.
async fn admit(drain: Drain) -> Result<()> {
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
    let (admission, ()) = join!(services.admit(key.clone()), signal);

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
