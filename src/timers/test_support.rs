//! Shared scaffolding for timer tests: segment/trigger factories and the
//! in-memory [`TimerManager`] harness used across the timer test modules.

use crate::Key;
use crate::Topic;
use crate::consumer::partition::ShutdownPhase;
use crate::heartbeat::HeartbeatRegistry;
use crate::telemetry::Telemetry;
use crate::timers::active::Listed;
use crate::timers::datetime::CompactDateTime;
use crate::timers::duration::CompactDuration;
pub(crate) use crate::timers::scheduler::tests::support::retirement_trace;
use crate::timers::slab::Slab;
use crate::timers::store::adapter::TableAdapter;
use crate::timers::store::memory::{InMemoryTriggerStore, memory_store};
use crate::timers::store::{Segment, SegmentVersion, TriggerStore};
use crate::timers::{
    PendingTimer, TimerManager, TimerManagerConfig, TimerSemaphores, TimerType, Trigger,
};
use color_eyre::eyre::{Result, eyre};
use futures::Stream;
use std::array::from_fn;
use std::sync::Arc;
use strum::VariantArray;
use tokio::sync::{Semaphore, watch};
use tracing::Span;
use uuid::Uuid;

const TEST_TIMER_SEMAPHORE_SIZE: usize = 64;

/// What memory holds for one timer, as timer tests model it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Memory {
    /// An attempt waits to fire, and no delivery runs.
    Waits,
    /// A delivery runs. `again` tells whether an attempt also waits.
    Firing { again: bool },
    /// An entry that fires nothing, such as an aborted delivery.
    Kept,
}

/// A step that the owner of one timer takes, as timer tests model it.
#[derive(Clone, Copy, Debug, VariantArray)]
pub(crate) enum Step {
    Schedule,
    Unschedule,
    /// Starts the delivery of the attempt that waits.
    Fire,
    Commit,
    Abort,
}

impl Memory {
    /// How the scheduler lists the timer.
    pub(crate) fn listed(self) -> Option<Listed> {
        match self {
            Self::Waits => Some(Listed::Waits),
            Self::Firing { again } => Some(Listed::Firing { again }),
            Self::Kept => None,
        }
    }
}

/// What memory holds for a timer after `step`. A fire needs a waiting
/// attempt, and a commit needs a delivery.
pub(crate) fn after(memory: Option<Memory>, step: Step) -> Option<Memory> {
    use Memory::{Firing, Kept, Waits};

    match (step, memory) {
        // A delivery keeps its row. A schedule during it queues an attempt.
        (Step::Schedule, Some(Firing { .. })) => Some(Firing { again: true }),
        (Step::Unschedule, Some(Firing { .. })) | (Step::Fire, _) => Some(Firing { again: false }),
        // The end of a delivery leaves the attempt that waits.
        (Step::Schedule, _) | (Step::Commit | Step::Abort, Some(Firing { again: true })) => {
            Some(Waits)
        }
        (Step::Unschedule | Step::Commit, _) => None,
        (Step::Abort, Some(Firing { again: false })) => Some(Kept),
        // Only a delivery aborts.
        (Step::Abort, memory) => memory,
    }
}

/// Per-type timer semaphores sized generously for tests.
pub(crate) fn test_semaphores() -> Arc<TimerSemaphores> {
    Arc::new(from_fn(|_| {
        Arc::new(Semaphore::new(TEST_TIMER_SEMAPHORE_SIZE))
    }))
}

/// Fresh V4 [`Segment`] with a random id.
pub(crate) fn test_segment(name: &str, slab_size: impl Into<CompactDuration>) -> Segment {
    Segment {
        id: Uuid::new_v4(),
        name: name.to_owned(),
        slab_size: slab_size.into(),
        version: SegmentVersion::V4,
    }
}

/// Trigger `seconds_offset` seconds in the future with a fresh random tag
/// (tag-agreement tests rely on tags being distinct per trigger).
pub(crate) fn create_test_trigger(
    key: &str,
    seconds_offset: u32,
    timer_type: TimerType,
) -> Result<Trigger> {
    let time = CompactDateTime::now()?.add_duration(CompactDuration::new(seconds_offset))?;

    Ok(Trigger::new(
        Key::from(key),
        time,
        timer_type,
        Span::current(),
    ))
}

/// Sets up a timer manager over an in-memory store.
///
/// Returns `(stream, manager, shutdown_tx)`. The caller holds
/// `shutdown_tx` and can send `ShutdownPhase::Cancelling` to stop the
/// background scheduler actor.
pub(crate) async fn setup_timer_manager() -> Result<(
    impl Stream<Item = PendingTimer<TableAdapter<InMemoryTriggerStore>>> + use<>,
    TimerManager<TableAdapter<InMemoryTriggerStore>>,
    watch::Sender<ShutdownPhase>,
)> {
    setup_timer_manager_at(ShutdownPhase::default()).await
}

/// Like [`setup_timer_manager`] but seeds the shutdown watch channel at
/// `initial` before the scheduler actor spawns.
///
/// Seeding the phase up front is what makes drain-window tests
/// deterministic: the actor observes `initial` on its very first loop
/// iteration, with no send-then-observe race against the first command.
pub(crate) async fn setup_timer_manager_at(
    initial: ShutdownPhase,
) -> Result<(
    impl Stream<Item = PendingTimer<TableAdapter<InMemoryTriggerStore>>> + use<>,
    TimerManager<TableAdapter<InMemoryTriggerStore>>,
    watch::Sender<ShutdownPhase>,
)> {
    let store = memory_store(test_segment("test-segment", 300_u32));
    setup_timer_manager_with_store(store, initial, &Telemetry::new()).await
}

/// Stores the segment of `store` with each past slab owned, so a manager
/// that starts on this store fires a past timer immediately. Returns a time two slabs
/// before now. Call it before the manager starts.
///
/// # Errors
///
/// Returns an error when a store write fails or the time is out of range.
pub(crate) async fn own_past_slabs<T: TriggerStore>(store: &T) -> Result<CompactDateTime> {
    let size = store.segment().slab_size;
    let now = CompactDateTime::now()?;
    store.insert_segment().await?;
    let current = Slab::from_time(size, now).id();
    store.set_slab_watermark(current.checked_sub(1)).await?;
    Ok(CompactDateTime::from(
        now.epoch_seconds().saturating_sub(2 * size.seconds()),
    ))
}

/// Creates a manager over a store that the test can seed through table
/// operations. The manager reports its events to `telemetry`.
pub(crate) async fn setup_timer_manager_with_store<T: TriggerStore>(
    store: T,
    initial: ShutdownPhase,
    telemetry: &Telemetry,
) -> Result<(
    impl Stream<Item = PendingTimer<T>> + use<T>,
    TimerManager<T>,
    watch::Sender<ShutdownPhase>,
)> {
    let (shutdown_tx, shutdown_rx) = watch::channel(initial);

    let config = TimerManagerConfig {
        store,
        telemetry: telemetry.partition_sender(Topic::from("test"), 0),
        source: Arc::from(""),
        segment_version: SegmentVersion::V4,
    };

    let (stream, manager) = TimerManager::new(
        config,
        HeartbeatRegistry::test(),
        shutdown_rx,
        test_semaphores(),
    )
    .await
    .map_err(|e| eyre!("Failed to create timer manager: {}", e))?;
    Ok((stream, manager, shutdown_tx))
}
