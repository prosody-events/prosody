//! Uncommitted timer events and transaction-like semantics.
//!
//! Defines the timer event abstraction used for processing fired timers that
//! have been delivered to the application but not yet acknowledged:
//!
//! - [`UncommittedTimer`] - A trait providing timer metadata and transaction
//!   operations while hiding the concrete store implementation.
//! - [`PendingTimer`] - Timer delivered from the queue but not yet firing.
//! - [`FiringTimer`] - Timer currently being processed by a handler.
//!
//! Enforces a type-safe transaction pattern:
//!
//! 1. Delivery: timers arrive as [`PendingTimer`]
//! 2. Activation: call [`PendingTimer::fire()`] to transition to
//!    [`FiringTimer`]
//! 3. Processing: application handles the timer event
//! 4. Acknowledgment: application calls [`FiringTimer::commit()`] or
//!    [`FiringTimer::abort()`] on [`FiringTimer`]
//! 5. Cleanup: timers are removed from storage or left for retry
//!
//! Timers use at-least-once delivery and survive restarts. Successful commits
//! remove timers permanently; aborts deactivate them in-memory while preserving
//! persistent state for potential reloading.

use crate::consumer::{Keyed, Uncommitted};
use crate::error::{ClassifyError, RetryAlert, log_at};
use crate::otel::SpanRelation;
use crate::related_span;
use crate::timers::TimerType;
use crate::timers::Trigger;
use crate::timers::TriggerTrace;
use crate::timers::datetime::CompactDateTime;
use crate::timers::error::TimerManagerError;
use crate::timers::manager::TimerManager;
use crate::timers::scheduler::TimerSchedulerError;
use crate::timers::store::TriggerStore;
use crate::{Key, ProcessScope};
use arc_swap::ArcSwap;
use educe::Educe;
use std::future::ready;
use std::sync::{Arc, LazyLock};
use std::time::Duration;
use tokio::sync::OwnedSemaphorePermit;
use tokio::time::sleep;
use tracing::{Level, Span, warn};

/// Delay between retry attempts when commits fail.
const RETRY_DURATION: Duration = Duration::from_secs(1);

/// Shared released trace (a dispatched no-op span) used to release processing
/// resources without allocating a fresh `Arc` on every
/// [`TriggerProcessGuard`] drop.
static RELEASED_TRACE: LazyLock<Arc<TriggerTrace>> =
    LazyLock::new(|| Arc::new(TriggerTrace::Dispatched(Span::none())));

/// A trait for uncommitted timer operations.
///
/// Provides access to timer metadata and transaction operations,
/// hiding the concrete store implementation from clients.
///
/// Implemented by [`FiringTimer`] which represents a timer actively being
/// processed by a handler.
pub trait UncommittedTimer: Uncommitted + Keyed<Key = Key> + Send {
    /// The commit guard type for this timer.
    type CommitGuard: Uncommitted + Send;

    /// Scheduled execution time of this timer.
    fn time(&self) -> CompactDateTime;

    /// Timer type classification.
    fn timer_type(&self) -> TimerType;

    /// Returns the tracing span associated with this timer.
    ///
    /// Returns `Span::none()` if processing resources have been released.
    fn span(&self) -> Span;

    /// Decompose into the raw [`Trigger`] and the commit guard.
    ///
    /// Useful for advanced scenarios that need the `Trigger` and the
    /// commit/abort capability as two independent values (e.g. moving the
    /// `Trigger` into a staged provisional-cell record while retaining the
    /// guard).
    fn into_inner(self) -> (Trigger, Self::CommitGuard);
}

/// Timer delivered from the queue but not yet transitioned to firing state.
///
/// Wraps a [`Trigger`] and an internal transaction state. Call
/// [`PendingTimer::fire()`] to transition to [`FiringTimer`] before processing.
/// If the timer was cancelled while queued, `fire()` returns `None`.
#[derive(Educe)]
#[educe(Debug(bound = ""))]
pub struct PendingTimer<T>
where
    T: TriggerStore,
{
    /// The underlying timer data: key, execution time, and trace.
    trigger: Trigger,

    /// Transaction state and coordination with [`TimerManager`].
    #[educe(Debug(ignore))]
    uncommitted: UncommittedTrigger<T>,
}

/// Timer currently being processed by a handler.
///
/// Created by calling [`PendingTimer::fire()`]. Owns the `commit()`/`abort()`
/// capability. Processing must end with either `commit()` or `abort()`.
#[derive(Educe)]
#[educe(Debug(bound = ""))]
pub struct FiringTimer<T>
where
    T: TriggerStore,
{
    /// The underlying timer data: key, execution time, and trace.
    trigger: Trigger,

    /// Transaction state and coordination with [`TimerManager`].
    #[educe(Debug(ignore))]
    uncommitted: UncommittedTrigger<T>,
}

/// A wrapper around `UncommittedTrigger` that implements [`Uncommitted`].
///
/// This wrapper is necessary because `UncommittedTrigger` implements [`Drop`]
/// and [`Uncommitted`] requires consuming `self`.
pub struct UncommittedTriggerGuard<T>
where
    T: TriggerStore,
{
    /// The wrapped uncommitted trigger.
    inner: Option<UncommittedTrigger<T>>,
}

/// Internal transaction state for an uncommitted timer.
///
/// Tracks whether the timer has been completed and delegates commit/abort
/// operations to the [`TimerManager`].
struct UncommittedTrigger<T>
where
    T: TriggerStore,
{
    /// Logical key of the timer.
    key: Key,

    /// Scheduled execution time.
    time: CompactDateTime,

    /// Timer type classification.
    timer_type: TimerType,

    /// Tag of the delivered attempt.
    tag: i32,

    /// Manager coordinating persistent and in-memory state.
    manager: TimerManager<T>,

    /// Indicates if this timer has already been committed or aborted.
    completed: bool,

    /// Global timer semaphore permit; released when this trigger is dropped.
    _permit: OwnedSemaphorePermit,
}

/// RAII guard that releases timer processing resources (spans) on drop.
///
/// Ensures deterministic cleanup when timer processing completes, rather than
/// waiting for unpredictable garbage collection timing.
pub struct TriggerProcessGuard(Arc<ArcSwap<TriggerTrace>>);

impl<T> PendingTimer<T>
where
    T: TriggerStore,
{
    /// Create a new pending timer from a delivered trigger.
    ///
    /// Holds `permit`, which bounds global timer concurrency, until this
    /// timer is dropped.
    #[must_use]
    pub fn new(trigger: Trigger, manager: TimerManager<T>, permit: OwnedSemaphorePermit) -> Self {
        Self {
            uncommitted: UncommittedTrigger {
                key: trigger.key.clone(),
                time: trigger.time,
                timer_type: trigger.timer_type,
                tag: trigger.tag,
                manager,
                completed: false,
                _permit: permit,
            },
            trigger,
        }
    }

    /// The namespace of this queued trigger.
    pub(crate) fn timer_type(&self) -> TimerType {
        self.trigger.timer_type
    }

    /// The delivered trigger, for test harnesses that route deliveries.
    #[cfg(test)]
    pub(crate) fn trigger(&self) -> &Trigger {
        &self.trigger
    }

    /// Aborts a queued source when shutdown stops admission or a drain stops
    /// the dispatch.
    pub(crate) fn abandon(mut self) {
        self.uncommitted.abort();
    }

    /// Transition this timer to the firing state.
    ///
    /// Consumes the `PendingTimer` and returns a [`FiringTimer`] if the timer
    /// is still active in the scheduler and successfully transitions to
    /// `Firing` state. If the timer was cancelled while queued, returns
    /// `None` and the timer is marked as completed.
    ///
    /// The trigger keeps its queued tag, including tags loaded from older
    /// layouts.
    pub async fn fire(mut self) -> Option<FiringTimer<T>> {
        if !self.uncommitted.manager.fire(&self.trigger).await {
            self.uncommitted.completed = true;
            return None;
        }

        Some(FiringTimer {
            trigger: self.trigger,
            uncommitted: self.uncommitted,
        })
    }
}

impl<T> FiringTimer<T>
where
    T: TriggerStore,
{
    /// Returns a reference to the underlying [`Trigger`].
    ///
    /// See [`PendingTimer::fire`] for what the trigger's `tag` field means
    /// here.
    #[must_use]
    pub fn trigger(&self) -> &Trigger {
        &self.trigger
    }

    /// Replaces the trigger's trace with a `"trigger"` dispatch span.
    ///
    /// Creates the dispatch span from the trigger's scheduling context,
    /// connecting it per `relation`. Called at fire time so that
    /// `trigger.span()` returns the dispatch span when the handler reads it.
    ///
    /// This is the single point where the configured timer span relation is
    /// applied for store-fired timers (deferred-retry reloads mint their own
    /// `timer_defer.load` dispatch span under the same relation), and it
    /// binds the dispatch span directly to the scheduling context — whether
    /// that context was captured in-process at scheduling time or restored
    /// from persistent storage — so memory- and Cassandra-backed timers
    /// produce identical dispatch-span topology.
    ///
    /// The span's level follows the fired timer's type
    /// ([`TimerType::is_application`]); two macro invocations because a
    /// tracing callsite's level is static.
    pub fn set_dispatch_span(&self, relation: SpanRelation) {
        let context = self.trigger.context();
        let span = if self.trigger.timer_type.is_application() {
            related_span!(
                level: Level::INFO,
                relation,
                context,
                "trigger",
                key = %self.trigger.key,
                timer.fire_time = %self.trigger.time.to_rfc3339(),
                timer.type = ?self.trigger.timer_type,
            )
        } else {
            related_span!(
                level: Level::DEBUG,
                relation,
                context,
                "trigger",
                key = %self.trigger.key,
                timer.fire_time = %self.trigger.time.to_rfc3339(),
                timer.type = ?self.trigger.timer_type,
            )
        };
        self.trigger.set_span(span);
    }
}

impl<T> Uncommitted for FiringTimer<T>
where
    T: TriggerStore,
{
    /// Commit this timer after successful processing.
    ///
    /// Repeated calls are ignored. Blocks until the underlying storage
    /// removal succeeds, retrying on errors.
    async fn commit(mut self) {
        self.uncommitted.commit().await;
    }

    /// Abort this timer without deleting persistent data.
    ///
    /// The timer is deactivated in-memory; it may be reloaded later.
    fn abort(mut self) -> impl Future<Output = ()> + Send {
        self.uncommitted.abort();
        ready(())
    }
}

impl<T> Keyed for FiringTimer<T>
where
    T: TriggerStore,
{
    type Key = Key;

    /// Returns the key associated with this timer.
    fn key(&self) -> &Self::Key {
        &self.trigger.key
    }
}

impl<T> Keyed for PendingTimer<T>
where
    T: TriggerStore,
{
    type Key = Key;

    /// Returns the key associated with this timer.
    fn key(&self) -> &Self::Key {
        &self.trigger.key
    }
}

impl<T> UncommittedTriggerGuard<T>
where
    T: TriggerStore,
{
    /// Create a new guard wrapping an uncommitted trigger.
    fn new(trigger: UncommittedTrigger<T>) -> Self {
        Self {
            inner: Some(trigger),
        }
    }
}

impl<T> Uncommitted for UncommittedTriggerGuard<T>
where
    T: TriggerStore,
{
    /// Commit this timer after successful processing.
    async fn commit(mut self) {
        if let Some(mut trigger) = self.inner.take() {
            trigger.commit().await;
        }
    }

    /// Abort this timer without deleting persistent data.
    fn abort(mut self) -> impl Future<Output = ()> + Send {
        if let Some(mut trigger) = self.inner.take() {
            trigger.abort();
        }
        ready(())
    }
}

impl<T> UncommittedTrigger<T>
where
    T: TriggerStore,
{
    /// Permanently remove the timer from storage and deactivate it.
    ///
    /// Retries indefinitely on failures, waiting `RETRY_DURATION` between
    /// attempts. Multiple commits or aborts are ignored.
    async fn commit(&mut self) {
        if self.completed {
            warn!("timer already marked as completed; ignoring commit");
            return;
        }

        // Retry loop: ensure TimerManager::complete eventually succeeds.
        let alert = RetryAlert::default();
        loop {
            match self
                .manager
                .complete(&self.key, self.time, self.timer_type, self.tag)
                .await
            {
                // A stopped scheduler means that the partition stopped. The
                // stored timer fires again after the next assignment.
                Ok(()) | Err(TimerManagerError::Scheduler(TimerSchedulerError::Shutdown)) => break,
                // A schema fault or a corrupt trigger does not clear by retry.
                Err(error) => {
                    let (topic, partition) = self.manager.partition();
                    log_at!(
                        alert.level(error.classify_error()),
                        %topic,
                        partition,
                        key = %self.key,
                        fire_time = %self.time,
                        timer_type = ?self.timer_type,
                        "Prosody cannot delete a fired timer: {error:#}. Later events for this \
                         key wait while Prosody retries every second."
                    );
                }
            }
            sleep(RETRY_DURATION).await;
        }

        self.completed = true;
    }

    /// Deactivate the timer in-memory without removing from storage.
    ///
    /// The timer can fire again if reloaded. Multiple aborts or commits
    /// are ignored.
    fn abort(&mut self) {
        if self.completed {
            warn!("timer already marked as completed; ignoring abort");
            return;
        }

        self.manager
            .abort(&self.key, self.time, self.timer_type, self.tag);
        self.completed = true;
    }
}

impl<T> UncommittedTimer for FiringTimer<T>
where
    T: TriggerStore,
{
    type CommitGuard = UncommittedTriggerGuard<T>;

    /// Scheduled execution time of this timer.
    fn time(&self) -> CompactDateTime {
        self.trigger.time
    }

    /// Timer type classification.
    fn timer_type(&self) -> TimerType {
        self.trigger.timer_type
    }

    /// Returns the tracing span associated with this timer.
    ///
    /// Returns `Span::none()` if processing resources have been released.
    fn span(&self) -> Span {
        self.trigger.span()
    }

    /// Decompose into the raw [`Trigger`] and the commit guard.
    fn into_inner(self) -> (Trigger, Self::CommitGuard) {
        (self.trigger, UncommittedTriggerGuard::new(self.uncommitted))
    }
}

impl<T> Drop for UncommittedTrigger<T>
where
    T: TriggerStore,
{
    /// Aborts a timer that is dropped without a commit or an abort, so memory
    /// keeps no delivery that nothing ends.
    fn drop(&mut self) {
        if !self.completed {
            warn!("timer was dropped without committing or aborting; aborting it");
            self.abort();
        }
    }
}

impl Drop for TriggerProcessGuard {
    fn drop(&mut self) {
        self.0.store(Arc::clone(&RELEASED_TRACE));
    }
}

impl<T> ProcessScope for FiringTimer<T>
where
    T: TriggerStore,
{
    type Guard = TriggerProcessGuard;

    fn process_scope(&self) -> Self::Guard {
        TriggerProcessGuard(self.trigger.trace.clone())
    }
}

#[cfg(test)]
mod tests;
