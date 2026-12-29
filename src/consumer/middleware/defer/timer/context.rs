//! Timer defer context wrapper for unified timer operations.
//!
//! Provides [`TimerDeferContext`] which wraps an inner [`EventContext`] and
//! unifies active timers (not yet fired) with deferred timers (fired but
//! failed).
//!
//! # Design
//!
//! The deferred queue of a key holds only timers that fired. The defer handler
//! appends a timer when it fires on a deferred key, and removes it when its
//! retry commits. This context never appends. Its reads merge the queue with
//! the timers of the inner context, and its cancels apply to both.
//!
//! Non-`Application` timer types (`DeferredMessage`, `DeferredTimer`) pass
//! through unchanged - these are middleware-internal.

use super::store::TimerDeferStore;
use crate::Key;
use crate::batch::BatchAccessError;
use crate::consumer::Keyed;
use crate::consumer::event_context::{EventContext, StateAccessError, TerminationSignals};
use crate::consumer::middleware::DispatchProof;
use crate::error::{ClassifyError, ErrorCategory};
use crate::state::descriptor::{Registered, StateDescriptor};
use crate::timers::change::Entry;
use crate::timers::datetime::CompactDateTime;
use crate::timers::{TimerChange, TimerType};
use futures::TryFutureExt;
use std::future::Future;
use thiserror::Error;

/// Context wrapper that unifies active and deferred timer operations.
///
/// **Invariant:** no call through this context removes the entry that a retry
/// runs. Only the defer handler removes it. As for a live timer during its
/// delivery, `scheduled()` does not list its time unless the handler schedules
/// it again.
///
/// # Timer Operations
///
/// For `Application` timers:
/// - `schedule()`: Delegates to the inner context
/// - `unschedule()`: Removes the timer from the inner context, then from the
///   queue
/// - `clear_scheduled()` and `clear_and_schedule()`: Delegate to the inner
///   context, then clear the queue
/// - `scheduled()`: Fetches from both concurrently, merges, sorts, and
///   deduplicates
/// - `apply_timers()`: Applies the held change as the calls above would, with
///   no check of the message cancel
///
/// A clear leaves the `DeferredTimer`. When it fires on an empty queue, the
/// handler deletes the key.
///
/// For non-`Application` timers: Pass through to inner context unchanged.
#[derive(Clone)]
pub struct TimerDeferContext<C, S> {
    inner: C,
    store: S,
    key: Key,
    /// The time of the entry that a retry runs. `None` outside a retry.
    retry: Option<CompactDateTime>,
}

impl<C, S> TimerDeferContext<C, S>
where
    C: EventContext,
    S: TimerDeferStore,
{
    /// Creates a new timer defer context wrapping the inner context.
    #[must_use]
    pub fn new(inner: C, store: S, key: Key) -> Self {
        Self {
            inner,
            store,
            key,
            retry: None,
        }
    }

    /// Marks the entry at `time` as the entry that this dispatch retries.
    pub(super) fn begin_retry(&mut self, time: CompactDateTime) {
        self.retry = Some(time);
    }

    /// Removes the deferred timer at `time`, but never the entry that a retry
    /// runs.
    async fn unschedule_deferred(&self, time: CompactDateTime) -> Result<(), S::Error> {
        if self.retry == Some(time) || self.store.is_deferred(&self.key).await?.is_none() {
            return Ok(());
        }
        self.store.remove_deferred_timer(&self.key, time).await
    }

    /// Removes every deferred timer, except the entry that a retry runs.
    ///
    /// A retry removes one timer at a time. A context clone can call this
    /// after the retry removed its own entry. Another entry is then the head,
    /// and its removal writes the next head, which must still exist.
    async fn clear_deferred(&self) -> Result<(), S::Error> {
        if self.store.is_deferred(&self.key).await?.is_none() {
            return Ok(());
        }
        let Some(retried) = self.retry else {
            return self.store.delete_key(&self.key).await;
        };

        for time in self.store.deferred_times(&self.key).await? {
            if time != retried {
                self.store.remove_deferred_timer(&self.key, time).await?;
            }
        }
        Ok(())
    }
}

impl<C, S> Keyed for TimerDeferContext<C, S>
where
    C: EventContext,
    S: TimerDeferStore,
{
    type Key = Key;

    fn key(&self) -> &Self::Key {
        &self.key
    }
}

impl<C, S> TerminationSignals for TimerDeferContext<C, S>
where
    C: EventContext + Clone + Send + Sync,
    S: TimerDeferStore + Clone + Send + Sync,
{
    fn is_shutdown(&self) -> bool {
        self.inner.is_shutdown()
    }

    fn is_message_cancelled(&self) -> bool {
        self.inner.is_message_cancelled()
    }

    fn on_shutdown(&self) -> impl Future<Output = ()> + Send + 'static {
        self.inner.on_shutdown()
    }

    fn on_message_cancelled(&self) -> impl Future<Output = ()> + Send + 'static {
        self.inner.on_message_cancelled()
    }
}

impl<C, S> EventContext for TimerDeferContext<C, S>
where
    C: EventContext + Clone + Send + Sync,
    S: TimerDeferStore + Clone + Send + Sync,
{
    type Error = TimerDeferContextError<C::Error, S::Error>;
    type Payload = C::Payload;
    type SendError = BatchAccessError;
    // The keyed-state session rides the inner context; this wrapper only
    // intercepts timer operations. The compiler enforces the forward — a
    // wrapper without `state` does not build.
    type State = C::State;

    fn state<DESC>(
        &self,
        registered: Registered<DESC>,
    ) -> Result<DESC::Handle<Self::State>, StateAccessError>
    where
        DESC: StateDescriptor,
    {
        self.inner.state(registered)
    }

    fn redispatch(&self, proof: DispatchProof) -> Self {
        // Forward the redispatch to the inner context (compiler-enforced, like
        // `state`); the store/key are cheap clones this wrapper owns.
        Self {
            inner: self.inner.redispatch(proof),
            store: self.store.clone(),
            key: self.key.clone(),
            retry: self.retry,
        }
    }

    fn should_cancel(&self) -> bool {
        self.inner.should_cancel()
    }

    fn on_cancel(&self) -> impl Future<Output = ()> + Send + 'static {
        self.inner.on_cancel()
    }

    fn cancel(&self) {
        self.inner.cancel();
    }

    fn uncancel(&self) {
        self.inner.uncancel();
    }

    async fn schedule(
        &self,
        time: CompactDateTime,
        timer_type: TimerType,
    ) -> Result<(), Self::Error> {
        self.inner
            .schedule(time, timer_type)
            .await
            .map_err(TimerDeferContextError::Context)
    }

    async fn clear_and_schedule(
        &self,
        time: CompactDateTime,
        timer_type: TimerType,
    ) -> Result<(), Self::Error> {
        // Write the new timer first, so a crash never loses it.
        self.inner
            .clear_and_schedule(time, timer_type)
            .await
            .map_err(TimerDeferContextError::Context)?;
        if timer_type == TimerType::Application {
            self.clear_deferred()
                .await
                .map_err(TimerDeferContextError::Store)?;
        }
        Ok(())
    }

    async fn unschedule(
        &self,
        time: CompactDateTime,
        timer_type: TimerType,
    ) -> Result<(), Self::Error> {
        self.inner
            .unschedule(time, timer_type)
            .await
            .map_err(TimerDeferContextError::Context)?;
        if timer_type == TimerType::Application {
            self.unschedule_deferred(time)
                .await
                .map_err(TimerDeferContextError::Store)?;
        }
        Ok(())
    }

    async fn clear_scheduled(&self, timer_type: TimerType) -> Result<(), Self::Error> {
        self.inner
            .clear_scheduled(timer_type)
            .await
            .map_err(TimerDeferContextError::Context)?;
        if timer_type == TimerType::Application {
            self.clear_deferred()
                .await
                .map_err(TimerDeferContextError::Store)?;
        }
        Ok(())
    }

    /// Applies the change as the calls above would, with no check of the
    /// message cancel. The timeout cancels an attempt whose handler call
    /// overran, and the held timers of that call must still apply.
    ///
    /// The change holds only the last call at each time. So a schedule keeps
    /// the queue entry at its time, also after an unschedule of that time.
    async fn apply_timers(&self, change: &TimerChange) -> Result<(), Self::Error> {
        self.inner
            .apply_timers(change)
            .await
            .map_err(TimerDeferContextError::Context)?;
        let Some(entries) = change.entries() else {
            return self
                .clear_deferred()
                .await
                .map_err(TimerDeferContextError::Store);
        };

        for (time, entry) in entries {
            if matches!(entry, Entry::Unschedule) {
                self.unschedule_deferred(*time)
                    .await
                    .map_err(TimerDeferContextError::Store)?;
            }
        }
        Ok(())
    }

    fn scheduled(
        &self,
        timer_type: TimerType,
    ) -> impl Future<Output = Result<Vec<CompactDateTime>, Self::Error>> + Send + 'static {
        let inner = self.inner.clone();
        let store = self.store.clone();
        let key = self.key().clone();
        let retried = self.retry;

        async move {
            // Non-Application timers pass through to inner context unchanged
            if timer_type != TimerType::Application {
                return inner
                    .scheduled(timer_type)
                    .await
                    .map_err(TimerDeferContextError::Context);
            }

            // Application timers: merge active and deferred, then sort+dedup
            let (mut active, deferred) = tokio::try_join!(
                inner
                    .scheduled(timer_type)
                    .map_err(TimerDeferContextError::Context),
                store
                    .deferred_times(&key)
                    .map_err(TimerDeferContextError::Store),
            )?;

            active.extend(deferred.into_iter().filter(|time| Some(*time) != retried));
            active.sort_unstable();
            active.dedup();
            Ok(active)
        }
    }
}

/// Errors from timer defer context operations.
#[derive(Debug, Error)]
pub enum TimerDeferContextError<CE, SE> {
    /// Error from inner context operations.
    #[error("context error: {0}")]
    Context(#[source] CE),

    /// Error from timer defer store operations.
    #[error("store error: {0}")]
    Store(#[source] SE),
}

impl<CE, SE> ClassifyError for TimerDeferContextError<CE, SE>
where
    CE: ClassifyError,
    SE: ClassifyError,
{
    fn classify_error(&self) -> ErrorCategory {
        match self {
            Self::Context(e) => e.classify_error(),
            Self::Store(e) => e.classify_error(),
        }
    }
}
