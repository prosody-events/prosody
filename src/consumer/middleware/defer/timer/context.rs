//! Timer defer context wrapper for unified timer operations.
//!
//! Provides [`TimerDeferContext`] which wraps an inner [`EventContext`] and
//! unifies active timers (not yet fired) with deferred timers (fired but
//! failed).
//!
//! # Design
//!
//! The context wrapper intercepts `Application` timer operations to provide
//! consistent behavior regardless of deferral state:
//!
//! - **Not deferred**: Operations delegate directly to inner context
//! - **Deferred**: Operations interact with both defer store and inner context
//!
//! Non-`Application` timer types (`DeferredMessage`, `DeferredTimer`) pass
//! through unchanged - these are middleware-internal.

use crate::Key;
use crate::batch::BatchAccessError;
use crate::consumer::Keyed;
use crate::consumer::event_context::{EventContext, StateAccessError, TerminationSignals};
use crate::consumer::middleware::DispatchProof;
use crate::consumer::middleware::defer::timer::replacement::Replacement;
use crate::consumer::middleware::defer::timer::store::TimerDeferStore;
use crate::error::{ClassifyError, ErrorCategory};
use crate::otel::{context_with_parent, mark_failed};
use crate::state::descriptor::{Registered, StateDescriptor};
use crate::timers::change::Entry;
use crate::timers::datetime::CompactDateTime;
use crate::timers::{TimerChange, TimerType, Trigger};
use futures::TryFutureExt;
use opentelemetry::Context;
use std::future::Future;
use std::sync::Arc;
use thiserror::Error;
use tracing::{Instrument, Span, info_span};
use tracing_opentelemetry::OpenTelemetrySpanExt;

/// Context wrapper that unifies active and deferred timer operations.
///
/// Implements [`EventContext`] by intercepting `Application` timer methods
/// to provide a unified view regardless of whether the key is deferred.
///
/// # Timer Operations
///
/// For `Application` timers:
/// - `schedule()`: Delegates if not deferred; appends to store if deferred
/// - `unschedule()`: Removes from both defer store and inner context
/// - `clear_scheduled()`: Clears both stores, cancels `DeferredTimer`, deletes
///   key
/// - `scheduled()`: Fetches from both stores concurrently, merges, sorts, and
///   deduplicates
/// - `clear_and_schedule()`: Delegates to inner, then deletes key and clears
///   `DeferredTimer`
/// - `apply_timers()`: Applies the held change as the calls above would, with
///   no check of the message cancel
///
/// For non-`Application` timers: Pass through to inner context unchanged.
#[derive(Clone)]
pub struct TimerDeferContext<C, S> {
    inner: C,
    store: S,
    key: Key,
    /// The schedule at the time of the reloaded timer, when this context
    /// runs a reload.
    replacement: Option<Arc<Replacement>>,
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
            replacement: None,
        }
    }

    /// A context for the reload of a deferred timer. It records a schedule
    /// at the reloaded time in `replacement`.
    pub(super) fn reloading(inner: C, store: S, key: Key, replacement: Arc<Replacement>) -> Self {
        Self {
            replacement: Some(replacement),
            ..Self::new(inner, store, key)
        }
    }

    /// The replacement of the reloaded timer, if this context runs a reload
    /// of a timer at `time`.
    fn replacement_at(&self, time: CompactDateTime) -> Option<&Replacement> {
        self.replacement
            .as_deref()
            .filter(|replacement| replacement.time() == time)
    }

    /// Deletes the defer queue of the key. A reload removes each row with
    /// [`Self::remove`], so it keeps the row of the reloaded timer and drops
    /// the recorded replacement.
    async fn delete_queue(&self) -> Result<(), TimerDeferContextError<C::Error, S::Error>> {
        let Some(replacement) = &self.replacement else {
            return self
                .store
                .delete_key(&self.key)
                .await
                .map_err(TimerDeferContextError::Store);
        };
        replacement.clear();

        // A clear inside a reload is rare, so it removes each row, and the
        // store needs no range delete. A removal can repair the queue head,
        // so the removals run in order.
        let times = self
            .store
            .deferred_times(&self.key)
            .await
            .map_err(TimerDeferContextError::Store)?;
        for time in times {
            self.remove(time).await?;
        }
        Ok(())
    }

    /// Removes the queued timer at `time`. The completion owns the row of
    /// the reloaded timer, so a removal at that time drops only the
    /// recorded replacement.
    async fn remove(
        &self,
        time: CompactDateTime,
    ) -> Result<(), TimerDeferContextError<C::Error, S::Error>> {
        if let Some(replacement) = self.replacement_at(time) {
            replacement.clear();
            return Ok(());
        }
        self.store
            .remove_deferred_timer(&self.key, time)
            .await
            .map_err(TimerDeferContextError::Store)
    }

    /// Appends an application timer at `time` to the defer queue. Its
    /// schedule span is a child of the trace `context`. The inner context
    /// makes the span of a timer that it schedules, so only this append
    /// makes one here.
    async fn append(
        &self,
        time: CompactDateTime,
        context: Context,
    ) -> Result<(), TimerDeferContextError<C::Error, S::Error>> {
        if let Some(replacement) = self.replacement_at(time) {
            replacement.record(context);
            return Ok(());
        }
        let span = info_span!(
            "schedule",
            key = %self.key,
            timer.fire_time = %time.to_rfc3339(),
            timer.type = ?TimerType::Application,
        );
        context_with_parent(&span, context);
        let trigger = Trigger::new(self.key.clone(), time, TimerType::Application, span.clone());
        self.store
            .append_deferred_timer(&trigger)
            .instrument(span.clone())
            .await
            .map_err(|error| {
                mark_failed(&span, &error);
                TimerDeferContextError::Store(error)
            })
    }
}

/// Checks if a key is deferred (has pending timers in the defer store).
async fn is_deferred<C, S>(
    store: &S,
    key: &Key,
) -> Result<bool, TimerDeferContextError<C, S::Error>>
where
    S: TimerDeferStore,
{
    store
        .is_deferred(key)
        .await
        .map(|opt| opt.is_some())
        .map_err(TimerDeferContextError::Store)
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
            replacement: self.replacement.clone(),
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
        // Non-Application timers pass through
        if timer_type != TimerType::Application {
            return self
                .inner
                .schedule(time, timer_type)
                .await
                .map_err(TimerDeferContextError::Context);
        }

        if is_deferred(&self.store, &self.key).await? {
            self.append(time, Span::current().context()).await
        } else {
            // Delegate to inner context
            self.inner
                .schedule(time, timer_type)
                .await
                .map_err(TimerDeferContextError::Context)
        }
    }

    async fn clear_and_schedule(
        &self,
        time: CompactDateTime,
        timer_type: TimerType,
    ) -> Result<(), Self::Error> {
        // Non-Application timers pass through
        if timer_type != TimerType::Application {
            return self
                .inner
                .clear_and_schedule(time, timer_type)
                .await
                .map_err(TimerDeferContextError::Context);
        }

        let deferred = is_deferred(&self.store, &self.key).await?;
        // Write the new timer first, so a crash never loses it.
        self.inner
            .clear_and_schedule(time, TimerType::Application)
            .await
            .map_err(TimerDeferContextError::Context)?;
        if deferred {
            // Then clear the defer store and its `DeferredTimer` concurrently.
            tokio::try_join!(
                self.delete_queue(),
                self.inner
                    .clear_scheduled(TimerType::DeferredTimer)
                    .map_err(TimerDeferContextError::Context),
            )?;
        }
        Ok(())
    }

    async fn unschedule(
        &self,
        time: CompactDateTime,
        timer_type: TimerType,
    ) -> Result<(), Self::Error> {
        // Non-Application timers pass through
        if timer_type != TimerType::Application {
            return self
                .inner
                .unschedule(time, timer_type)
                .await
                .map_err(TimerDeferContextError::Context);
        }

        if is_deferred(&self.store, &self.key).await? {
            // Timer could be in either store - remove from both concurrently
            tokio::try_join!(
                self.remove(time),
                self.inner
                    .unschedule(time, TimerType::Application)
                    .map_err(TimerDeferContextError::Context),
            )?;
            Ok(())
        } else {
            // Not deferred - timer can only be in inner context
            self.inner
                .unschedule(time, TimerType::Application)
                .await
                .map_err(TimerDeferContextError::Context)
        }
    }

    async fn clear_scheduled(&self, timer_type: TimerType) -> Result<(), Self::Error> {
        // Non-Application timers pass through
        if timer_type != TimerType::Application {
            return self
                .inner
                .clear_scheduled(timer_type)
                .await
                .map_err(TimerDeferContextError::Context);
        }

        if is_deferred(&self.store, &self.key).await? {
            // Clear all three sources concurrently
            tokio::try_join!(
                self.delete_queue(),
                self.inner
                    .clear_scheduled(TimerType::DeferredTimer)
                    .map_err(TimerDeferContextError::Context),
                self.inner
                    .clear_scheduled(TimerType::Application)
                    .map_err(TimerDeferContextError::Context),
            )?;
            Ok(())
        } else {
            // Not deferred - only clear Application timers from inner context
            self.inner
                .clear_scheduled(TimerType::Application)
                .await
                .map_err(TimerDeferContextError::Context)
        }
    }

    /// Applies the change as the calls above would, with no check of the
    /// message cancel. The timeout cancels an attempt whose handler call
    /// overran, and the held timers of that call must still apply.
    ///
    /// A change with a clear applies through the inner context. Then the
    /// context clears the defer queue, except the row of a reloaded timer.
    /// The `DeferredTimer` stays. When it fires, it finds an empty queue and
    /// deletes the key. A new deferral replaces it. On a key that stays
    /// deferred, the queue takes each schedule, and each unschedule applies
    /// to the queue and the inner context. A reload records a schedule at its
    /// own time in place of the queue.
    async fn apply_timers(&self, change: &TimerChange) -> Result<(), Self::Error> {
        let deferred = is_deferred(&self.store, &self.key).await?;
        let Some(entries) = change.entries().filter(|_| deferred) else {
            self.inner
                .apply_timers(change)
                .await
                .map_err(TimerDeferContextError::Context)?;
            if deferred {
                self.delete_queue().await?;
            }
            return Ok(());
        };

        let mut unscheduled = TimerChange::default();
        for (time, entry) in entries {
            match entry {
                Entry::Schedule(context) => self.append(*time, context.clone()).await?,
                Entry::Unschedule => {
                    self.remove(*time).await?;
                    unscheduled.unschedule(*time);
                }
            }
        }
        self.inner
            .apply_timers(&unscheduled)
            .await
            .map_err(TimerDeferContextError::Context)
    }

    fn scheduled(
        &self,
        timer_type: TimerType,
    ) -> impl Future<Output = Result<Vec<CompactDateTime>, Self::Error>> + Send + 'static {
        let inner = self.inner.clone();
        let store = self.store.clone();
        let key = self.key().clone();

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

            active.extend(deferred);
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
