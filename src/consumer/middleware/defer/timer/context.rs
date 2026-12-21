//! Application timer operations across the timer manager and the defer queue.

pub use super::super::error::TimerDeferContextError;
use crate::Key;
use crate::batch::BatchAccessError;
use crate::consumer::Keyed;
use crate::consumer::event_context::{EventContext, StateAccessError, TerminationSignals};
use crate::consumer::middleware::DispatchProof;
use crate::consumer::middleware::deduplication::TimerMiss;
use crate::consumer::middleware::defer::timer::replacement::{
    Replacement, ReplacementError, resolve_other,
};
use crate::consumer::middleware::defer::timer::store::TimerDeferStore;
use crate::otel::{context_with_parent, mark_failed};
use crate::state::descriptor::{Registered, StateDescriptor};
use crate::timers::change::{Entry, Flush};
use crate::timers::datetime::CompactDateTime;
use crate::timers::{TimerChange, TimerType, Trigger};
use futures::TryFutureExt;
use opentelemetry::Context;
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use tracing::{Instrument, Span, info_span};
use tracing_opentelemetry::OpenTelemetrySpanExt;

/// A key with deferred timers can also have timers in the timer manager.
/// A reload keeps its row and its retry timer until the delivery ends.
#[derive(Clone)]
pub struct TimerDeferContext<C, S> {
    inner: C,
    store: S,
    key: Key,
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

    pub(super) fn reloading(inner: C, store: S, key: Key, replacement: Arc<Replacement>) -> Self {
        Self {
            replacement: Some(replacement),
            ..Self::new(inner, store, key)
        }
    }

    fn replacement_at(&self, time: CompactDateTime) -> Option<&Replacement> {
        self.replacement
            .as_deref()
            .filter(|replacement| replacement.time == time)
    }

    /// A clear moves the other timers to the manager. Keep only the
    /// original time in the queue, so a retry cannot fire a future timer early.
    async fn clear_reload(
        &self,
        change: &TimerChange,
        replacement: &Replacement,
    ) -> Result<(), TimerDeferContextError<C::Error, S::Error>> {
        let (request, rest) = change.without(replacement.time);
        if let Some(Entry::Schedule(context)) = &request {
            self.append(replacement.time, context.clone(), change.1)
                .await?;
        }
        self.inner
            .apply_timers(&rest)
            .await
            .map_err(TimerDeferContextError::Context)?;
        if matches!(request, Some(Entry::Unschedule)) {
            self.remove(replacement.time, change.1).await?;
        }
        if !replacement.cleared.load(Ordering::Acquire) {
            let times = self
                .store
                .deferred_times(&self.key)
                .await
                .map_err(TimerDeferContextError::Store)?;
            for time in times {
                if time != replacement.time {
                    self.remove(time, change.1).await?;
                }
            }
            replacement.cleared.store(true, Ordering::Release);
        }
        Ok(())
    }

    async fn deferred(&self) -> Result<bool, TimerDeferContextError<C::Error, S::Error>> {
        if self.replacement.is_some() {
            return Ok(true);
        }
        let Some((_, count, _, pending)) = self
            .store
            .read_head(&self.key)
            .await
            .map_err(TimerDeferContextError::Store)?
        else {
            return Ok(false);
        };
        Ok(
            resolve_other(&self.inner, &self.store, &self.key, count, pending)
                .await
                .map_err(TimerDeferContextError::Replacement)?
                .is_some(),
        )
    }

    /// The queue can retry immediately. Only the manager waits for a future
    /// time.
    fn queue_at(
        &self,
        time: CompactDateTime,
    ) -> Result<bool, TimerDeferContextError<C::Error, S::Error>> {
        if let Some(row) = &self.replacement {
            if row.time == time {
                return Ok(true);
            }
            if row.cleared.load(Ordering::Acquire) {
                return Ok(false);
            }
        }
        Ok(time
            <= CompactDateTime::now()
                .map_err(|_| TimerDeferContextError::Replacement(ReplacementError::Uncertain))?)
    }

    /// Remove a queued timer. The completion owns the active row.
    async fn remove(
        &self,
        time: CompactDateTime,
        flush: Flush,
    ) -> Result<(), TimerDeferContextError<C::Error, S::Error>> {
        if let Some(replacement) = self.replacement_at(time) {
            return replacement
                .change(&self.store, &self.key, None, flush)
                .await
                .map_err(TimerDeferContextError::Replacement);
        }
        self.store
            .remove_deferred_timer(&self.key, time)
            .await
            .map_err(TimerDeferContextError::Store)
    }

    /// Create a schedule span only when the queue receives the timer.
    async fn append(
        &self,
        time: CompactDateTime,
        context: Context,
        flush: Flush,
    ) -> Result<(), TimerDeferContextError<C::Error, S::Error>> {
        if let Some(replacement) = self.replacement_at(time) {
            return replacement
                .change(&self.store, &self.key, Some(context), flush)
                .await
                .map_err(TimerDeferContextError::Replacement);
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

impl<C, S> Keyed for TimerDeferContext<C, S> {
    type Key = Key;

    fn key(&self) -> &Self::Key {
        &self.key
    }
}

impl<C: TerminationSignals, S> TerminationSignals for TimerDeferContext<C, S> {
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
    C: EventContext,
    S: TimerDeferStore,
{
    type Error = TimerDeferContextError<C::Error, S::Error>;
    type Payload = C::Payload;
    type SendError = BatchAccessError;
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
        if timer_type != TimerType::Application || self.inner.should_cancel() {
            return self
                .inner
                .schedule(time, timer_type)
                .await
                .map_err(TimerDeferContextError::Context);
        }

        if self.deferred().await? && self.queue_at(time)? {
            self.append(time, Span::current().context(), Flush::Commit)
                .await
        } else {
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
        if timer_type != TimerType::Application || self.inner.should_cancel() {
            return self
                .inner
                .clear_and_schedule(time, timer_type)
                .await
                .map_err(TimerDeferContextError::Context);
        }

        if let Some(replacement) = &self.replacement {
            let mut change = TimerChange::default();
            change.clear_and_schedule(time, Span::current().context());
            return self.clear_reload(&change, replacement).await;
        }
        let deferred = self.deferred().await?;
        // Write the new timer first, so a crash never loses it.
        self.inner
            .clear_and_schedule(time, TimerType::Application)
            .await
            .map_err(TimerDeferContextError::Context)?;
        if deferred {
            self.store
                .delete_key(&self.key)
                .await
                .map_err(TimerDeferContextError::Store)?;
            self.inner
                .clear_scheduled(TimerType::DeferredTimer)
                .await
                .map_err(TimerDeferContextError::Context)?;
        }
        Ok(())
    }

    async fn unschedule(
        &self,
        time: CompactDateTime,
        timer_type: TimerType,
    ) -> Result<(), Self::Error> {
        if timer_type != TimerType::Application || self.inner.should_cancel() {
            return self
                .inner
                .unschedule(time, timer_type)
                .await
                .map_err(TimerDeferContextError::Context);
        }

        if self.deferred().await? {
            tokio::try_join!(
                self.remove(time, Flush::Commit),
                self.inner
                    .unschedule(time, TimerType::Application)
                    .map_err(TimerDeferContextError::Context),
            )?;
            Ok(())
        } else {
            self.inner
                .unschedule(time, TimerType::Application)
                .await
                .map_err(TimerDeferContextError::Context)
        }
    }

    async fn clear_scheduled(&self, timer_type: TimerType) -> Result<(), Self::Error> {
        if timer_type != TimerType::Application || self.inner.should_cancel() {
            return self
                .inner
                .clear_scheduled(timer_type)
                .await
                .map_err(TimerDeferContextError::Context);
        }

        if let Some(replacement) = &self.replacement {
            let mut change = TimerChange::default();
            change.clear();
            return self.clear_reload(&change, replacement).await;
        }
        if self.deferred().await? {
            tokio::try_join!(
                self.store
                    .delete_key(&self.key)
                    .map_err(TimerDeferContextError::Store),
                self.inner
                    .clear_scheduled(TimerType::Application)
                    .map_err(TimerDeferContextError::Context),
            )?;
            self.inner
                .clear_scheduled(TimerType::DeferredTimer)
                .await
                .map_err(TimerDeferContextError::Context)
        } else {
            self.inner
                .clear_scheduled(timer_type)
                .await
                .map_err(TimerDeferContextError::Context)
        }
    }

    fn timer_lookup_failed(&self) {
        if let Some(row) = &self.replacement {
            row.read_failed();
        }
    }

    async fn retry_timer(&self, _miss: TimerMiss) -> Result<(), Self::Error> {
        if let Some(replacement) = &self.replacement {
            replacement
                .retry(&self.store, &self.key)
                .await
                .inspect_err(|_| replacement.read_failed())
                .map_err(TimerDeferContextError::Replacement)?;
        }
        Ok(())
    }

    /// Apply held calls after the message cancel. A clear outside a reload
    /// leaves the retry timer to consume itself if the queue stays empty.
    async fn apply_timers(&self, change: &TimerChange) -> Result<(), Self::Error> {
        if let Some(replacement) = &self.replacement
            && (change.entries().is_none() || replacement.cleared.load(Ordering::Acquire))
        {
            return self.clear_reload(change, replacement).await;
        }
        let deferred = self.deferred().await?;
        let Some(entries) = change.entries().filter(|_| deferred) else {
            self.inner
                .apply_timers(change)
                .await
                .map_err(TimerDeferContextError::Context)?;
            if deferred {
                self.store
                    .delete_key(&self.key)
                    .await
                    .map_err(TimerDeferContextError::Store)?;
            }
            return Ok(());
        };

        let mut managed = TimerChange::default();
        for (time, entry) in entries {
            if let Entry::Schedule(context) = entry {
                if self.queue_at(*time)? {
                    self.append(*time, context.clone(), change.1).await?;
                } else {
                    managed.schedule(*time, context.clone());
                }
            }
        }
        if managed.entries().is_some_and(|entries| !entries.is_empty()) {
            self.inner
                .apply_timers(&managed)
                .await
                .map_err(TimerDeferContextError::Context)?;
        }
        let mut unscheduled = TimerChange::default();
        for (time, entry) in entries {
            if let Entry::Unschedule = entry {
                self.remove(*time, change.1).await?;
                unscheduled.unschedule(*time);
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
        let replacement = self.replacement.clone();

        async move {
            if timer_type != TimerType::Application {
                return inner
                    .scheduled(timer_type)
                    .await
                    .map_err(TimerDeferContextError::Context);
            }

            let (mut active, (mut deferred, pending)) = tokio::try_join!(
                inner
                    .scheduled(timer_type)
                    .map_err(TimerDeferContextError::Context),
                store.scan(&key).map_err(TimerDeferContextError::Store),
            )?;

            if replacement.is_none() && pending {
                resolve_other(&inner, &store, &key, 0, true)
                    .await
                    .map_err(TimerDeferContextError::Replacement)?;
                deferred = store
                    .deferred_times(&key)
                    .await
                    .map_err(TimerDeferContextError::Store)?;
            }
            active.extend(deferred);
            if let Some(row) = replacement
                && !row.scheduled()
            {
                active.retain(|time| *time != row.time);
            }
            active.sort_unstable();
            active.dedup();
            Ok(active)
        }
    }
}
