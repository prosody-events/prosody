//! Application timer operations across the timer manager and the defer queue.

pub use super::super::error::TimerDeferContextError;
use super::replacement::{Replacement, ReplacementError::Uncertain, timer_access};
use super::store::TimerDeferStore;
use crate::Key;
use crate::batch::BatchAccessError;
use crate::consumer::Keyed;
use crate::consumer::event_context::{EventContext, StateAccessError, TerminationSignals};
use crate::consumer::middleware::{DispatchProof, recovery_owns};
use crate::otel::{context_with_parent, mark_failed};
use crate::state::descriptor::{Registered, StateDescriptor};
use crate::state::session::LifecycleAccess;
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

#[cfg(test)]
tokio::task_local! {
    pub(super) static SCHEDULE_TIME: CompactDateTime;
}

enum Schedule {
    Append,
    Waiting,
    Manager,
}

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

    /// Move other timers to the manager so a retry cannot fire them early.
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
            replacement
                .clear(&self.store)
                .await
                .map_err(TimerDeferContextError::Replacement)?;
            replacement.cleared.store(true, Ordering::Release);
        }
        Ok(())
    }

    fn pass_through(&self, timer_type: TimerType) -> bool {
        !timer_type.is_application() || self.inner.should_cancel()
    }

    async fn head(
        &self,
    ) -> Result<Option<CompactDateTime>, TimerDeferContextError<C::Error, S::Error>> {
        if let Some(row) = &self.replacement {
            return Ok(Some(row.time));
        }
        self.store
            .head(&self.key)
            .await
            .map(|head| head.map(|(time, _)| time))
            .map_err(TimerDeferContextError::Store)
    }

    /// A timer keeps its owner when it becomes due. The manager can still
    /// have a due timer while its key is busy. V5 could queue future timers.
    async fn route(
        &self,
        head: CompactDateTime,
        time: CompactDateTime,
    ) -> Result<Schedule, TimerDeferContextError<C::Error, S::Error>> {
        if let Some(row) = &self.replacement {
            if row.time == time {
                return Ok(Schedule::Append);
            }
            if row.cleared.load(Ordering::Acquire) {
                return Ok(Schedule::Manager);
            }
        } else if time == head {
            return Ok(Schedule::Waiting);
        }

        let now =
            CompactDateTime::now().map_err(|_| TimerDeferContextError::Replacement(Uncertain))?;
        #[cfg(test)]
        let now = SCHEDULE_TIME.try_with(|time| *time).unwrap_or(now);
        if time.max(head) <= now
            && !self
                .inner
                .may_have_application_timer(time)
                .await
                .map_err(TimerDeferContextError::Context)?
        {
            return Ok(Schedule::Append);
        }
        if time > head
            && self
                .store
                .has_time(&self.key, time)
                .await
                .map_err(TimerDeferContextError::Store)?
        {
            return Ok(Schedule::Waiting);
        }
        Ok(Schedule::Manager)
    }

    /// Remove a queued timer. The completion owns the active row.
    async fn remove(
        &self,
        time: CompactDateTime,
        flush: Flush,
    ) -> Result<(), TimerDeferContextError<C::Error, S::Error>> {
        if let Some(replacement) = self.replacement_at(time) {
            return replacement
                .change(&self.store, None, flush)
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
                .change(&self.store, Some(context), flush)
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
        let session = self.inner.state(Registered::new(LifecycleAccess));
        let _guard = timer_access(&session, timer_type).await?;
        if !self.pass_through(timer_type)
            && let Some(head) = self.head().await?
        {
            match self.route(head, time).await? {
                Schedule::Append => {
                    return self
                        .append(time, Span::current().context(), Flush::Commit)
                        .await;
                }
                Schedule::Waiting => return Ok(()),
                Schedule::Manager => {}
            }
        }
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
        let session = self.inner.state(Registered::new(LifecycleAccess));
        let _guard = timer_access(&session, timer_type).await?;
        let deferred = if self.pass_through(timer_type) {
            false
        } else if let Some(replacement) = &self.replacement {
            let mut change = TimerChange::default();
            change.clear_and_schedule(time, Span::current().context());
            return self.clear_reload(&change, replacement).await;
        } else {
            self.head().await?.is_some()
        };

        // Write the new timer first, so a crash never loses it.
        self.inner
            .clear_and_schedule(time, timer_type)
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
        let session = self.inner.state(Registered::new(LifecycleAccess));
        let _guard = timer_access(&session, timer_type).await?;
        if !self.pass_through(timer_type) && self.head().await?.is_some() {
            if self.replacement_at(time).is_some() {
                return self.remove(time, Flush::Commit).await;
            }
            tokio::try_join!(
                self.remove(time, Flush::Commit),
                self.inner
                    .unschedule(time, TimerType::Application)
                    .map_err(TimerDeferContextError::Context),
            )?;
            Ok(())
        } else {
            self.inner
                .unschedule(time, timer_type)
                .await
                .map_err(TimerDeferContextError::Context)
        }
    }

    async fn clear_scheduled(&self, timer_type: TimerType) -> Result<(), Self::Error> {
        let session = self.inner.state(Registered::new(LifecycleAccess));
        let _guard = timer_access(&session, timer_type).await?;
        let deferred = !self.pass_through(timer_type);
        if deferred && let Some(replacement) = &self.replacement {
            let mut change = TimerChange::default();
            change.clear();
            return self.clear_reload(&change, replacement).await;
        }
        if deferred && self.head().await?.is_some() {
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

    /// Apply held calls after the message cancel. A clear outside a reload
    /// leaves the retry timer to consume itself if the queue stays empty.
    async fn apply_timers(&self, change: &TimerChange) -> Result<(), Self::Error> {
        let session = self.inner.state(Registered::new(LifecycleAccess));
        let _guard = timer_access(&session, TimerType::Application).await?;
        if let Some(replacement) = &self.replacement
            && (change.entries().is_none() || replacement.cleared.load(Ordering::Acquire))
        {
            return self.clear_reload(change, replacement).await;
        }
        let head = self.head().await?;
        let (Some(entries), Some(head)) = (change.entries(), head) else {
            self.inner
                .apply_timers(change)
                .await
                .map_err(TimerDeferContextError::Context)?;
            if head.is_some() {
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
                match self.route(head, *time).await? {
                    Schedule::Append => self.append(*time, context.clone(), change.1).await?,
                    Schedule::Waiting => {}
                    Schedule::Manager => managed.schedule(*time, context.clone()),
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
                if self.replacement_at(*time).is_none() {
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
        let replacement = self.replacement.clone();

        async move {
            // A handler can keep this read pending while it awaits a commit.
            if recovery_owns(&inner) {
                return Err(TimerDeferContextError::Replacement(Uncertain));
            }
            if timer_type != TimerType::Application {
                return inner
                    .scheduled(timer_type)
                    .await
                    .map_err(TimerDeferContextError::Context);
            }

            let (mut active, deferred) = tokio::try_join!(
                inner
                    .scheduled(timer_type)
                    .map_err(TimerDeferContextError::Context),
                store
                    .deferred_times(&key)
                    .map_err(TimerDeferContextError::Store),
            )?;

            active.extend(deferred);
            if let Some(row) = replacement
                && !row
                    .scheduled()
                    .map_err(TimerDeferContextError::Replacement)?
            {
                active.retain(|time| *time != row.time);
            }
            active.sort_unstable();
            active.dedup();
            Ok(active)
        }
    }
}
