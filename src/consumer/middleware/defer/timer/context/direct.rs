//! Direct application timer calls from a callback or a retained context.

use super::{Schedule, TimerDeferContext, TimerDeferContextError};
use crate::consumer::event_context::EventContext;
use crate::consumer::middleware::defer::timer::replacement::ReplacementError::Uncertain;
use crate::consumer::middleware::defer::timer::store::TimerDeferStore;
use crate::state::descriptor::Registered;
use crate::state::session::LifecycleAccess;
use crate::state::session::sealed::StateLifecycle;
use crate::timers::change::Flush;
use crate::timers::datetime::CompactDateTime;
use crate::timers::{TimerChange, TimerType};
use std::panic::resume_unwind;
use tracing::{Instrument, Span};
use tracing_opentelemetry::OpenTelemetrySpanExt;

use TimerDeferContextError::{Context, Replacement, Store, Terminated};

pub(super) enum Mutation {
    Schedule(CompactDateTime),
    Replace(CompactDateTime),
    Remove(CompactDateTime),
    Clear,
}

impl Mutation {
    async fn apply<C: EventContext>(self, context: &C, kind: TimerType) -> Result<(), C::Error> {
        match self {
            Self::Schedule(time) => context.schedule(time, kind).await,
            Self::Replace(time) => context.clear_and_schedule(time, kind).await,
            Self::Remove(time) => context.unschedule(time, kind).await,
            Self::Clear => context.clear_scheduled(kind).await,
        }
    }

    /// Admission and task creation run in one poll. The caller owns only
    /// the wait for the result, even if it keeps that wait past the callback.
    pub(super) async fn execute<C: EventContext, S: TimerDeferStore>(
        self,
        context: &TimerDeferContext<C, S>,
        kind: TimerType,
    ) -> Result<(), TimerDeferContextError<C::Error, S::Error>> {
        if !kind.is_application() {
            context.check_recovery()?;
            return self.apply(&context.inner, kind).await.map_err(Context);
        }
        let session = context
            .inner
            .state(Registered::new(LifecycleAccess))
            .map_err(|_| Terminated)?;
        let writer = context.scope.writer(session).await.ok_or(Terminated)?;
        if writer.session().recovery_owns() {
            return Err(Replacement(Uncertain));
        }

        let context = context.clone();
        let write = async move {
            tokio::select! {
                biased;
                () = writer.session().ended() => Err(Terminated),
                result = self.write(&context) => {
                    if matches!(result, Err(Replacement(_))) {
                        writer.session().give_to_recovery();
                    }
                    result
                }
            }
        };
        #[cfg(test)]
        let write = {
            let now = super::SCHEDULE_TIME.try_with(|time| *time);
            async move {
                match now {
                    Ok(now) => super::SCHEDULE_TIME.scope(now, write).await,
                    Err(_) => write.await,
                }
            }
        };
        match tokio::spawn(write.in_current_span()).await {
            Ok(result) => result,
            Err(error) => match error.try_into_panic() {
                Ok(panic) => resume_unwind(panic),
                Err(_) => Err(Terminated),
            },
        }
    }

    async fn write<C: EventContext, S: TimerDeferStore>(
        self,
        context: &TimerDeferContext<C, S>,
    ) -> Result<(), TimerDeferContextError<C::Error, S::Error>> {
        const APPLICATION: TimerType = TimerType::Application;
        context.check_recovery()?;
        if context.inner.should_cancel() {
            return self
                .apply(&context.inner, APPLICATION)
                .await
                .map_err(Context);
        }
        if let Some(row) = &context.replacement
            && matches!(self, Self::Replace(_) | Self::Clear)
        {
            let mut change = TimerChange::default();
            if let Self::Replace(time) = self {
                change.clear_and_schedule(time, Span::current().context());
            } else {
                change.clear();
            }
            return context.clear_reload(&change, row).await;
        }

        let head = context.head().await?;
        context.check_recovery()?;
        let Some(head) = head else {
            return self
                .apply(&context.inner, APPLICATION)
                .await
                .map_err(Context);
        };
        match self {
            Self::Schedule(time) => {
                let route = context.route(head, time).await?;
                context.check_recovery()?;
                match route {
                    Schedule::Append => {
                        context
                            .append(time, Span::current().context(), Flush::Commit)
                            .await
                    }
                    Schedule::Waiting => Ok(()),
                    Schedule::Manager => context
                        .inner
                        .schedule(time, APPLICATION)
                        .await
                        .map_err(Context),
                }
            }
            Self::Remove(time) => {
                if context.replacement_at(time).is_some() {
                    return context.remove(time, Flush::Commit).await;
                }
                let (queue, manager) = tokio::join!(
                    context.remove(time, Flush::Commit),
                    context.inner.unschedule(time, APPLICATION),
                );
                queue?;
                manager.map_err(Context)
            }
            Self::Replace(_) | Self::Clear => {
                if matches!(self, Self::Clear) {
                    let (queue, manager) = tokio::join!(
                        context.store.delete_key(&context.key),
                        context.inner.clear_scheduled(APPLICATION),
                    );
                    queue.map_err(Store)?;
                    manager.map_err(Context)?;
                } else {
                    // Write the new timer first, so a crash never loses it.
                    self.apply(&context.inner, APPLICATION)
                        .await
                        .map_err(Context)?;
                    context
                        .store
                        .delete_key(&context.key)
                        .await
                        .map_err(Store)?;
                }
                context
                    .inner
                    .clear_scheduled(TimerType::DeferredTimer)
                    .await
                    .map_err(Context)
            }
        }
    }
}
