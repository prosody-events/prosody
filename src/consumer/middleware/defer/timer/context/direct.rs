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
}

impl<C: EventContext, S: TimerDeferStore> TimerDeferContext<C, S> {
    /// Admission and task creation run in one poll. The caller owns only
    /// the wait for the result, even if it keeps that wait past the callback.
    pub(super) async fn direct(
        &self,
        kind: TimerType,
        mutation: Mutation,
    ) -> Result<(), TimerDeferContextError<C::Error, S::Error>> {
        if !kind.is_application() {
            self.check_recovery()?;
            return mutation.apply(&self.inner, kind).await.map_err(Context);
        }
        let session = self
            .inner
            .state(Registered::new(LifecycleAccess))
            .map_err(|_| Terminated)?;
        let writer = self.scope.writer(session).await.ok_or(Terminated)?;
        if writer.session().recovery_owns() {
            return Err(Replacement(Uncertain));
        }

        let context = self.clone();
        let write = async move {
            tokio::select! {
                biased;
                () = writer.session().ended() => Err(Terminated),
                result = context.write(mutation) => {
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

    async fn write(
        &self,
        mutation: Mutation,
    ) -> Result<(), TimerDeferContextError<C::Error, S::Error>> {
        const APPLICATION: TimerType = TimerType::Application;
        self.check_recovery()?;
        if self.inner.should_cancel() {
            return mutation
                .apply(&self.inner, APPLICATION)
                .await
                .map_err(Context);
        }
        if let Some(row) = &self.replacement
            && matches!(mutation, Mutation::Replace(_) | Mutation::Clear)
        {
            let mut change = TimerChange::default();
            if let Mutation::Replace(time) = mutation {
                change.clear_and_schedule(time, Span::current().context());
            } else {
                change.clear();
            }
            return self.clear_reload(&change, row).await;
        }

        let head = self.head().await?;
        self.check_recovery()?;
        let Some(head) = head else {
            return mutation
                .apply(&self.inner, APPLICATION)
                .await
                .map_err(Context);
        };
        match mutation {
            Mutation::Schedule(time) => {
                let route = self.route(head, time).await?;
                self.check_recovery()?;
                match route {
                    Schedule::Append => {
                        self.append(time, Span::current().context(), Flush::Commit)
                            .await
                    }
                    Schedule::Waiting => Ok(()),
                    Schedule::Manager => self
                        .inner
                        .schedule(time, APPLICATION)
                        .await
                        .map_err(Context),
                }
            }
            Mutation::Remove(time) => {
                if self.replacement_at(time).is_some() {
                    return self.remove(time, Flush::Commit).await;
                }
                let (queue, manager) = tokio::join!(
                    self.remove(time, Flush::Commit),
                    self.inner.unschedule(time, APPLICATION),
                );
                queue?;
                manager.map_err(Context)
            }
            Mutation::Replace(_) | Mutation::Clear => {
                if matches!(mutation, Mutation::Clear) {
                    let (queue, manager) = tokio::join!(
                        self.store.delete_key(&self.key),
                        self.inner.clear_scheduled(APPLICATION),
                    );
                    queue.map_err(Store)?;
                    manager.map_err(Context)?;
                } else {
                    // Write the new timer first, so a crash never loses it.
                    mutation
                        .apply(&self.inner, APPLICATION)
                        .await
                        .map_err(Context)?;
                    self.store.delete_key(&self.key).await.map_err(Store)?;
                }
                self.inner
                    .clear_scheduled(TimerType::DeferredTimer)
                    .await
                    .map_err(Context)
            }
        }
    }
}
