//! Dispatch of a fire of a deferred key's retry timer as a reload run.
//!
//! The dispatch holds the fired trigger through every run attempt of the
//! fire, and each attempt gets its own keyed-state session. A run that
//! settles commits the trigger once. A run that settles nothing restores its
//! stage and runs again: as a shorter run in a new session, or as a single
//! reload through `on_timer`, which commits the trigger itself. A drain or a
//! terminal error abandons the trigger, so it fires again after redelivery.
//!
//! The first admission of the key runs before the timer fires, as for every
//! event. Admission can retire the trigger, and then nothing dispatches. Each
//! later attempt admits the key again, because the restore of the attempt
//! before it removed the proof of admission.

use std::error::Error;

use tracing::{Instrument, debug};

use super::dispatch::{Services, dispatch_fired, fire, timer_event};
use super::{Runs, ShutdownPhase};
use crate::ProcessScope;
use crate::consumer::event_context::EventContext;
use crate::consumer::middleware::run::{Again, Fire, FireHandler, Fired, abandons};
use crate::consumer::middleware::{One, abandon, abort, settle, split};
use crate::consumer::{EventHandler, Keyed, Uncommitted};
use crate::error::{ClassifyError, RetryAlert, log_at};
use crate::loader::MessageLoader;
use crate::otel::SpanRelation;
use crate::state::manager::{Admission, PartitionStateManager};
use crate::state::session::EventSession;
use crate::timers::store::TriggerStore;
use crate::timers::{FiringTimer, PendingTimer, Trigger};

/// Processes the fire of the retry timer `timer` as reload runs of `runs`.
/// `alert` belongs to the partition assignment, per [`log_abandoned`].
pub(crate) async fn process_fire<T, S, M, P>(
    timer: PendingTimer<S>,
    runs: Runs,
    handler: &T,
    services: Services<'_, S, M>,
    timer_spans: SpanRelation,
    alert: &RetryAlert,
) where
    T: FireHandler<Payload = P> + EventHandler<Payload = P>,
    S: TriggerStore,
    M: PartitionStateManager<Session: EventSession<Loader: MessageLoader<Payload = P>>>,
    P: Send + Sync + 'static,
{
    let key = timer.key().clone();
    let admit = || {
        let admission =
            services
                .state_manager
                .admit(key.clone(), services.timer_manager, services.shutdown_rx);
        async move { admission.await == Admission::Fresh }
    };
    let draining = || *services.shutdown_rx.borrow() >= ShutdownPhase::Draining;

    let admission = services
        .state_manager
        .admit(key.clone(), services.timer_manager, services.shutdown_rx)
        .await;
    let Some(mut firing) = fire(timer, timer_spans, admission).await else {
        return;
    };
    let _guard = firing.process_scope();
    let trigger = firing.trigger().clone();
    let mut before = None;
    loop {
        let fire = Fire {
            trigger: &trigger,
            runs,
            before: before.take(),
            shutdown: services.shutdown_rx.clone(),
        };
        let span = trigger.span();
        let again = services
            .dispatch(key.clone(), timer_event(&trigger), |context| {
                attempt(handler, context, fire, firing, alert).instrument(span)
            })
            .await;
        let Some((next, again)) = again else {
            return;
        };
        firing = next;
        // A drain can start while admission waits.
        if draining() || !admit().await || draining() {
            firing.abort().await;
            return;
        }
        match again {
            Again::Shorter(end) => before = Some(end),
            Again::Alone => break,
        }
    }

    debug!(
        %key,
        "Prosody processes the head of a deferred key alone, because its run settled nothing"
    );
    dispatch_fired(firing, handler, services).await;
}

/// One run attempt of a fire, on `context`. Settles, restores, or abandons
/// the attempt. Returns the fired trigger and the next step when the
/// attempt settled nothing.
async fn attempt<T, C, S>(
    handler: &T,
    context: C,
    fire: Fire<'_>,
    firing: FiringTimer<S>,
    alert: &RetryAlert,
) -> Option<(FiringTimer<S>, Again)>
where
    T: FireHandler,
    C: EventContext<Payload = T::Payload>,
    S: TriggerStore,
{
    let trigger = fire.trigger;
    match handler.on_fire(context.clone(), fire).await {
        // An error during shutdown abandons the fire, as the retry engine
        // abandons a single reload. The message then runs again.
        Fired::Settle(Err(error)) if context.is_shutdown() => {
            abandon(handler, context, abort([firing], vec![Err(error)])).await;
            None
        }
        Fired::Settle(result) => {
            settle(handler, context, One(firing, result)).await;
            None
        }
        Fired::Again(results, again) => {
            let none = None::<FiringTimer<S>>;
            if split(handler, context, none, results).await.is_none() {
                firing.abort().await;
                return None;
            }
            Some((firing, again))
        }
        Fired::Abandoned(results) => {
            if !context.is_shutdown() {
                log_abandoned(alert, handler.abort_alert(), trigger, &results);
            }
            abandon(handler, context, abort([firing], results)).await;
            None
        }
    }
}

/// Logs the terminal error that abandoned a fire. The first abort of the
/// partition assignment logs at error, and a later one at warn. The retry
/// layer's timer alert counts the aborts, per [`FireHandler::abort_alert`].
/// In a stack with no retry layer, `fallback` counts them.
fn log_abandoned<O, E: ClassifyError + Error>(
    fallback: &RetryAlert,
    aborts: Option<&RetryAlert>,
    trigger: &Trigger,
    results: &[Result<O, E>],
) {
    let Some(Err(error)) = results.iter().find(|result| abandons(result)) else {
        return;
    };
    log_at!(
        aborts.unwrap_or(fallback).once(),
        key = %trigger.key,
        fire_time = %trigger.time,
        timer_type = ?trigger.timer_type,
        "Prosody cannot process the deferred messages of this key: {error:#}. A retry cannot fix \
         this error, so Prosody commits no later offsets for this partition. Fix the cause, then \
         restart the consumer."
    );
}
