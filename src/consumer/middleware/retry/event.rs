use std::future::Future;

use super::{
    ConsumerMessage, DemandType, EventContext, EventHandler, Keyed, Layer, Resolution,
    RetryHandler, SettlementHandler, UncommittedMessage, UncommittedTimer, abandon, debug, settle,
};
use crate::consumer::Uncommitted;
use crate::consumer::middleware::run::{
    Fire, FireHandler, Fired, RunHandler, RunOutcome, RunSource,
};
use crate::consumer::middleware::{One, abort};
use crate::error::RetryAlert;

async fn process_record<T, C, Q, F, Fut>(
    handler: &RetryHandler<T>,
    context: C,
    message: UncommittedMessage<Q>,
    demand_type: DemandType,
    dispatch: F,
) where
    C: EventContext<Payload = T::Payload>,
    F: Fn(C, ConsumerMessage<Q>, DemandType) -> Fut,
    Fut: Future<Output = Result<T::Output, T::Error>>,
    T: SettlementHandler,
{
    let offset = message.offset();
    let (message, uncommitted) = message.into_inner();
    let (resolution, final_ctx) = handler
        .run(
            context,
            demand_type,
            Layer::Outermost(&handler.aborts.message),
            |ctx, dt| dispatch(ctx, message.clone(), dt),
            |ctx, error| handler.handler.after_abort(ctx, Err(error)),
            |failure| handler.log_message(message.key(), offset, failure),
        )
        .await;
    finish(handler, final_ctx, uncommitted, resolution).await;
}

async fn finish<T, C, G>(
    handler: &RetryHandler<T>,
    final_ctx: C,
    uncommitted: G,
    resolution: Resolution<T::Output, T::Error>,
) where
    C: EventContext<Payload = T::Payload>,
    G: Uncommitted + Send,
    T: SettlementHandler,
{
    // Settle on the FINAL dispatch context (a fresh redispatched Arc for a
    // retried event), not the original `context`: a leaked attempt-1 clone
    // could have invalidated the original's shared Arc, which would strand
    // the real attempt's dirty overlay at settle.
    match resolution {
        Resolution::Commit(result) => {
            settle(handler, final_ctx, One(uncommitted, result)).await;
        }
        Resolution::Abort(error) => {
            // Abort, from a terminal error or shutdown: abandon leaves any
            // stage result to admission.
            abandon(handler, final_ctx, abort([uncommitted], [Err(error)])).await;
        }
    }
}

/// A run is one attempt. A failed call ends the run by the failure rule of
/// the dedup fold, and each message that runs alone then gets its own
/// retries. The dispatch of the run logs a run that a terminal error
/// abandons, because the layers of a stack can nest. It logs through the
/// abort alert of this layer. This layer is the outermost retry layer,
/// because it does not delegate.
impl<T> RunHandler for RetryHandler<T>
where
    T: RunHandler,
{
    fn on_run<C, R>(
        &self,
        context: C,
        run: R,
    ) -> impl Future<Output = RunOutcome<R, Self::Output, Self::Error>> + Send
    where
        C: EventContext<Payload = Self::Payload>,
        R: RunSource<Payload = Self::Payload>,
    {
        self.handler.on_run(context, run)
    }

    fn abort_alert(&self) -> Option<&RetryAlert> {
        Some(&self.aborts.message)
    }
}

/// A fire is one run attempt. A failure that settles nothing runs the fire
/// again, and the single reload after it gets its own retries.
impl<T> FireHandler for RetryHandler<T>
where
    T: FireHandler,
{
    fn on_fire<C>(
        &self,
        context: C,
        fire: Fire<'_>,
    ) -> impl Future<Output = Fired<Self::Output, Self::Error>> + Send
    where
        C: EventContext<Payload = Self::Payload>,
    {
        self.handler.on_fire(context, fire)
    }

    fn abort_alert(&self) -> Option<&RetryAlert> {
        Some(&self.aborts.timer)
    }
}

impl<T> EventHandler for RetryHandler<T>
where
    T: SettlementHandler,
{
    type Payload = T::Payload;

    async fn on_message<C>(
        &self,
        context: C,
        message: UncommittedMessage<Self::Payload>,
        demand_type: DemandType,
    ) where
        C: EventContext<Payload = T::Payload>,
    {
        process_record(self, context, message, demand_type, |ctx, message, dt| {
            self.handler.on_message(ctx, message, dt)
        })
        .await;
    }

    async fn on_excise<C>(
        &self,
        context: C,
        message: UncommittedMessage<()>,
        demand_type: DemandType,
    ) where
        C: EventContext<Payload = T::Payload>,
    {
        process_record(self, context, message, demand_type, |ctx, message, dt| {
            self.handler.on_excise(ctx, message, dt)
        })
        .await;
    }

    async fn on_timer<C, U>(&self, context: C, timer: U, demand_type: DemandType)
    where
        C: EventContext<Payload = T::Payload>,
        U: UncommittedTimer,
    {
        let (trigger, uncommitted) = timer.into_inner();

        let (resolution, final_ctx) = self
            .run(
                context,
                demand_type,
                Layer::Outermost(&self.aborts.timer),
                |ctx, dt| self.handler.on_timer(ctx, trigger.clone(), dt),
                |ctx, error| self.handler.after_abort(ctx, Err(error)),
                |failure| self.log_timer(&trigger, failure),
            )
            .await;

        finish(self, final_ctx, uncommitted, resolution).await;
    }

    async fn shutdown(self) {
        debug!("shutting down retry handler");
        self.handler.shutdown().await;
    }
}
