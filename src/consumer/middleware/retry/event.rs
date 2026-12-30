use std::future::Future;

use super::{
    ConsumerMessage, DemandType, EventContext, EventHandler, Keyed, Layer, Resolution,
    RetryHandler, SettlementHandler, UncommittedMessage, UncommittedTimer, abandon, debug, settle,
};
use crate::consumer::Uncommitted;
use crate::consumer::middleware::run::{
    ReloadRun, Replay, RunHandler, RunOutcome, RunRecords, Tail,
};
use crate::consumer::middleware::{One, Settlement, abort};
use crate::error::RetryAlert;
use crate::timers::TimerType;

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
    fn on_run<C>(
        &self,
        context: C,
        run: &mut RunRecords<Self::Payload>,
        tail: impl Future<Output = Tail<Self::Payload>> + Send,
    ) -> impl Future<Output = RunOutcome<Self::Output, Self::Error>> + Send
    where
        C: EventContext<Payload = Self::Payload>,
    {
        self.handler.on_run(context, run, tail)
    }

    fn reload<C, U>(
        &self,
        context: C,
        timer: U,
        attempt: &ReloadRun<'_>,
    ) -> impl Future<Output = Option<Replay<U>>> + Send
    where
        C: EventContext<Payload = T::Payload>,
        U: UncommittedTimer,
    {
        self.handler.reload(context, timer, attempt)
    }

    fn abort_alert(&self) -> Option<&RetryAlert> {
        Some(&self.aborts.message)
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

        // A failed queue operation can leave this trigger as the only
        // durable retry. Keep it when single dispatch rejects the write.
        let resolution = match resolution {
            Resolution::Commit(Err(error))
                if trigger.timer_type == TimerType::DeferredMessage
                    && T::settlement(Err(&error)) == Settlement::Bypassed =>
            {
                Resolution::Abort(error)
            }
            other => other,
        };
        finish(self, final_ctx, uncommitted, resolution).await;
    }

    async fn shutdown(self) {
        debug!("shutting down retry handler");
        self.handler.shutdown().await;
    }
}
