//! The leaf handler and the basic handler providers.
//!
//! [`LeafHandler`] wraps the user's handler at the inner end of the
//! middleware chain. The cloning providers give one handler instance to each
//! Kafka topic-partition.
//!
//! # Available Providers
//!
//! - [`FallibleCloneProvider`] - For handlers returning `Result<(), E>`
//!   (production)
//! - [`CloneProvider`] - For infallible handlers (tests and simple cases)
//!
//! # Usage
//!
//! Providers are typically created automatically via
//! [`crate::consumer::middleware::HandlerMiddleware::into_provider`],
//! but can be used directly:
//!
//! ```rust,no_run
//! # use prosody::consumer::middleware::providers::*;
//! # let my_fallible_handler = || {};
//! # let my_event_handler = || {};
//!
//! // For fallible handlers
//! let provider = FallibleCloneProvider::new(my_fallible_handler);
//!
//! // For infallible handlers
//! let provider = CloneProvider::new(my_event_handler);
//! ```

use std::fmt::{self, Debug, Formatter};
use std::future::Future;
use std::time::Duration;

use crate::batch::{
    AttemptError, CallDiscarded, Flushed, HoldingContext, Outbox, Tables, abort_run, attempt,
    clear_run, discard_call, end_run, may_join, run_call,
};
use crate::consumer::event_context::EventContext;
use crate::consumer::message::{ConsumerMessage, ConsumerRecord};
use crate::consumer::startup::FlushBudget;
use crate::consumer::{DemandType, EventHandler, HandlerProvider, Partition, Topic};
use crate::timers::Trigger;

use super::run::{CallHandler, RunRecords};
use super::{FallibleHandler, FallibleHandlerProvider, Settlement, SettlementHandler};

/// The last layer of the chain. [`into_provider`] creates it around the user's
/// handler. It contains the batch tables of the subscription and the outbox of
/// the handler's sends. It ends each attempt in the phases that
/// [`crate::batch`] describes. The handler's context queues its sends,
/// application timer calls, and answers until a checkpoint (`commit()`) or the
/// end of the attempt.
///
/// The leaf's settlement classification is final on both sides, because the
/// leaf result is the event's own outcome. Each framework wrapper then
/// classifies its own results explicitly.
///
/// The leaf's output carries the flushed objects to `after_commit`, which
/// calls their `post_flush` before the handler's own hook. A failed attempt
/// and `after_abort` drop them. A failure at the end of a successful call
/// reaches the handler's `after_abort` hook with the call's output.
///
/// [`into_provider`]: super::HandlerMiddleware::into_provider
#[derive(Clone)]
pub struct LeafHandler<H, T = (), O = ()> {
    handler: H,
    tables: T,
    outbox: O,
    floor: Duration,
}

/// The output of a leaf around handler `H` with tables `T`.
type Output<H, T> = Flushed<<H as FallibleHandler>::Output, <T as Tables>::Objects>;

/// The error of a leaf around handler `H` with tables `T`.
type Error<H, T> = AttemptError<
    <H as FallibleHandler>::Error,
    <H as FallibleHandler>::Output,
    <T as Tables>::Error,
>;

impl<H> LeafHandler<H> {
    /// Wraps the user's leaf handler without batches or a producer. The only
    /// production caller is
    /// [`into_provider`](super::HandlerMiddleware::into_provider). No phase
    /// of this leaf reads the signal, so its minimum phase time is zero.
    pub(crate) fn new(handler: H) -> Self {
        Self {
            handler,
            tables: (),
            outbox: (),
            floor: Duration::ZERO,
        }
    }
}

impl<H, T, O> LeafHandler<H, T, O> {
    /// Wraps the user's leaf handler with the batch tables of its
    /// subscription and the outbox of its sends. The flush budget is the
    /// minimum phase time of an attempt that uses no merger.
    pub(crate) fn with_tables(handler: H, tables: T, outbox: O, budget: FlushBudget) -> Self {
        Self {
            handler,
            tables,
            outbox,
            floor: budget.get(),
        }
    }

    /// Wraps the handler and the outbox of this leaf, and keeps its tables
    /// and floor. The respond layer uses it to put itself inside the leaf.
    pub(crate) fn map<H2, O2>(
        self,
        handler: impl FnOnce(H) -> H2,
        outbox: impl FnOnce(O) -> O2,
    ) -> LeafHandler<H2, T, O2> {
        LeafHandler {
            handler: handler(self.handler),
            tables: self.tables,
            outbox: outbox(self.outbox),
            floor: self.floor,
        }
    }
}

impl<H: Debug, T, O> Debug for LeafHandler<H, T, O> {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.debug_struct("LeafHandler")
            .field("handler", &self.handler)
            .finish_non_exhaustive()
    }
}

impl<H, T, O> FallibleHandler for LeafHandler<H, T, O>
where
    H: FallibleHandler,
    T: Tables,
    O: Outbox<H::Payload>,
{
    type Error = Error<H, T>;
    type Output = Output<H, T>;
    type Payload = H::Payload;

    async fn on_message<C>(
        &self,
        context: C,
        message: ConsumerMessage<Self::Payload>,
        demand_type: DemandType,
    ) -> Result<Self::Output, Self::Error>
    where
        C: EventContext<Payload = Self::Payload>,
    {
        attempt(
            &self.tables,
            &self.outbox,
            self.floor,
            may_join(demand_type),
            context,
            |context| self.handler.on_message(context, message, demand_type),
        )
        .await
    }

    async fn on_excise<C>(
        &self,
        context: C,
        message: ConsumerMessage<()>,
        demand_type: DemandType,
    ) -> Result<Self::Output, Self::Error>
    where
        C: EventContext<Payload = Self::Payload>,
    {
        attempt(
            &self.tables,
            &self.outbox,
            self.floor,
            may_join(demand_type),
            context,
            |context| self.handler.on_excise(context, message, demand_type),
        )
        .await
    }

    async fn on_timer<C>(
        &self,
        context: C,
        trigger: Trigger,
        demand_type: DemandType,
    ) -> Result<Self::Output, Self::Error>
    where
        C: EventContext<Payload = Self::Payload>,
    {
        attempt(
            &self.tables,
            &self.outbox,
            self.floor,
            may_join(demand_type),
            context,
            |context| self.handler.on_timer(context, trigger, demand_type),
        )
        .await
    }

    async fn after_commit<C>(&self, context: C, result: Result<Self::Output, Self::Error>)
    where
        C: EventContext<Payload = Self::Payload>,
    {
        let context = HoldingContext::new(context, self.outbox.clone(), None);
        match result {
            Ok(flushed) => {
                let (output, objects) = flushed.into_parts();
                self.tables.post_flush(objects).await;
                self.handler.after_commit(context, Ok(output)).await;
            }
            Err(AttemptError::Handler(error) | AttemptError::Released { error, .. }) => {
                self.handler.after_commit(context, Err(error)).await;
            }
            Err(AttemptError::Phase { output, .. }) => {
                self.handler.after_abort(context, Ok(output)).await;
            }
        }
    }

    async fn after_abort<C>(&self, context: C, result: Result<Self::Output, Self::Error>)
    where
        C: EventContext<Payload = Self::Payload>,
    {
        let result = match result {
            Ok(flushed) => Ok(flushed.into_parts().0),
            Err(AttemptError::Phase { output, .. }) => Ok(output),
            Err(AttemptError::Handler(error) | AttemptError::Released { error, .. }) => Err(error),
        };
        let context = HoldingContext::new(context, self.outbox.clone(), None);
        self.handler.after_abort(context, result).await;
    }

    fn shutdown(self) -> impl Future<Output = ()> + Send {
        self.handler.shutdown()
    }
}

/// The end returns the run's objects, so `post_flush` runs before the first
/// `after_commit` of the run.
impl<H, T, O> CallHandler for LeafHandler<H, T, O>
where
    H: FallibleHandler,
    T: Tables,
    O: Outbox<H::Payload>,
{
    async fn call<C>(
        &self,
        context: C,
        record: ConsumerRecord<Self::Payload>,
        demand_type: DemandType,
    ) -> Result<Self::Output, Self::Error>
    where
        C: EventContext<Payload = Self::Payload>,
    {
        let reply_floor = matches!(demand_type, DemandType::Failure { .. }).then_some(self.floor);
        let call = |context| async move {
            match record {
                ConsumerRecord::Message(message) => {
                    self.handler.on_message(context, message, demand_type).await
                }
                ConsumerRecord::Excise(excise) => {
                    self.handler.on_excise(context, excise, demand_type).await
                }
            }
        };
        run_call(&self.tables, &self.outbox, context, reply_floor, call).await
    }

    async fn end<C>(
        &self,
        context: C,
        run: &RunRecords<Self::Payload>,
        ran: usize,
        first: Self::Output,
    ) -> Result<Self::Output, Self::Error>
    where
        C: EventContext<Payload = Self::Payload>,
    {
        let (output, _objects) = first.into_parts();
        let list = run.ids.list(ran);
        end_run(
            &self.tables,
            &self.outbox,
            self.floor,
            may_join(run.demand(0)),
            context,
            list,
            output,
        )
        .await
    }

    async fn discard<C>(&self, context: C) -> Option<CallDiscarded>
    where
        C: EventContext<Payload = Self::Payload>,
    {
        discard_call(&context).await
    }

    async fn abort<C>(&self, context: C)
    where
        C: EventContext<Payload = Self::Payload>,
    {
        abort_run(&self.tables, &context).await;
    }

    fn clear<C: EventContext>(&self, context: &C) {
        clear_run(&self.tables, context);
    }
}

impl<H, T, O> SettlementHandler for LeafHandler<H, T, O>
where
    H: FallibleHandler,
    T: Tables,
    O: Outbox<H::Payload>,
{
    /// The handler's own result is the event's own outcome, by definition.
    fn settlement(_result: Result<&Self::Output, &Self::Error>) -> Settlement {
        Settlement::Final
    }
}

/// A provider that clones the wrapped fallible handler for each partition.
///
/// This provider is used by the consumer for handlers that can fail during
/// processing. It implements `FallibleHandlerProvider` and creates cloned
/// instances of handlers that can return errors.
#[derive(Clone, Debug)]
pub struct FallibleCloneProvider<T>(T);

impl<T> FallibleCloneProvider<T> {
    /// Creates a new `FallibleCloneProvider` that wraps the given handler.
    pub fn new(inner: T) -> Self {
        Self(inner)
    }
}

impl<T> FallibleHandlerProvider for FallibleCloneProvider<T>
where
    T: FallibleHandler + Clone + Send + Sync + 'static,
{
    type Handler = T;

    fn handler_for_partition(&self, _topic: Topic, _partition: Partition) -> Self::Handler {
        self.0.clone()
    }
}

/// A provider that clones the wrapped infallible handler for each partition.
///
/// This provider is used in tests for handlers that never fail. It implements
/// `HandlerProvider` and creates cloned instances of handlers that implement
/// `EventHandler` directly without error handling.
#[derive(Clone, Debug)]
pub struct CloneProvider<T>(T);

impl<T> CloneProvider<T> {
    /// Creates a new `CloneProvider` that wraps the given handler.
    pub fn new(inner: T) -> Self {
        Self(inner)
    }
}

impl<T> HandlerProvider for CloneProvider<T>
where
    T: EventHandler + Clone + Send + Sync + 'static,
{
    type Handler = T;

    fn handler_for_partition(&self, _topic: Topic, _partition: Partition) -> Self::Handler {
        self.0.clone()
    }
}
