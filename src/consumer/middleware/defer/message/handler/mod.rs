//! Defer middleware for transient failure handling.
//!
//! Defers transiently-failed messages to timer-based retry instead of blocking
//! the partition, maintaining throughput during downstream outages.
//!
//! # Invariants
//!
//! 1. **Ordering**: Messages for a key are processed in offset order.
//!
//! 2. **Coverage**: A key with a non-empty deferred queue has a scheduled retry
//!    timer. Every queue write follows the timer write that covers it. A failed
//!    timer write leaves the queue unchanged, and the redelivery repeats the
//!    step. A failed step of a fire of the retry timer never commits that
//!    timer: see [`DeferError::Uncovered`].
//!
//! 3. **Completion**: A queue entry leaves the queue only after settle recorded
//!    the dedup id of its fire, when it could, and tried the trigger commit. A
//!    [`Completed`] token enforces this: the fire moves it into its result, and
//!    only the commit hook spends it. A crash or shutdown before the removal
//!    leaves the entry. The next fire meets it again, and the dedup filter
//!    skips it when its id has a record. So a discard is final only after the
//!    removal, and its log and its `message_failed` event can repeat.
//!
//! 4. **Deferral**: When enabled, all transient errors are deferred. Once
//!    deferred, transient errors always re-defer (config/decider only gate
//!    initial deferral).
//!
//! # Reload runs
//!
//! A fire of a key's retry timer reloads the head of its queue. In pipeline
//! mode, the partition sends the fire through `on_fire`, and the fire
//! processes up to `max_run_length` queued messages as one run. Each other
//! mode reloads the head alone, through `on_timer`. A call k of a run, for k
//! of 2 or more, that fails with a transient error gets a failure record at
//! once: the removal makes its message the head with retry count 1, and the
//! retry timer waits for its first backoff.
//!
//! # Apply hooks
//!
//! The inner is invoked at most once per dispatch, or once for each call of
//! a reload run; retries arrive as new dispatches, each with their own
//! apply-hook pairing. [`MessageDeferOutput`] encodes the routing:
//!
//! * `Inner` — inner ran; forward the framework's chosen hook.
//! * `Reloaded` — inner ran on one or more deferred messages. `after_commit`
//!   removes the messages from the queue, forwards `after_commit(Ok(..))` for
//!   each call in offset order, and then `after_abort(Err(..))` for a
//!   discarded call. `after_abort` keeps the messages and forwards
//!   `after_abort` for each result, newest first.
//! * `Deferred` — inner ran and returned a transient error that we captured for
//!   retry. Both hooks route to `after_abort(Err(..))`: a retry is coming even
//!   though the dispatch's offset itself commits.
//! * `Skipped` — inner did not run, because a deferred message cannot load or
//!   belongs to another key. `after_commit` removes it from the queue. Both
//!   inner hooks stay suppressed.
//! * `NoInner` — inner did not run (queue-append, orphan-timer, transient
//!   loader failure); suppress both hooks.
//!
//! The error [`DeferError::Rejected`] is the permanent error of a deferred
//! message. `after_commit` removes the message, then forwards
//! `after_commit(Err(..))`. `after_abort` keeps the message.

use super::store::{MessageDeferStore, MessageDeferStoreProvider};
use crate::JsonCodec;
use crate::consumer::ConsumerConfiguration;
use crate::consumer::middleware::defer::config::DeferConfiguration;
use crate::consumer::middleware::defer::decider::{DeferralDecider, FailureTracker};
use crate::consumer::middleware::defer::error::{DeferError, DeferInitError, DeferResult};
use crate::consumer::middleware::run::Outputs;
use crate::consumer::middleware::{
    FallibleHandler, FallibleHandlerProvider, HandlerMiddleware, Settlement, SettlementHandler,
};
use crate::loader::{KafkaLoader, MessageLoader};
use crate::telemetry::Telemetry;
use crate::telemetry::partition::TelemetryPartitionSender;
use crate::{ConsumerGroup, Partition, Topic};
use std::sync::Arc;

mod complete;
mod dispatch;
mod fire;
mod operations;
mod reload;

pub use complete::Completed;
pub(crate) use reload::Before;

/// Property-based tests for defer handler invariants.
#[cfg(test)]
pub mod tests;

/// The result of a [`MessageDeferHandler`] operation.
type HandlerResult<X, T, M, L> = DeferResult<
    X,
    <M as MessageDeferStore>::Error,
    <T as FallibleHandler>::Error,
    <L as MessageLoader>::Error,
    Completed,
>;

/// Output of [`MessageDeferHandler`] dispatches; drives apply-hook routing.
///
/// See the module-level apply-hooks section for how `after_commit` /
/// `after_abort` dispatch on these variants.
#[derive(Debug)]
#[non_exhaustive]
pub enum MessageDeferOutput<O, E> {
    /// Inner ran and produced an output.
    Inner(O),
    /// Inner ran on one or more deferred messages, and each call settles.
    /// The commit hook removes the messages from the queue.
    Reloaded(Reload<O, E>),
    /// Inner did not run, because a deferred message cannot load or belongs
    /// to another key. The commit hook removes it from the queue.
    Skipped(Completed),
    /// Inner did not run (queue-append, orphan-timer, transient loader
    /// failure) — suppress both apply hooks.
    NoInner,
    /// Inner ran and returned a transient error captured for retry. Both
    /// apply hooks fire `after_abort(Err(E))`: the retry will re-dispatch
    /// the same logical message.
    Deferred(E),
}

/// The calls of one fire of a deferred key that settle, and the queue
/// entries that they complete.
///
/// A single reload has one output. A reload run has one output for each call
/// that ran, in offset order, and the error of a later call that the leaf
/// discarded. That call settles nothing, so it gets `after_abort`.
#[derive(Debug)]
pub struct Reload<O, E> {
    outputs: Outputs<O>,
    discarded: Option<E>,
    completed: Completed,
}

impl<O, E> Reload<O, E> {
    /// The result of a single reload: one call, and no discarded call.
    fn single(output: O, completed: Completed) -> Self {
        Self {
            outputs: Outputs {
                first: output,
                rest: Vec::new(),
            },
            discarded: None,
            completed,
        }
    }
}

/// Middleware that defers transiently-failed messages for timer-based retry.
///
/// This middleware handles message deferral independently of timer deferral.
/// Both can be composed via `.layer()`.
///
/// # Type Parameters
///
/// * `S` - Message defer store provider
/// * `L` - Message loader (default: [`KafkaLoader`])
/// * `D` - Deferral decider (default: [`FailureTracker`])
#[derive(Clone)]
pub struct MessageDeferMiddleware<S, L = KafkaLoader<JsonCodec>, D = FailureTracker>
where
    S: MessageDeferStoreProvider,
    L: MessageLoader,
    D: DeferralDecider,
{
    config: DeferConfiguration,
    loader: L,
    provider: S,
    decider: D,
    consumer_group: ConsumerGroup,
    dedup_version: Arc<str>,
    telemetry: Telemetry,
}

impl<S, L> MessageDeferMiddleware<S, L, FailureTracker>
where
    S: MessageDeferStoreProvider,
    L: MessageLoader,
{
    /// Creates middleware with a caller-supplied loader and a
    /// [`FailureTracker`] decider.
    ///
    /// Callers pick the loader: [`KafkaLoader`] for production (see
    /// `KafkaLoader::for_consumer`) or [`MemoryLoader`] for mock mode,
    /// where connecting to real Kafka is not permitted.
    ///
    /// `dedup_version` is the deduplication hash version: the reload path
    /// derives each reloaded message's dedup id (the session's identity
    /// override) with it, so it must match the version the partition loop
    /// derives message `EventRef`s with.
    ///
    /// [`MemoryLoader`]: crate::loader::MemoryLoader
    ///
    /// # Errors
    ///
    /// Returns an error if config validation fails.
    pub fn new(
        config: DeferConfiguration,
        consumer_config: &ConsumerConfiguration,
        provider: S,
        decider: FailureTracker,
        loader: L,
        dedup_version: &str,
        telemetry: &Telemetry,
    ) -> Result<Self, DeferInitError> {
        use validator::Validate;

        config.validate()?;

        Ok(Self {
            config,
            loader,
            provider,
            decider,
            consumer_group: Arc::from(consumer_config.group_id.as_str()),
            dedup_version: Arc::from(dedup_version),
            telemetry: telemetry.clone(),
        })
    }
}

/// Creates [`MessageDeferHandler`]s for each partition.
#[derive(Clone)]
pub struct MessageDeferProvider<T, S, L = KafkaLoader<JsonCodec>, D = FailureTracker>
where
    S: MessageDeferStoreProvider,
    L: MessageLoader,
    D: DeferralDecider,
{
    inner_provider: T,
    config: DeferConfiguration,
    loader: L,
    store_provider: S,
    decider: D,
    consumer_group: ConsumerGroup,
    dedup_version: Arc<str>,
    telemetry: Telemetry,
}

/// Per-partition handler wrapping an inner handler with defer logic.
#[derive(Clone)]
pub struct MessageDeferHandler<T, M, L = KafkaLoader<JsonCodec>, D = FailureTracker>
where
    M: MessageDeferStore,
    L: MessageLoader,
    D: DeferralDecider,
{
    pub(crate) handler: T,
    pub(crate) loader: L,
    pub(crate) store: M,
    pub(crate) decider: D,
    pub(crate) config: DeferConfiguration,
    pub(crate) topic: Topic,
    pub(crate) partition: Partition,
    pub(crate) sender: TelemetryPartitionSender,
    pub(crate) source: Arc<str>,
    /// Deduplication hash version; the reload path derives the reloaded
    /// message's dedup id with it (must match the partition loop's).
    pub(crate) dedup_version: Arc<str>,
}

impl<S, L, D> HandlerMiddleware<L::Payload> for MessageDeferMiddleware<S, L, D>
where
    S: MessageDeferStoreProvider,
    L: MessageLoader + 'static,
    D: DeferralDecider,
    L::Payload: crate::EventIdentity,
{
    type Provider<T>
        = MessageDeferProvider<T, S, L, D>
    where
        T: FallibleHandlerProvider,
        T::Handler: FallibleHandler<Payload = L::Payload>;

    fn with_provider<T>(&self, inner_provider: T) -> Self::Provider<T>
    where
        T: FallibleHandlerProvider,
        T::Handler: FallibleHandler<Payload = L::Payload>,
    {
        MessageDeferProvider {
            inner_provider,
            config: self.config.clone(),
            loader: self.loader.clone(),
            store_provider: self.provider.clone(),
            decider: self.decider.clone(),
            consumer_group: self.consumer_group.clone(),
            dedup_version: self.dedup_version.clone(),
            telemetry: self.telemetry.clone(),
        }
    }
}

impl<T, S, L, D> FallibleHandlerProvider for MessageDeferProvider<T, S, L, D>
where
    T: FallibleHandlerProvider,
    T::Handler: FallibleHandler<Payload = L::Payload>,
    S: MessageDeferStoreProvider,
    L: MessageLoader + 'static,
    D: DeferralDecider,
    L::Payload: crate::EventIdentity,
{
    type Handler = MessageDeferHandler<T::Handler, S::Store, L, D>;

    fn handler_for_partition(&self, topic: Topic, partition: Partition) -> Self::Handler {
        let store = self
            .store_provider
            .create_store(topic, partition, &self.consumer_group);

        let inner_handler = self.inner_provider.handler_for_partition(topic, partition);

        let sender = self.telemetry.partition_sender(topic, partition);

        MessageDeferHandler {
            handler: inner_handler,
            loader: self.loader.clone(),
            store,
            decider: self.decider.clone(),
            config: self.config.clone(),
            topic,
            partition,
            sender,
            source: self.consumer_group.clone(),
            dedup_version: self.dedup_version.clone(),
        }
    }
}

impl<T, M, L, D> SettlementHandler for MessageDeferHandler<T, M, L, D>
where
    T: SettlementHandler<Payload = L::Payload>,
    M: MessageDeferStore,
    L: MessageLoader + 'static,
    D: DeferralDecider,
    L::Payload: crate::EventIdentity,
{
    fn settlement(result: Result<&Self::Output, &Self::Error>) -> Settlement {
        match result {
            // Inner ran: its result is the dispatch's outcome.
            Ok(MessageDeferOutput::Inner(output)) => T::settlement(Ok(output)),
            // The first output carries the flushed objects of a run, so it
            // settles every call.
            Ok(MessageDeferOutput::Reloaded(reload)) => T::settlement(Ok(&reload.outputs.first)),
            // Inner ran and its error surfaced.
            Err(DeferError::Handler(error) | DeferError::Rejected(error, _)) => {
                T::settlement(Err(error))
            }
            // A failed step of a fire of the queue's retry timer: the trigger
            // must fire again, so settle never commits it.
            Err(DeferError::Uncovered(_)) => Settlement::Abandoned,
            // `Deferred`/`Skipped`/`NoInner` — parked for retry / handled at
            // the load layer / queued behind: the outcome lives in the defer
            // queue, so nothing here may stage or record — the reload must
            // re-run unfiltered. The error rows are a failed step of the
            // defer layer on a live event (store/timer/loader/backoff
            // computation) — a layer failure, never the event's outcome.
            Ok(
                MessageDeferOutput::Deferred(_)
                | MessageDeferOutput::Skipped(_)
                | MessageDeferOutput::NoInner,
            )
            | Err(
                DeferError::Store(_)
                | DeferError::Timer(_)
                | DeferError::Loader(_)
                | DeferError::CompactTime(_),
            ) => Settlement::Bypassed,
        }
    }
}
