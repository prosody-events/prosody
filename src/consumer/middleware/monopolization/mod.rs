//! Prevents one key from monopolizing handler execution.
//!
//! The middleware rejects a key when it exceeds the configured execution
//! ratio in the configured time window.
//!
//! The middleware forwards an apply hook only when the inner handler ran.
//! It suppresses the hook after a monopolization rejection. It calls the
//! inner handler at most once for each event.

use derive_builder::Builder;
use humantime::format_duration;
use interval::IntervalSet;
use interval::prelude::Bounded;
use quanta::Instant;
use quick_cache::sync::Cache;
use std::sync::Arc;
use std::time::Duration;
use thiserror::Error;
use tokio::spawn;
use tracing::{debug, warn};
use validator::{Validate, ValidationErrors};

use crate::consumer::event_context::EventContext;
use crate::consumer::message::ConsumerMessage;
use crate::consumer::middleware::handler::{HandlerMethod, OnExcise, OnMessage};
use crate::consumer::middleware::{
    ClassifyError, ErrorCategory, FallibleHandler, FallibleHandlerProvider, HandlerMiddleware,
    Release, Settlement, SettlementHandler,
};
use crate::consumer::{DemandType, Keyed};
use crate::telemetry::Telemetry;
use crate::timers::Trigger;
use crate::util::{from_duration_env_with_fallback, from_env_with_fallback, validate_non_zero};
use crate::{Key, Partition, Topic, TopicPartitionKey};

mod event_loop;
mod run;

use event_loop::run_event_loop;

/// Rolling per-key execution intervals, shared by the middleware, its
/// provider, and every handler it wraps. A read clones the `Arc`, not the
/// intervals, so a check costs no copy of the window.
type KeyIntervals = Arc<Cache<TopicPartitionKey, Arc<IntervalSet<u64>>>>;

/// Configuration for monopolization detection.
#[derive(Builder, Clone, Debug, Validate)]
#[builder(field(vis = "pub(crate)"))]
pub struct MonopolizationConfiguration {
    /// Whether monopolization detection is enabled.
    ///
    /// When disabled, the monopolization middleware is entirely bypassed and
    /// all messages/timers pass through to the inner handler without checks.
    ///
    /// Detection is off by default. A key with a steady backlog spends most
    /// of the window in its handler, so detection would defer the keys that
    /// runs process fastest. Turn it on when a slow handler on one key must
    /// not hold the slots of its partition.
    ///
    /// Environment variable: `PROSODY_MONOPOLIZATION_ENABLED`
    /// Default: false
    #[builder(default = "from_env_with_fallback(\"PROSODY_MONOPOLIZATION_ENABLED\", false)?")]
    pub enabled: bool,

    /// Threshold for monopolization detection.
    ///
    /// If a key's execution time exceeds this fraction of the window duration,
    /// it is considered to be monopolizing execution. The value is a fraction
    /// from 0 to 1.
    ///
    /// Environment variable: `PROSODY_MONOPOLIZATION_THRESHOLD`
    /// Default: 0.9
    #[builder(default = "from_env_with_fallback(\"PROSODY_MONOPOLIZATION_THRESHOLD\", 0.9)?")]
    #[validate(range(min = 0.0_f64, max = 1.0_f64))]
    pub monopolization_threshold: f64,

    /// Rolling window of monopolization detection. It must be above zero.
    ///
    /// Environment variable: `PROSODY_MONOPOLIZATION_WINDOW`
    /// Default: 5 minutes
    #[builder(
        default = "from_duration_env_with_fallback(\"PROSODY_MONOPOLIZATION_WINDOW\", \
                   Duration::from_mins(5))?",
        setter(into)
    )]
    #[validate(custom(
        function = "validate_non_zero",
        message = "PROSODY_MONOPOLIZATION_WINDOW is 0s, so Prosody cannot start. Set a duration \
                   above zero, such as 5m."
    ))]
    pub window_duration: Duration,

    /// LRU cache size for tracking key execution intervals.
    ///
    /// Each entry stores the execution interval set for a key. When the cache
    /// is full, the least recently used key is evicted.
    ///
    /// Environment variable: `PROSODY_MONOPOLIZATION_CACHE_SIZE`
    /// Default: 8192
    #[builder(default = "from_env_with_fallback(\"PROSODY_MONOPOLIZATION_CACHE_SIZE\", 8_192)?")]
    #[validate(range(min = 1_usize))]
    pub cache_size: usize,
}

/// Middleware that detects and prevents key-level execution monopolies.
#[derive(Clone)]
pub struct MonopolizationMiddleware {
    monopolization_threshold: f64,
    window_duration: Duration,
    reference_instant: Instant,
    key_intervals: Option<KeyIntervals>,
}

/// Provider that creates monopolization handlers for each partition.
#[derive(Clone)]
pub struct MonopolizationProvider<T> {
    provider: T,
    monopolization_threshold: f64,
    window_duration: Duration,
    reference_instant: Instant,
    key_intervals: Option<KeyIntervals>,
}

/// Handler wrapper that checks for monopolization before delegating to inner
/// handler.
#[derive(Clone)]
pub struct MonopolizationHandler<T> {
    handler: T,
    topic: Topic,
    partition: Partition,
    reference_instant: Instant,
    key_intervals: Option<KeyIntervals>,
    monopolization_threshold: f64,
    window_duration: Duration,
}

impl MonopolizationConfiguration {
    /// Creates a builder for constructing [`MonopolizationConfiguration`].
    #[must_use]
    pub fn builder() -> MonopolizationConfigurationBuilder {
        MonopolizationConfigurationBuilder::default()
    }
}

impl MonopolizationMiddleware {
    /// Creates a new monopolization middleware with the given configuration.
    ///
    /// Disabled middleware retains no key cache and passes every event through.
    ///
    /// # Errors
    ///
    /// Returns an error if the configuration validation fails.
    pub fn new(
        config: &MonopolizationConfiguration,
        telemetry: &Telemetry,
    ) -> Result<Self, MonopolizationInitError> {
        config.validate()?;

        if !config.enabled {
            debug!("Monopolization detection disabled by configuration");
            return Ok(Self {
                monopolization_threshold: config.monopolization_threshold,
                window_duration: config.window_duration,
                reference_instant: Instant::now(),
                key_intervals: None,
            });
        }

        let reference_instant = Instant::now();
        let key_intervals = Arc::new(Cache::new(config.cache_size));

        let telemetry_rx = telemetry.subscribe();
        let key_intervals_clone = Arc::clone(&key_intervals);
        let window_duration = config.window_duration;

        debug!(
            threshold_pct = %format_args!("{:.1}%", config.monopolization_threshold * 100.0_f64),
            window = %format_duration(window_duration),
            cache_size = config.cache_size,
            "Monopolization detection enabled"
        );

        spawn(run_event_loop(
            reference_instant,
            key_intervals_clone,
            window_duration,
            telemetry_rx,
        ));

        Ok(Self {
            monopolization_threshold: config.monopolization_threshold,
            window_duration,
            reference_instant,
            key_intervals: Some(key_intervals),
        })
    }
}

impl<P: Send + Sync + 'static> HandlerMiddleware<P> for MonopolizationMiddleware {
    type Provider<T>
        = MonopolizationProvider<T>
    where
        T: FallibleHandlerProvider,
        T::Handler: FallibleHandler<Payload = P>;

    fn with_provider<T>(&self, provider: T) -> Self::Provider<T>
    where
        T: FallibleHandlerProvider,
        T::Handler: FallibleHandler<Payload = P>,
    {
        MonopolizationProvider {
            provider,
            monopolization_threshold: self.monopolization_threshold,
            window_duration: self.window_duration,
            reference_instant: self.reference_instant,
            key_intervals: self.key_intervals.clone(),
        }
    }
}

impl<T> FallibleHandlerProvider for MonopolizationProvider<T>
where
    T: FallibleHandlerProvider,
{
    type Handler = MonopolizationHandler<T::Handler>;

    fn handler_for_partition(&self, topic: Topic, partition: Partition) -> Self::Handler {
        MonopolizationHandler {
            handler: self.provider.handler_for_partition(topic, partition),
            topic,
            partition,
            reference_instant: self.reference_instant,
            key_intervals: self.key_intervals.clone(),
            monopolization_threshold: self.monopolization_threshold,
            window_duration: self.window_duration,
        }
    }
}

impl<T> FallibleHandler for MonopolizationHandler<T>
where
    T: FallibleHandler,
{
    type Error = MonopolizationError<T::Error>;
    type Output = T::Output;
    type Payload = T::Payload;

    async fn on_message<C>(
        &self,
        context: C,
        message: ConsumerMessage<Self::Payload>,
        demand_type: DemandType,
    ) -> Result<Self::Output, Self::Error>
    where
        C: EventContext<Payload = Self::Payload>,
    {
        self.handle::<OnMessage, _>(context, message, demand_type)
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
        self.handle::<OnExcise, _>(context, message, demand_type)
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
        let tp_key = TopicPartitionKey::new(self.topic, self.partition, trigger.key.clone());
        if let Some(error) = self.check_monopolization(&tp_key, Instant::now()) {
            return Err(error);
        }

        self.handler
            .on_timer(context, trigger, demand_type)
            .await
            .map_err(MonopolizationError::Handler)
    }

    /// Forwards the final apply hook to the inner handler iff the inner
    /// handler actually ran — see the module-level apply-hook contract.
    async fn after_commit<C>(&self, context: C, result: Result<Self::Output, Self::Error>)
    where
        C: EventContext<Payload = Self::Payload>,
    {
        match result {
            Ok(output) => self.handler.after_commit(context, Ok(output)).await,
            Err(MonopolizationError::Handler(inner)) => {
                self.handler.after_commit(context, Err(inner)).await;
            }
            // Rejected at this layer before delegation; no hook owed inner.
            Err(MonopolizationError::Monopolization { .. }) => {}
        }
    }

    /// Forwards the non-final apply hook (a retry of the same logical event is
    /// coming) to the inner handler iff the inner handler actually ran — see
    /// the module-level apply-hook contract.
    async fn after_abort<C>(&self, context: C, result: Result<Self::Output, Self::Error>)
    where
        C: EventContext<Payload = Self::Payload>,
    {
        match result {
            Ok(output) => self.handler.after_abort(context, Ok(output)).await,
            Err(MonopolizationError::Handler(inner)) => {
                self.handler.after_abort(context, Err(inner)).await;
            }
            Err(MonopolizationError::Monopolization { .. }) => {}
        }
    }

    async fn shutdown(self) {
        if let Some(key_intervals) = &self.key_intervals {
            debug!(
                tracked_keys = key_intervals.len(),
                "Monopolization handler shutting down"
            );
        }
        self.handler.shutdown().await;
    }
}

impl<T> SettlementHandler for MonopolizationHandler<T>
where
    T: SettlementHandler,
{
    fn settlement(result: Result<&Self::Output, &Self::Error>) -> Settlement {
        match result {
            // Inner ran: delegate.
            Ok(output) => T::settlement(Ok(output)),
            Err(MonopolizationError::Handler(error)) => T::settlement(Err(error)),
            // Pre-inner admission rejection (Transient): the inner never
            // ran, so the result is this layer's, not the event's.
            Err(MonopolizationError::Monopolization { .. }) => Settlement::Bypassed,
        }
    }
}

impl<T> MonopolizationHandler<T> {
    /// The share of the window that `tp_key` spent in its handler up to
    /// `now`, when the share is above the threshold.
    #[expect(
        clippy::cast_precision_loss,
        reason = "nanosecond values for practical windows (< 104 days) stay below 2^53"
    )]
    fn usage(&self, tp_key: &TopicPartitionKey, now: Instant) -> Option<f64> {
        // A key with no tracked intervals returns at once.
        let intervals = self.key_intervals.as_ref()?.get(tp_key)?;

        let now_nanos = now
            .saturating_duration_since(self.reference_instant)
            .as_nanos() as u64;
        let window_nanos = self.window_duration.as_nanos() as u64;
        let window_start = now_nanos.saturating_sub(window_nanos);

        // Clamp each interval to the window and sum the lengths. This equals an
        // intersection with a single-interval set, but allocates no set for
        // each event. An interval outside the window clamps to zero length.
        let key_time_nanos: u64 = intervals
            .iter()
            .map(|iv| {
                iv.upper()
                    .min(now_nanos)
                    .saturating_sub(iv.lower().max(window_start))
            })
            .sum();

        let ratio = key_time_nanos as f64 / window_nanos as f64;
        (ratio > self.monopolization_threshold).then_some(ratio)
    }
}

impl<T> MonopolizationHandler<T>
where
    T: FallibleHandler,
{
    async fn handle<H, C>(
        &self,
        context: C,
        message: ConsumerMessage<H::MessagePayload>,
        demand_type: DemandType,
    ) -> Result<T::Output, MonopolizationError<T::Error>>
    where
        H: HandlerMethod<T>,
        C: EventContext<Payload = T::Payload>,
    {
        let tp_key = TopicPartitionKey::new(self.topic, self.partition, message.key().clone());
        if let Some(error) = self.check_monopolization(&tp_key, Instant::now()) {
            return Err(error);
        }

        H::call(&self.handler, context, message, demand_type)
            .await
            .map_err(MonopolizationError::Handler)
    }

    /// The error for a key over the threshold. It logs the rejection at warn.
    fn check_monopolization(
        &self,
        tp_key: &TopicPartitionKey,
        now: Instant,
    ) -> Option<MonopolizationError<T::Error>> {
        let ratio = self.usage(tp_key, now)?;
        let percentage = ratio * 100.0_f64;
        let threshold_pct = self.monopolization_threshold * 100.0_f64;
        warn!(
            topic = %tp_key.topic,
            partition = tp_key.partition,
            key = %tp_key.key,
            usage = %format_args!("{percentage:.1}%"),
            limit = %format_args!("{threshold_pct:.1}%"),
            window = %format_duration(self.window_duration),
            "A key used more than its share of handler time, so Prosody retries the message \
             later. Find why the handlers of this key are slow."
        );

        Some(MonopolizationError::Monopolization {
            topic: tp_key.topic,
            partition: tp_key.partition,
            key: tp_key.key.clone(),
            percentage,
            threshold: threshold_pct,
            window: self.window_duration,
        })
    }
}

/// Errors of monopolization detection.
#[derive(Debug, Error)]
pub enum MonopolizationError<E> {
    /// The inner handler returned an error.
    #[error(transparent)]
    Handler(E),

    /// A key has monopolized execution time.
    #[error(
        "Key '{key}' in {topic}:{partition} monopolized {percentage:.1}% of execution time over \
         {} window (threshold: {threshold:.1}%), preventing other keys from being processed \
         efficiently.",
        format_duration(*.window)
    )]
    Monopolization {
        /// The topic containing the monopolizing key.
        topic: Topic,
        /// The partition containing the monopolizing key.
        partition: Partition,
        /// The key that monopolized execution.
        key: Key,
        /// The percentage of execution time monopolized.
        percentage: f64,
        /// The configured threshold percentage that was exceeded.
        threshold: f64,
        /// The window duration over which monopolization was detected.
        window: Duration,
    },
}

impl<E> ClassifyError for MonopolizationError<E>
where
    E: ClassifyError,
{
    fn classify_error(&self) -> ErrorCategory {
        match self {
            Self::Handler(e) => e.classify_error(),
            Self::Monopolization { .. } => ErrorCategory::Transient,
        }
    }

    fn released(&self) -> Option<Release> {
        match self {
            Self::Handler(error) => error.released(),
            Self::Monopolization { .. } => None,
        }
    }
}

/// Errors that can occur during monopolization middleware initialization.
#[derive(Debug, Error)]
pub enum MonopolizationInitError {
    /// Configuration validation failed.
    #[error("Invalid configuration: {0:#}")]
    Validation(#[from] ValidationErrors),
}

#[cfg(test)]
pub(crate) mod tests;
