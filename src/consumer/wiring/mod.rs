//! What every mode does before its mode-specific work: validate the
//! configuration, open storage, and build the common middleware block.
//!
//! Two submodules complete the assembly. [`state`] derives the keyed-state
//! inputs and the per-backend state providers. [`runtime`] takes the finished
//! middleware stack and starts the consumer: Kafka client, subscription, and
//! poll loop.

use crate::cassandra::Ttl;
use crate::cassandra::config::CassandraConfiguration;
use crate::consumer::ResponsePolicy;
use crate::consumer::config::TypedConsumerSetup;
use crate::consumer::config::startup::{self, MaxUncommitted, Producer};
use crate::consumer::config::{CommonConfiguration, ConsumerConfiguration, ConsumerSetup};
use crate::consumer::error::ConsumerError;
use crate::consumer::middleware::cancellation::CancellationMiddleware;
use crate::consumer::middleware::deduplication::{
    DeduplicationMiddleware, DeduplicationStoreProvider,
};
use crate::consumer::middleware::scheduler::SchedulerMiddleware;
use crate::consumer::middleware::telemetry::TelemetryMiddleware;
use crate::consumer::middleware::timeout::TimeoutMiddleware;
use crate::consumer::middleware::{ComposedMiddleware, FallibleHandler, HandlerMiddleware};
use crate::consumer::storage::{
    ComponentsOf, ConsumerStorageBackend, ConsumerStorageInputs, StoreCreationError,
};
use crate::consumer::wiring::state::KeyedStateInputs;
use crate::heartbeat::HeartbeatRegistry;
use crate::high_level::mode::Mode;
use crate::loader::LoaderConfiguration;
use crate::loader::MemoryLoader;
use crate::state::memory::{MemoryCells, MemoryDescriptorIdentityStore, MemoryPublicationStore};
use crate::state_reader::ConsumerReaderBackend;
use crate::state_reader::{CassandraReaderBackend, MemoryReaderBackend, StateReaderDependencies};
use crate::subsystem::SubsystemName;
use crate::telemetry::Telemetry;
use crate::{Codec, EventIdentity};
use std::sync::Arc;
use validator::Validate;

pub(in crate::consumer) mod runtime;
pub(in crate::consumer) mod state;

#[cfg(test)]
mod tests;

/// The concrete common-block composition `build_common_middleware` returns
/// (innermost `telemetry` to outermost `dedup`). Named — not an opaque `impl
/// HandlerMiddleware` — so the chains layered on top stay fully concrete and
/// the crate-internal settlement classification of the composed handler
/// remains provable at the `EventHandler` boundary.
pub(in crate::consumer) type CommonMiddleware<DP, P> = ComposedMiddleware<
    DeduplicationMiddleware<DP, P>,
    ComposedMiddleware<
        CancellationMiddleware,
        ComposedMiddleware<
            SchedulerMiddleware,
            ComposedMiddleware<TimeoutMiddleware, TelemetryMiddleware, P>,
            P,
        >,
        P,
    >,
    P,
>;

impl<C: Codec, B> TypedConsumerSetup<'_, C, B> {
    /// Check the mode before any store prepares statements.
    pub(in crate::consumer) fn validate(
        &self,
        mode: Mode,
    ) -> Result<MaxUncommitted, ConsumerError> {
        self.consumer.validate()?;
        self.common.scheduler.validate()?;
        self.common.keyed_state.validate()?;
        let producer = match self.producer {
            Some(_) => Producer::Present(mode),
            None => Producer::Missing,
        };
        let (_, max_uncommitted) = startup::check(self.consumer, self.common, producer)?;
        Ok(max_uncommitted)
    }
}

/// Pipeline mode passes its timer provider so queries can see deferred timers.
pub(in crate::consumer) async fn build_typed_state<C, B, L, RP>(
    setup: &TypedConsumerSetup<'_, C, B>,
    response: &RP,
    leaf: &L,
    timers: Option<&B::Timers>,
) -> Result<(ComponentsOf<C, B>, KeyedStateInputs, HeartbeatRegistry), ConsumerError>
where
    C: Codec,
    C::Payload: Clone + EventIdentity + crate::EventType + Send + Sync + 'static,
    B: ConsumerReaderBackend<C> + ConsumerStorageBackend<C>,
    L: FallibleHandler + Clone,
    RP: ResponsePolicy<L, C>,
{
    let dedup = setup.common.dedup.clone();
    let heartbeats = setup.deps.heartbeats().clone();
    let dedup_ttl = Ttl::try_from(dedup.ttl).map_err(StoreCreationError::DeduplicationTtl)?;
    let mut keyed_state = KeyedStateInputs::new(
        setup.common.keyed_state.clone(),
        setup.consumer,
        &dedup.version,
        dedup_ttl,
    )?;
    keyed_state.queries = response.queries(
        leaf,
        setup.deps.backend().query_readers(timers),
        &keyed_state.kafka,
    );
    if let Some(producer) = setup.producer.clone() {
        keyed_state.with_producer(producer);
    }
    let components = setup
        .deps
        .build_consumer_components(
            ConsumerStorageInputs {
                dedup_ttl,
                dedup_cache_capacity: dedup.cache_capacity,
            },
            &keyed_state,
        )
        .await?;
    Ok((components, keyed_state, heartbeats))
}

/// Builds the in-memory reader dependencies.
pub(in crate::consumer) fn memory_deps<C>(
    setup: &ConsumerSetup<'_>,
) -> StateReaderDependencies<C, MemoryReaderBackend<C>>
where
    C: Codec,
    C::Payload: Clone,
{
    StateReaderDependencies::memory(
        setup.consumer.group_id.clone(),
        setup.consumer.stall_threshold,
        MemoryCells::new(),
        MemoryPublicationStore::new(),
        MemoryDescriptorIdentityStore::new(),
        MemoryLoader::new(),
        setup.common.keyed_state.reader_cache_size(),
    )
    .with_default_read_cache_ttl(setup.common.keyed_state.read_cache_ttl)
}

pub(in crate::consumer) async fn cassandra_deps<C>(
    setup: &ConsumerSetup<'_>,
    config: &CassandraConfiguration,
    responder: Option<&SubsystemName>,
) -> Result<StateReaderDependencies<C, CassandraReaderBackend<C>>, ConsumerError>
where
    C: Codec,
    C::Payload: Clone,
{
    Ok(StateReaderDependencies::cassandra_with_loader_config(
        config,
        LoaderConfiguration::for_consumer(
            setup.consumer,
            MaxUncommitted::new(setup.consumer, &setup.common.scheduler),
            responder,
        ),
        setup.common.keyed_state.reader_cache_size(),
        setup.consumer.stall_threshold,
    )
    .await?
    .with_default_read_cache_ttl(setup.common.keyed_state.read_cache_ttl))
}

/// Builds the common middleware shared by every mode — the single place any
/// common-middleware component is constructed.
///
/// This is the whole cross-mode set: telemetry, timeout, scheduler,
/// cancellation, and deduplication. The dedup filter reads the message marker.
/// The settle boundary records the marker after promote.
/// The common block runs outer to inner as
/// `dedup → cancellation → scheduler → timeout → telemetry → handler`. Each
/// mode layers only its *mode-specific* middleware (retry, monopolization,
/// defer, failure-topic, log) OUTSIDE the returned block.
///
/// The associated backend family supplies the concrete deduplication provider.
pub(in crate::consumer) fn build_common_middleware<DP, P>(
    config: &CommonConfiguration,
    consumer_config: &ConsumerConfiguration,
    telemetry: Telemetry,
    dedup_provider: DP,
) -> Result<CommonMiddleware<DP, P>, ConsumerError>
where
    DP: DeduplicationStoreProvider,
    P: Send + Sync + 'static + EventIdentity,
{
    let scheduler_middleware = SchedulerMiddleware::new(&config.scheduler, &telemetry)?;
    let timeout_middleware =
        TimeoutMiddleware::new(&config.timeout, consumer_config.stall_threshold)?;
    let telemetry_middleware =
        TelemetryMiddleware::new(telemetry, Arc::from(consumer_config.group_id.as_str()));
    let dedup_middleware =
        DeduplicationMiddleware::new(&config.dedup, &consumer_config.group_id, dedup_provider)?;

    Ok(telemetry_middleware
        .layer(timeout_middleware)
        .layer(scheduler_middleware)
        .layer(CancellationMiddleware::new())
        .layer(dedup_middleware))
}
