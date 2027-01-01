//! The low-latency mode: retry, then route to a failure topic, then retry that
//! — all layered outside the common block.
//!
//! The three layers run in that sequence. The inner retry caps transient errors
//! at `max_retries`. The failure topic then routes the exhausted failure. The
//! outermost retry re-dispatches that routing forever, since there is nothing
//! left to fall back to.

use super::{NoResponses, Responding, ResponsePolicy};
use crate::consumer::config::startup::MaxUncommitted;
use crate::consumer::config::{
    ConsumerSetup, LowLatencyMiddlewareConfiguration, TypedConsumerSetup,
};
use crate::consumer::error::ConsumerError;
use crate::consumer::kafka_context::PartitionProviders;
use crate::consumer::middleware::retry::RetryMiddleware;
use crate::consumer::middleware::topic::FailureTopicMiddleware;
use crate::consumer::middleware::{FallibleHandler, HandlerMiddleware, LeafHandler};
use crate::consumer::partition::Runs;
use crate::consumer::wiring::runtime::{StartupServices, initialize_consumer};
use crate::consumer::wiring::{
    build_common_middleware, build_typed_state, cassandra_deps, memory_deps,
};
use crate::consumer::{Managers, ProsodyConsumer};
use crate::high_level::mode::Mode;
use crate::high_level::{ClientHandler, CodecSet};
use crate::peer::Router;
use crate::producer::{ProducerConfigurationBuilder, ProsodyProducer};
use crate::state_reader::ConsumerReaderBackend;
use crate::subsystem::SubsystemName;
use crate::telemetry::Telemetry;
use crate::{Codec, EventIdentity, EventType};
use std::sync::Arc;

impl<C: Codec> ProsodyConsumer<C>
where
    C::Payload: EventType + Clone,
{
    /// Creates a new `ProsodyConsumer` with a low-latency strategy.
    ///
    /// The failure topic uses the consumer's cluster and the producer's tuning.
    /// The low-latency strategy prioritizes throughput by quickly moving
    /// problematic messages to a failure topic instead of retrying
    /// indefinitely. This strategy:
    ///
    /// 1. First attempts to process the message with retries
    /// 2. If processing still fails, sends the message to a failure topic
    /// 3. Retries sending to the failure topic if that fails
    ///
    /// # Errors
    ///
    /// Returns a `ConsumerError` if the consumer creation fails.
    pub async fn low_latency_consumer<T>(
        setup: ConsumerSetup<'_>,
        low_latency_config: LowLatencyMiddlewareConfiguration,
        producer: &ProducerConfigurationBuilder,
        telemetry: Telemetry,
        handler: T,
    ) -> Result<Self, ConsumerError>
    where
        C::Payload: EventIdentity + Send + Sync + 'static,
        T: FallibleHandler<Payload = C::Payload> + Clone + Send + Sync + 'static,
    {
        Self::low_latency_consumer_with_response(
            setup,
            low_latency_config,
            producer,
            telemetry,
            LeafHandler::new(handler),
            NoResponses,
        )
        .await
    }

    /// Creates a low-latency consumer that answers requests and queries.
    /// The failure topic uses the consumer's cluster and the producer's tuning.
    ///
    /// # Errors
    ///
    /// Returns [`ConsumerError`] when another startup step fails.
    pub async fn low_latency_responding_consumer<T, R, RT: Router>(
        setup: ConsumerSetup<'_>,
        low_latency_config: LowLatencyMiddlewareConfiguration,
        producer: &ProducerConfigurationBuilder,
        telemetry: Telemetry,
        handler: T,
        router: &RT,
        subsystem: SubsystemName,
    ) -> Result<Self, ConsumerError>
    where
        C::Payload: EventIdentity + Send + Sync + 'static,
        T: ClientHandler<
                Payload = C::Payload,
                Codecs: CodecSet<C::Payload, T::Output, Message = C, Response = R>,
            > + Clone,
        T::Output: Sync + 'static,
        T::Error: Sync + 'static,
        R: Codec<Payload = T::Output>,
    {
        Self::low_latency_consumer_with_response(
            setup,
            low_latency_config,
            producer,
            telemetry,
            LeafHandler::new(handler),
            Responding::new(router, subsystem),
        )
        .await
    }

    async fn low_latency_consumer_with_response<T, RP>(
        setup: ConsumerSetup<'_>,
        low_latency_config: LowLatencyMiddlewareConfiguration,
        producer: &ProducerConfigurationBuilder,
        telemetry: Telemetry,
        handler: T,
        response: RP,
    ) -> Result<Self, ConsumerError>
    where
        C::Payload: EventIdentity + Send + Sync + 'static,
        T: FallibleHandler<Payload = C::Payload> + Clone + Send + Sync + 'static,
        RP: ResponsePolicy<T, C>,
    {
        let kafka = &setup.consumer.kafka;
        let cassandra = setup.trigger_store.cassandra(kafka)?;
        let config = producer
            .build(kafka)
            .map_err(|error| ConsumerError::FailureProducer(error.to_string()))?;
        let producer = ProsodyProducer::low_latency_producer(config, telemetry.sender())
            .map_err(|error| ConsumerError::FailureProducer(error.to_string()))?;

        match cassandra {
            None => {
                let deps = memory_deps(&setup);
                Self::low_latency_consumer_with_policy(
                    TypedConsumerSetup {
                        consumer: setup.consumer,
                        common: setup.common,
                        deps,
                        producer: None,
                    },
                    low_latency_config,
                    producer,
                    telemetry,
                    handler,
                    response,
                )
                .await
            }
            Some(config) => {
                let deps = cassandra_deps(&setup, config, response.request_subsystem()).await?;
                Self::low_latency_consumer_with_policy(
                    TypedConsumerSetup {
                        consumer: setup.consumer,
                        common: setup.common,
                        deps,
                        producer: None,
                    },
                    low_latency_config,
                    producer,
                    telemetry,
                    handler,
                    response,
                )
                .await
            }
        }
    }

    pub(crate) async fn low_latency_consumer_with_policy<T, B, RP>(
        setup: TypedConsumerSetup<'_, C, B>,
        low_latency_config: LowLatencyMiddlewareConfiguration,
        producer: ProsodyProducer<C>,
        telemetry: Telemetry,
        handler: T,
        response: RP,
    ) -> Result<Self, ConsumerError>
    where
        C::Payload: EventIdentity + Send + Sync + 'static,
        B: ConsumerReaderBackend<C>,
        T: FallibleHandler<Payload = C::Payload> + Clone + Send + Sync + 'static,
        RP: ResponsePolicy<T, C>,
    {
        let max_uncommitted = setup.validate(Mode::LowLatency)?;
        let (components, keyed_state, heartbeats) =
            build_typed_state(&setup, &response, &handler, None).await?;
        let retry = RetryMiddleware::new(low_latency_config.retry)?;
        let topic = FailureTopicMiddleware::new(
            low_latency_config.failure_topic,
            setup.consumer.group_id.clone(),
            producer,
        )?;
        let middleware = build_common_middleware::<_, C::Payload>(
            setup.common,
            setup.consumer,
            telemetry.clone(),
            components.dedup,
        )?
        .layer(retry.clone())
        .layer(topic)
        .layer(retry);
        let managers: Arc<Managers> = Arc::default();
        let requests = response.request_subsystem().cloned();
        let provider = middleware.with_provider(response.into_provider(handler));
        let providers = PartitionProviders {
            triggers: components.trigger,
            state: components.state,
            strategy: Runs::new(
                MaxUncommitted::new(setup.consumer, &setup.common.scheduler)
                    .run_length(&setup.common.scheduler),
            ),
        };
        let services = StartupServices {
            version: keyed_state.version.clone(),
            telemetry: &telemetry,
            heartbeats,
            managers: Arc::clone(&managers),
            owned: keyed_state.owned.clone(),
            scheduler: Some(&setup.common.scheduler),
            max_uncommitted,
        };
        initialize_consumer::<_, _, _, C, _>(
            setup.consumer,
            provider,
            providers,
            services,
            requests,
        )
        .await
    }
}
