//! The pipeline mode: retry, defer, and monopolization middleware layered
//! outside the common block.

use super::{NoResponses, Responding, ResponsePolicy};
use crate::consumer::config::startup::MaxUncommitted;
use crate::consumer::config::{
    CommonConfiguration, ConsumerConfiguration, ConsumerSetup, PipelineMiddlewareConfiguration,
    TypedConsumerSetup,
};
use crate::consumer::error::ConsumerError;
use crate::consumer::kafka_context::{Handlers, PartitionProviders};
use crate::consumer::middleware::deduplication::DeduplicationStoreProvider;
use crate::consumer::middleware::defer::message::store::MessageDeferStoreProvider;
use crate::consumer::middleware::defer::timer::store::TimerDeferStoreProvider;
use crate::consumer::middleware::defer::{
    DeferConfiguration, FailureTracker, MessageDeferMiddleware, TimerDeferMiddleware,
};
use crate::consumer::middleware::monopolization::MonopolizationMiddleware;
use crate::consumer::middleware::retry::RetryMiddleware;
use crate::consumer::middleware::{FallibleHandler, HandlerMiddleware, LeafHandler};
use crate::consumer::partition::Runs;
use crate::consumer::wiring::runtime::{StartupServices, initialize_consumer};
use crate::consumer::wiring::{
    build_common_middleware, build_typed_state, cassandra_deps, memory_deps,
};
use crate::consumer::{Managers, ProsodyConsumer};
use crate::heartbeat::HeartbeatRegistry;
use crate::high_level::config::TriggerStoreConfiguration;
use crate::high_level::mode::Mode;
use crate::loader::MessageLoader;
use crate::peer::Router;
use crate::state::fjall::OwnedPartitions;
use crate::state::manager::{PartitionStateManager, PartitionStateProvider};
use crate::state::session::EventSession;
use crate::state_reader::ConsumerReaderBackend;
use crate::subsystem::SubsystemName;
use crate::telemetry::Telemetry;
use crate::timers::store::{TriggerStore, TriggerStoreProvider};
use crate::{Codec, EventIdentity, EventType};
use std::sync::Arc;

/// Everything any concrete backend needs to finish a pipeline consumer.
struct PipelineMiddlewareStack {
    consumer_config: ConsumerConfiguration,
    defer_config: DeferConfiguration,
    common_config: CommonConfiguration,
    failure_tracker: FailureTracker,
    monopolization_middleware: MonopolizationMiddleware,
    retry_middleware: RetryMiddleware,
    heartbeats: HeartbeatRegistry,
    telemetry: Telemetry,
    owned: OwnedPartitions,
    max_uncommitted: MaxUncommitted,
}

impl PipelineMiddlewareStack {
    async fn into_consumer<T, MP, TP, DP, PP, SP, L, C, RP>(
        self,
        message_defer_middleware: MessageDeferMiddleware<MP, L, FailureTracker>,
        timer_provider: TP,
        dedup_provider: DP,
        partition_providers: PartitionProviders<PP, SP, Option<Runs>>,
        handler: T,
        response: RP,
    ) -> Result<ProsodyConsumer<C>, ConsumerError>
    where
        T: FallibleHandler<Payload = C::Payload> + Clone + Send + Sync + 'static,
        MP: MessageDeferStoreProvider,
        TP: TimerDeferStoreProvider,
        DP: DeduplicationStoreProvider,
        PP: TriggerStoreProvider<Store: TriggerStore<Queue = TP::Store>>,
        SP: PartitionStateProvider<PP::Store>,
        <SP::Manager as PartitionStateManager>::Session:
            EventSession<Loader: MessageLoader<Payload = C::Payload>>,
        L: MessageLoader<Payload = C::Payload> + 'static,
        C: Codec,
        C::Payload: Send + Sync + 'static + EventIdentity + EventType + Clone,
        RP: ResponsePolicy<T>,
    {
        let timer_defer_middleware = TimerDeferMiddleware::new(
            self.defer_config,
            timer_provider,
            self.failure_tracker,
            &self.consumer_config,
            &self.telemetry,
        );

        let version: Arc<str> = Arc::from(self.common_config.dedup.version.as_str());

        // This stack runs outer→inner as:
        //
        //   retry → message_defer → timer_defer → monopolization
        //     → dedup → common(cancellation → scheduler → timeout
        //     → telemetry) → handler
        //
        // See `build_common_middleware` for what the common block owns. Two
        // placements here are required for correctness. Retry stays OUTERMOST
        // so every attempt is a fresh dispatch. The dedup filter sits INSIDE
        // message-defer so a deferred reload's duplicate check sees the reload
        // identity override.
        let common_middleware = build_common_middleware::<_, C::Payload>(
            &self.common_config,
            &self.consumer_config,
            self.telemetry.clone(),
            dedup_provider,
        )?;
        let middleware = common_middleware
            .layer(self.monopolization_middleware)
            .layer(timer_defer_middleware)
            .layer(message_defer_middleware)
            .layer(self.retry_middleware);
        let managers: Arc<Managers> = Arc::default();
        let requests = response.request_subsystem().cloned();
        let provider = middleware.with_provider(response.into_provider(handler));
        let services = StartupServices {
            version,
            telemetry: &self.telemetry,
            heartbeats: self.heartbeats,
            managers: Arc::clone(&managers),
            owned: self.owned,
            scheduler: Some(&self.common_config.scheduler),
            max_uncommitted: self.max_uncommitted,
        };
        // Preparation is the last fallible step of this mode: no `?` after it
        // could drop a served listener.
        initialize_consumer::<_, _, _, C, _>(
            &self.consumer_config,
            Handlers {
                provider,
                queue: |retry| Some(&retry.handler.handler.store),
            },
            partition_providers,
            services,
            requests,
        )
        .await
    }
}

impl<C: Codec> ProsodyConsumer<C>
where
    C::Payload: EventType + Clone,
{
    /// Creates a new `ProsodyConsumer` with a retry strategy for pipeline
    /// processing.
    ///
    /// Pipeline processing emphasizes reliability with automatic retries on
    /// failure. Messages that fail processing will be retried with
    /// exponential backoff. A transient error retries without a limit, and a
    /// permanent error gives up on the message. Monopolization detection,
    /// when its configuration turns it on, stops one key from using most of
    /// the processing time.
    ///
    /// # Errors
    ///
    /// Returns a `ConsumerError` if the consumer creation fails.
    pub async fn pipeline_consumer<T>(
        setup: ConsumerSetup<'_>,
        pipeline_config: PipelineMiddlewareConfiguration,
        telemetry: Telemetry,
        handler: T,
    ) -> Result<Self, ConsumerError>
    where
        C::Payload: EventIdentity,
        T: FallibleHandler<Payload = C::Payload> + Clone + Send + Sync + 'static,
    {
        Self::pipeline_consumer_with_response(
            setup,
            pipeline_config,
            telemetry,
            LeafHandler::new(handler),
            NoResponses,
        )
        .await
    }

    /// Creates a pipeline consumer that answers requests.
    ///
    /// # Errors
    ///
    /// Returns [`ConsumerError`] when another startup step fails.
    pub async fn pipeline_responding_consumer<T, R, RT: Router>(
        setup: ConsumerSetup<'_>,
        pipeline_config: PipelineMiddlewareConfiguration,
        telemetry: Telemetry,
        handler: T,
        router: &RT,
        subsystem: SubsystemName,
    ) -> Result<Self, ConsumerError>
    where
        C::Payload: EventIdentity,
        T: FallibleHandler<Payload = C::Payload> + Clone + Send + Sync + 'static,
        T::Output: Sync + 'static,
        T::Error: Sync + 'static,
        R: Codec<Payload = T::Output>,
    {
        Self::pipeline_consumer_with_response(
            setup,
            pipeline_config,
            telemetry,
            LeafHandler::new(handler),
            Responding::<R, _>::new(router, subsystem),
        )
        .await
    }

    async fn pipeline_consumer_with_response<T, RP>(
        setup: ConsumerSetup<'_>,
        pipeline_config: PipelineMiddlewareConfiguration,
        telemetry: Telemetry,
        handler: T,
        response: RP,
    ) -> Result<Self, ConsumerError>
    where
        C::Payload: EventIdentity,
        T: FallibleHandler<Payload = C::Payload> + Clone + Send + Sync + 'static,
        RP: ResponsePolicy<T>,
    {
        match (setup.consumer.mock, setup.trigger_store) {
            (true, _) | (false, TriggerStoreConfiguration::InMemory) => {
                let deps = memory_deps(&setup);
                Self::pipeline_consumer_with_policy(
                    TypedConsumerSetup {
                        consumer: setup.consumer,
                        common: setup.common,
                        deps,
                        producer: None,
                    },
                    pipeline_config,
                    telemetry,
                    handler,
                    response,
                )
                .await
            }
            (false, TriggerStoreConfiguration::Cassandra(config)) => {
                let deps = cassandra_deps(&setup, config, response.request_subsystem()).await?;
                Self::pipeline_consumer_with_policy(
                    TypedConsumerSetup {
                        consumer: setup.consumer,
                        common: setup.common,
                        deps,
                        producer: None,
                    },
                    pipeline_config,
                    telemetry,
                    handler,
                    response,
                )
                .await
            }
        }
    }

    pub(crate) async fn pipeline_consumer_with_policy<T, B, RP>(
        setup: TypedConsumerSetup<'_, C, B>,
        pipeline_config: PipelineMiddlewareConfiguration,
        telemetry: Telemetry,
        handler: T,
        response: RP,
    ) -> Result<Self, ConsumerError>
    where
        C::Payload: EventIdentity + Send + Sync + 'static,
        B: ConsumerReaderBackend<C>,
        T: FallibleHandler<Payload = C::Payload> + Clone + Send + Sync + 'static,
        RP: ResponsePolicy<T>,
    {
        let PipelineMiddlewareConfiguration {
            retry,
            monopolization,
            defer,
        } = pipeline_config;
        let (components, keyed_state, heartbeats, max_uncommitted) =
            build_typed_state(&setup, Mode::Pipeline).await?;
        let (messages, timers) = setup
            .deps
            .backend()
            .defer_providers(defer.store_cache_size, setup.consumer.timer_spans)
            .await?;
        let failure_tracker = FailureTracker::new(
            defer.failure_window,
            defer.failure_threshold,
            &telemetry,
            &heartbeats,
        );
        let stack = PipelineMiddlewareStack {
            consumer_config: setup.consumer.clone(),
            defer_config: defer.clone(),
            common_config: setup.common.clone(),
            failure_tracker: failure_tracker.clone(),
            monopolization_middleware: MonopolizationMiddleware::new(&monopolization, &telemetry)?,
            retry_middleware: RetryMiddleware::new(retry)?,
            heartbeats,
            telemetry,
            owned: keyed_state.owned,
            max_uncommitted,
        };
        let message_defer = MessageDeferMiddleware::new(
            defer,
            setup.consumer,
            messages,
            failure_tracker,
            components.loader,
            &setup.common.dedup.version,
            &stack.telemetry,
        )?;
        stack
            .into_consumer::<_, _, _, _, _, _, _, C, _>(
                message_defer,
                timers,
                components.dedup,
                PartitionProviders {
                    triggers: components.trigger,
                    state: components.state,
                    strategy: Runs::new(
                        MaxUncommitted::new(setup.consumer, &setup.common.scheduler)
                            .run_length(&setup.common.scheduler),
                    ),
                },
                handler,
                response,
            )
            .await
    }
}
