//! Builds the consumer of a subscription in the mode of its configuration.

use super::{
    ClientBackend, ClientHandler, HighLevelClientError, MessageCodec, MessageCodecError,
    ModeConfiguration, ProsodyConsumer, ProsodyProducer, ResponsePolicy, Telemetry, deps,
};
use crate::consumer::middleware::FallibleHandler;
use crate::consumer::{LowLatencyMiddlewareConfiguration, PipelineMiddlewareConfiguration};
use crate::producer::ProducerConfiguration;
use crate::state_reader::{ConsumerReaderBackend, StateReaderDependencies};
use crate::{EventIdentity, EventType};

/// Builds the consumer of `config` around `handler`. Returns the
/// configuration with the result, so a failed build can keep it.
pub(super) async fn build_consumer<T, B, L, RP>(
    config: ModeConfiguration,
    shared: StateReaderDependencies<MessageCodec<T>, B::Reader>,
    producer: ProsodyProducer<MessageCodec<T>>,
    producer_config: &ProducerConfiguration,
    telemetry: Telemetry,
    handler: L,
    response: RP,
) -> (
    Result<ProsodyConsumer<MessageCodec<T>>, HighLevelClientError<MessageCodecError<T>>>,
    ModeConfiguration,
)
where
    T: ClientHandler,
    T::Payload: EventIdentity + EventType + Clone,
    B: ClientBackend<MessageCodec<T>>,
    L: FallibleHandler<Payload = T::Payload> + Clone,
    B::Reader: ConsumerReaderBackend<MessageCodec<T>>,
    RP: ResponsePolicy<L, MessageCodec<T>>,
{
    let built =
        match &config {
            ModeConfiguration::Pipeline {
                consumer,
                retry,
                monopolization,
                defer,
                common,
            } => ProsodyConsumer::<MessageCodec<T>>::pipeline_consumer_with_policy::<
                L,
                B::Reader,
                RP,
            >(
                deps::consumer_setup::<MessageCodec<T>, B>(
                    consumer,
                    common,
                    &shared,
                    producer_config,
                    telemetry.sender(),
                ),
                PipelineMiddlewareConfiguration {
                    retry: retry.clone(),
                    monopolization: monopolization.clone(),
                    defer: defer.clone(),
                },
                telemetry,
                handler,
                response,
            )
            .await
            .map_err(Into::into),
            ModeConfiguration::LowLatency {
                consumer,
                retry,
                failure_topic,
                common,
            } => ProsodyConsumer::low_latency_consumer_with_policy::<L, B::Reader, RP>(
                deps::consumer_setup::<MessageCodec<T>, B>(
                    consumer,
                    common,
                    &shared,
                    producer_config,
                    telemetry.sender(),
                ),
                LowLatencyMiddlewareConfiguration {
                    retry: retry.clone(),
                    failure_topic: failure_topic.clone(),
                },
                producer,
                telemetry,
                handler,
                response,
            )
            .await
            .map_err(Into::into),
            ModeConfiguration::BestEffort { consumer, common } => {
                ProsodyConsumer::<MessageCodec<T>>::best_effort_consumer_with_policy::<
                    L,
                    B::Reader,
                    RP,
                >(
                    deps::consumer_setup::<MessageCodec<T>, B>(
                        consumer,
                        common,
                        &shared,
                        producer_config,
                        telemetry.sender(),
                    ),
                    telemetry,
                    handler,
                    response,
                )
                .await
                .map_err(Into::into)
            }
        };
    (built, config)
}
