//! Cassandra client construction and owner queries.

use super::{
    CassandraClientBackend, CassandraHighLevelClient, ClientHandler, ConsumerBuilders,
    HighLevelClientError, MessageCodec, MessageCodecError, Mode, RequestError, ResponseCodec,
    SubsystemName, SubsystemOutcomes, construction::new_with_backend,
};
use crate::peer::requester::{decode_success, validate_header};
use crate::peer::response::headers::RequestDeadline;
use crate::peer::{QueryHeader, QueryRequest, QueryResponse, ResponseError};
use crate::producer::ProducerError;
use crate::{
    Codec, EventIdentity, KafkaCluster, Topic,
    cassandra::{CassandraStore, config::CassandraConfiguration},
    producer::ProducerConfigurationBuilder,
    state_reader::StateReaderError,
};
use futures::{StreamExt, stream};
use std::time::Duration;
use tokio::time::{Instant, sleep_until};
use tonic::Code;

const QUERY_CONCURRENCY: usize = 16;

impl<T> CassandraHighLevelClient<T>
where
    T: ClientHandler,
    T::Payload: EventIdentity + Clone,
{
    /// Create a client that shares one Cassandra store and one Kafka cluster.
    /// Use a live cluster for all producers, readers and consumers.
    ///
    /// # Errors
    ///
    /// Returns an error when configuration or producer initialization fails.
    pub async fn new(
        cassandra: CassandraConfiguration,
        kafka: &KafkaCluster,
        mode: Mode,
        producer: &mut ProducerConfigurationBuilder,
        consumers: &ConsumerBuilders,
    ) -> Result<Self, HighLevelClientError<MessageCodecError<T>>> {
        kafka.require_live()?;
        let store = CassandraStore::new(&cassandra)
            .await
            .map_err(|error| StateReaderError::store(&error))?;
        new_with_backend(
            CassandraClientBackend::new(store),
            kafka,
            mode,
            producer,
            consumers,
        )
        .await
    }

    /// Calls each subsystem's query handler over gRPC. No query enters Kafka.
    /// All subsystems share one deadline. A timeout preserves completed
    /// responses.
    ///
    /// # Errors
    ///
    /// Returns [`RequestError`] for invalid arguments or a payload that fails
    /// to encode.
    #[tracing::instrument(skip_all, fields(%topic, targets = subsystems.len()), err(level = "warn"))]
    pub async fn query<'a, H>(
        &self,
        headers: H,
        topic: Topic,
        key: &str,
        payload: T::Payload,
        subsystems: &[SubsystemName],
        timeout: Duration,
    ) -> Result<SubsystemOutcomes<T::Output>, RequestError<MessageCodecError<T>>>
    where
        H: IntoIterator<Item = (&'a str, &'a str)> + Send,
        H::IntoIter: ExactSizeIterator + Send,
    {
        let deadline = RequestDeadline::after(timeout)
            .ok_or(RequestError::DeadlineOutOfRange)?
            .expires_at();
        if key.is_empty() {
            return Err(RequestError::EmptyKey);
        }
        if subsystems.is_empty() {
            return Err(RequestError::NoSubsystems);
        }
        let mut results = SubsystemOutcomes::with_capacity(subsystems.len());
        for name in subsystems {
            if results
                .insert(name.clone(), Err(ResponseError::Timeout))
                .is_some()
            {
                return Err(RequestError::DuplicateSubsystem { name: name.clone() });
            }
        }

        let headers = headers.into_iter();
        let mut fields = Vec::with_capacity(headers.len());
        for (name, value) in headers {
            validate_header(name)?;
            fields.push(QueryHeader {
                name: name.to_owned(),
                value: value.to_owned(),
            });
        }
        let request = &QueryRequest {
            key: key.to_owned(),
            headers: fields,
            format: MessageCodec::<T>::FORMAT_ID.to_owned(),
            payload: MessageCodec::<T>::with_cached_local(|codec| codec.serialize_bytes(payload))
                .map_err(ProducerError::Serialization)?,
            ..QueryRequest::default()
        };

        if Instant::now() >= deadline {
            return Ok(results);
        }
        let calls = stream::iter(&mut results).for_each_concurrent(
            QUERY_CONCURRENCY,
            |(target, result)| async move {
                *result = self
                    .router
                    .routes
                    .query(target, topic, request, deadline)
                    .await
                    .map_err(query_error)
                    .and_then(decode::<ResponseCodec<T>>);
            },
        );
        tokio::select! {
            biased;
            () = sleep_until(deadline) => (),
            () = calls => (),
        }
        Ok(results)
    }
}

fn query_error(code: Code) -> ResponseError {
    match code {
        Code::Cancelled | Code::DeadlineExceeded => ResponseError::Timeout,
        Code::FailedPrecondition => ResponseError::FormatMismatch,
        Code::OutOfRange => ResponseError::TooLarge,
        Code::InvalidArgument => ResponseError::Malformed,
        _ => ResponseError::Unavailable,
    }
}

fn decode<R: Codec>(reply: QueryResponse) -> Result<R::Payload, ResponseError> {
    if let Some(message) = reply.error {
        return Err(ResponseError::Handler { message });
    }
    decode_success::<R>(reply.format.as_bytes(), reply.payload)
}
