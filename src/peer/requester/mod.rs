//! Kafka requests and direct queries share one result type per subsystem.

mod collect;
mod error;
pub use error::{RequestError, ResponseError};
pub(crate) mod registry;
mod telemetry;

use self::collect::collect;
use self::registry::PendingRegistry;
use self::telemetry::record_request_error;
use crate::peer::response::RequestId;
use crate::peer::response::headers::{
    ID_TEXT_LEN, RESPONSE_AWAITED_HEADER, RESPONSE_DEADLINE_HEADER, RESPONSE_PEER_HEADER,
    RESPONSE_REQUEST_ID_HEADER, RequestDeadline, id_text, is_reserved,
};
use crate::peer::router::PeerId;
use crate::peer::{Queries, QueryHeader, QueryRequest};
use crate::producer::{ProducerError, ProsodyProducer};
use crate::record::RecordId;
use crate::subsystem::SubsystemName;
use crate::{Codec, EventIdentity, Topic};
use bytes::Bytes;
use opentelemetry_semantic_conventions::attribute::MESSAGING_MESSAGE_CONVERSATION_ID;
use rdkafka::message::{Header, OwnedHeaders};
use std::collections::HashMap;
use std::error::Error;
use std::future::Future;
use std::marker::PhantomData;
use std::sync::Arc;
use std::time::Duration;
use tokio::time::Instant;
use tracing::field::{Empty, display};
use tracing::{Span, instrument};
use uuid::Uuid;

#[cfg(test)]
mod tests;

/// Reserved headers that occur exactly once in every request.
const RESERVED_SINGLETONS: usize = 3;

/// One outcome for each requested subsystem.
///
/// The keys are canonical subsystem names. The map contains one entry for
/// every accepted subsystem, including an explicit timeout for no response.
pub type SubsystemOutcomes<T> = HashMap<SubsystemName, Result<T, ResponseError>>;

/// Sends requests and returns one outcome per subsystem.
pub struct ProsodyRequester<C: Codec, R: Codec> {
    producer: ProsodyProducer<C>,
    peer: PeerId,
    queries: Option<Queries>,
    registry: Arc<PendingRegistry>,
    _response: PhantomData<fn() -> R>,
}

impl<C: Codec, R: Codec> ProsodyRequester<C, R> {
    /// Creates a requester for one peer and one response codec.
    pub(crate) fn new(
        producer: ProsodyProducer<C>,
        peer: PeerId,
        queries: Option<Queries>,
        registry: Arc<PendingRegistry>,
    ) -> Self {
        Self {
            producer,
            peer,
            queries,
            registry,
            _response: PhantomData,
        }
    }

    /// Calls each subsystem's query handler over gRPC. No query enters Kafka.
    /// All subsystems share one deadline. A timeout preserves completed
    /// responses.
    ///
    /// # Errors
    ///
    /// Returns [`RequestError`] for invalid arguments or a payload that fails
    /// to encode.
    #[instrument(
        skip_all,
        fields(
            otel.kind = "client",
            %topic, %key,
            subsystems = subsystems.len() as i64,
            requester.id = %self.peer,
            request.outcome = Empty,
            request.latency_ms = Empty,
            responses.received = Empty,
            responses.succeeded = Empty,
            responses.failed = Empty,
            responses.missing = Empty,
            responses.errors = Empty,
            error.type = Empty,
        ),
        err(level = "warn")
    )]
    pub async fn query<'a, H>(
        &self,
        headers: H,
        topic: Topic,
        key: &str,
        payload: C::Payload,
        subsystems: &[SubsystemName],
        timeout: Duration,
    ) -> Result<SubsystemOutcomes<R::Payload>, RequestError<C::Error>>
    where
        H: IntoIterator<Item = (&'a str, &'a str)> + Send,
        H::IntoIter: ExactSizeIterator + Send,
    {
        let started = Instant::now();
        let collected = async {
            let deadline = started
                .checked_add(timeout)
                .ok_or(RequestError::DeadlineOutOfRange)?;
            if key.is_empty() {
                return Err(RequestError::EmptyKey);
            }
            self.registry.check_admission(subsystems)?;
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
                format: Bytes::from_static(C::FORMAT_ID.as_bytes()),
                payload: C::with_cached_local(|codec| codec.serialize_bytes(payload))
                    .map_err(ProducerError::Serialization)?,
                ..QueryRequest::default()
            };

            if Instant::now() < deadline {
                if let Some(routes) = &self.queries {
                    collect::queries::<R>(routes, topic, request, deadline, &mut results).await;
                } else {
                    for result in results.values_mut() {
                        *result = Err(ResponseError::Unavailable);
                    }
                }
            }
            Ok(results)
        }
        .await;
        // A rejected query has no wait to measure.
        match &collected {
            Ok(_) => telemetry::record(&self.registry.metrics().query_latency, started, &collected),
            Err(error) => record_request_error(error),
        }
        collected
    }

    /// Sends one request and waits for one answer per subsystem.
    ///
    /// A complete response set still waits for Kafka to report delivery. This
    /// preserves the producer's telemetry.
    ///
    /// The span is named for the function, exactly as
    /// [`ProsodyProducer::send`] is, and it covers the whole wait. A client
    /// span covers a request and its response together, so nothing opens a
    /// second span for the answer arriving. The produce nests inside it.
    ///
    /// # Errors
    ///
    /// Returns [`RequestError`] for invalid arguments, a produce failure, or
    /// shutdown.
    pub async fn request<'a, H, V>(
        &self,
        headers: H,
        topic: Topic,
        key: &str,
        payload: C::Payload,
        subsystems: &[SubsystemName],
        timeout: Duration,
    ) -> Result<SubsystemOutcomes<V>, RequestError<C::Error>>
    where
        H: IntoIterator<Item = (&'a str, &'a str)> + Send,
        H::IntoIter: ExactSizeIterator + Send,
        C::Payload: EventIdentity,
        R: Codec<Payload = V>,
    {
        let record_headers = request_headers(headers, subsystems.len())?;
        self.request_prepared(
            record_headers,
            topic,
            key,
            subsystems,
            timeout,
            |record_headers, id| async move {
                self.producer
                    .send_owned(record_headers, topic, key, |_| id, payload)
                    .await
            },
        )
        .await
    }

    /// Sends one excise request and waits for one answer per subsystem.
    ///
    /// # Errors
    ///
    /// Returns [`RequestError`] for invalid arguments, a produce failure, or
    /// shutdown.
    pub async fn request_excise<'a, H, V>(
        &self,
        headers: H,
        topic: Topic,
        key: &str,
        subsystems: &[SubsystemName],
        timeout: Duration,
    ) -> Result<SubsystemOutcomes<V>, RequestError<C::Error>>
    where
        H: IntoIterator<Item = (&'a str, &'a str)> + Send,
        H::IntoIter: ExactSizeIterator + Send,
        C::Payload: EventIdentity,
        R: Codec<Payload = V>,
    {
        let record_headers = request_headers(headers, subsystems.len())?;
        self.request_prepared(
            record_headers,
            topic,
            key,
            subsystems,
            timeout,
            |record_headers, id| async move {
                self.producer
                    .excise_owned(record_headers, topic, key, id)
                    .await
            },
        )
        .await
    }

    #[instrument(
        name = "request",
        skip_all,
        fields(
            otel.kind = "client",
            messaging.system = "kafka",
            messaging.operation.name = "request",
            messaging.operation.type = "request",
            messaging.destination.name = topic.as_ref(),
            messaging.kafka.message.key = %key,
            messaging.message.conversation_id = Empty,
            topic = topic.as_ref(),
            key = %key,
            requester.id = %self.peer,
            request.id = Empty,
            request.outcome = Empty,
            request.latency_ms = Empty,
            responses.received = Empty,
            responses.succeeded = Empty,
            responses.failed = Empty,
            responses.missing = Empty,
            responses.errors = Empty,
            error.type = Empty,
            subsystems = subsystems.len() as i64,
        ),
        err(level = "warn")
    )]
    async fn request_prepared<V, F, Fut>(
        &self,
        mut record_headers: OwnedHeaders,
        topic: Topic,
        key: &str,
        subsystems: &[SubsystemName],
        timeout: Duration,
        produce: F,
    ) -> Result<SubsystemOutcomes<V>, RequestError<C::Error>>
    where
        C::Payload: EventIdentity,
        R: Codec<Payload = V>,
        F: FnOnce(OwnedHeaders, RecordId) -> Fut,
        Fut: Future<Output = Result<(), ProducerError<C::Error>>>,
    {
        // The two id texts are declared before the header list, so they outlive
        // the borrows the list holds on them.
        let mut request_buf = [0_u8; ID_TEXT_LEN];
        let mut peer_buf = [0_u8; ID_TEXT_LEN];
        let mut deadline_buf = itoa::Buffer::new();

        let deadline = RequestDeadline::after(timeout).ok_or_else(|| {
            record_request_error(&RequestError::<C::Error>::DeadlineOutOfRange);
            RequestError::DeadlineOutOfRange
        })?;
        let registration = self
            .registry
            .register(subsystems, deadline)
            .inspect_err(|error| {
                record_request_error(error);
            })?;
        Span::current().record("request.id", display(registration.id()));
        Span::current().record(
            MESSAGING_MESSAGE_CONVERSATION_ID,
            display(registration.id()),
        );

        record_headers = append_request_headers(
            record_headers,
            (registration.id(), &mut request_buf),
            (self.peer, &mut peer_buf),
            (deadline, &mut deadline_buf),
            subsystems,
        );

        // A request record's identity is its payload's event id, else its
        // request id. A request is never sent again, so a payload without an
        // event id gives each request a new identity.
        let id = RecordId::from(Uuid::from(registration.id()));
        let started = Instant::now();
        let produce = produce(record_headers, id);
        let collected = collect::<R, _, _>(registration, subsystems, produce).await;
        telemetry::record(
            &self.registry.metrics().request_latency,
            started,
            &collected,
        );
        collected
    }
}

fn request_headers<'name, 'value, H, E>(
    headers: H,
    subsystem_count: usize,
) -> Result<OwnedHeaders, RequestError<E>>
where
    H: IntoIterator<Item = (&'name str, &'value str)>,
    H::IntoIter: ExactSizeIterator,
    E: Error,
{
    let headers = headers.into_iter();
    let capacity = headers
        .len()
        .saturating_add(subsystem_count)
        .saturating_add(RESERVED_SINGLETONS + 1);
    let mut owned = OwnedHeaders::new_with_capacity(capacity);
    for (name, value) in headers {
        validate_header(name)?;
        owned = insert_header(owned, name, value);
    }
    Ok(owned)
}

fn validate_header<E: Error>(name: &str) -> Result<(), RequestError<E>> {
    if is_reserved(name) {
        return Err(RequestError::ReservedHeader {
            name: name.to_owned(),
        });
    }
    Ok(())
}

/// Appends the reserved headers that tell a responder where to answer.
fn append_request_headers<'a>(
    mut headers: OwnedHeaders,
    request: (RequestId, &'a mut [u8; ID_TEXT_LEN]),
    peer: (PeerId, &'a mut [u8; ID_TEXT_LEN]),
    deadline: (RequestDeadline, &'a mut itoa::Buffer),
    subsystems: &'a [SubsystemName],
) -> OwnedHeaders {
    let (request, request_buf) = request;
    let (peer, peer_buf) = peer;
    let (deadline, deadline_buf) = deadline;
    headers = insert_header(
        headers,
        RESPONSE_REQUEST_ID_HEADER,
        id_text(request.into(), request_buf),
    );
    headers = insert_header(
        headers,
        RESPONSE_PEER_HEADER,
        id_text(peer.into(), peer_buf),
    );
    headers = insert_header(
        headers,
        RESPONSE_DEADLINE_HEADER,
        deadline.text(deadline_buf),
    );
    for subsystem in subsystems {
        headers = insert_header(headers, RESPONSE_AWAITED_HEADER, subsystem.as_str());
    }
    headers
}

fn insert_header(headers: OwnedHeaders, key: &str, value: &str) -> OwnedHeaders {
    headers.insert(Header {
        key,
        value: Some(value.as_bytes()),
    })
}
