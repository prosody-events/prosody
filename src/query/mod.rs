//! Dispatches read-only requests to the handler of a recovered partition.

mod context;

pub use context::{QueryContext, QuerySession};

use crate::consumer::middleware::defer::timer::store::cassandra::DeferredTimers;
use crate::high_level::{ClientHandler, MessageCodec, ResponseCodec};
use crate::loader::KafkaLoader;
use crate::peer::{Call, Queries, QueryOutcome, QueryRequest, QueryResponse, QuerySuccess};
use crate::producer::transaction::Ownership;
use crate::state::cassandra::CassandraCellResources;
use crate::state::registry::CollectionDefRegistry;
use crate::subsystem::SubsystemName;
use crate::timers::TimerManager;
use crate::timers::store::TriggerStoreProvider;
use crate::timers::store::cassandra::CassandraTriggerStoreProvider;
use crate::{Codec, ConsumerGroup, Key, SegmentId, Topic};
use bytes::Bytes;
use opentelemetry::context::FutureExt;
use rdkafka::ClientConfig;
use std::sync::Arc;
use tokio::sync::mpsc;
use tonic::Code;
use tracing::{Instrument, error, warn};

/// A request for one key. The owner receives it directly over gRPC.
pub struct Query<P> {
    /// Topic of the partition.
    pub topic: Topic,
    /// Key that scopes all reads.
    pub key: Key,
    /// Application headers in caller order.
    pub headers: Vec<(String, String)>,
    /// Decoded request.
    pub payload: P,
}

pub(crate) type Store = <CassandraTriggerStoreProvider as TriggerStoreProvider>::Store;

pub(crate) struct Readers<C: Codec> {
    pub(crate) loader: KafkaLoader<C>,
    pub(crate) deferred: Option<DeferredTimers>,
}

#[derive(Clone)]
pub(crate) struct Subscriptions {
    pub(crate) tx: mpsc::Sender<Owner>,
    pub(crate) deferred: Option<DeferredTimers>,
}

pub(crate) struct Owner {
    pub(crate) group: ConsumerGroup,
    pub(crate) segment: SegmentId,
    pub(crate) cells: CassandraCellResources,
    pub(crate) registry: Arc<CollectionDefRegistry>,
    pub(crate) timers: TimerManager<Store>,
    pub(crate) deferred: Option<DeferredTimers>,
}

pub(crate) fn subscribe<T: ClientHandler>(
    handler: T,
    kafka: ClientConfig,
    Readers { loader, deferred }: Readers<MessageCodec<T>>,
    routes: Queries,
    subsystem: SubsystemName,
) -> Subscriptions
where
    T::Payload: Clone,
{
    let kafka = Arc::new(kafka);
    let (tx, mut rx) = mpsc::channel::<Owner>(16);
    tokio::spawn(async move {
        let handler = Arc::new(handler);
        while let Some(owner) = rx.recv().await {
            let owner = Arc::new(owner);
            let work = owner.clone().serve(
                handler.clone(),
                kafka.clone(),
                loader.clone(),
                routes.clone(),
                subsystem.clone(),
            );
            tokio::spawn(owner.timers.assignment().track(work));
        }
    });
    Subscriptions { tx, deferred }
}

impl Owner {
    async fn serve<T: ClientHandler>(
        self: Arc<Self>,
        handler: Arc<T>,
        kafka: Arc<ClientConfig>,
        loader: KafkaLoader<MessageCodec<T>>,
        routes: Queries,
        subsystem: SubsystemName,
    ) where
        T::Payload: Clone,
    {
        let (tx, mut rx) = mpsc::channel(16);
        let (topic, partition) = self.timers.partition();
        let assignment = self.timers.assignment();
        let serve = routes.serve(subsystem, &self.group, topic, partition, kafka, tx);
        tokio::pin!(serve);
        loop {
            tokio::select! {
                biased;
                () = assignment.revoked() => break,
                () = &mut serve => break,
                call = rx.recv() => {
                    let Some(Call { request, mut reply, span, context }) = call else { break };
                    let (owner, handler, loader) = (self.clone(), handler.clone(), loader.clone());
                    tokio::spawn(assignment.track(async move {
                        tokio::select! {
                            biased;
                            () = owner.timers.assignment().revoked() => (),
                            () = reply.closed() => (),
                            result = owner.dispatch(&*handler, loader, request).instrument(span).with_context(context) => {
                                let _ = reply.send(result);
                            }
                        }
                    }));
                }
            }
        }
    }

    async fn dispatch<T: ClientHandler>(
        self: &Arc<Self>,
        handler: &T,
        loader: KafkaLoader<MessageCodec<T>>,
        request: QueryRequest,
    ) -> Result<QueryResponse, Code>
    where
        T::Payload: Clone,
    {
        if request.format != MessageCodec::<T>::FORMAT_ID.as_bytes() {
            return Err(Code::FailedPrecondition);
        }
        let payload =
            MessageCodec::<T>::with_cached_local(|codec| codec.deserialize_bytes(request.payload))
                .map_err(|_| Code::InvalidArgument)?;
        let (topic, partition) = self.timers.partition();
        let query = Query {
            topic,
            key: Key::from(request.key),
            headers: request
                .headers
                .into_iter()
                .map(|h| (h.name, h.value))
                .collect(),
            payload,
        };
        let result = {
            let (context, _guard) = QueryContext::new(self, query.key.clone(), loader);
            handler.on_query(context, query).await
        };
        let outcome = match result {
            Ok(output) => QueryOutcome::Success(QuerySuccess {
                format: Bytes::from_static(ResponseCodec::<T>::FORMAT_ID.as_bytes()),
                payload: ResponseCodec::<T>::with_cached_local(|codec| {
                    codec.serialize_bytes(output)
                })
                .map_err(|error| {
                    error!(%error, %topic, partition, "Cannot encode the query response");
                    Code::Internal
                })?,
            }),
            Err(error) => {
                warn!(%error, %topic, partition, "Query handler failed");
                QueryOutcome::Error(error.to_string())
            }
        };
        Ok(QueryResponse {
            outcome: Some(outcome),
        })
    }
}
