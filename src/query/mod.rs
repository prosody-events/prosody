//! Dispatches read-only requests to the handler of a recovered partition.

mod context;

pub use context::{QueryContext, QuerySession};

use crate::consumer::middleware::defer::timer::store::cassandra::DeferredTimers;
use crate::consumer::partition::Assignment;
use crate::high_level::{ClientHandler, MessageCodec, ResponseCodec};
use crate::loader::KafkaLoader;
use crate::peer::{Call, Queries, QueryRequest, QueryResponse};
use crate::producer::ProsodyProducer;
use crate::producer::transaction::Ownership;
use crate::state::cassandra::CassandraCellResources;
use crate::state::registry::CollectionDefRegistry;
use crate::subsystem::SubsystemName;
use crate::timers::TimerManager;
use crate::timers::store::TriggerStoreProvider;
use crate::timers::store::cassandra::CassandraTriggerStoreProvider;
use crate::{Codec, ConsumerGroup, Key, Partition, SegmentId, Topic};
use std::sync::{Arc, OnceLock};
use tokio::sync::mpsc;
use tokio::task::JoinSet;
use tonic::Code;
use tracing::{Instrument, warn};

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
#[derive(Clone)]
pub(crate) struct Subscriptions {
    pub(crate) tx: mpsc::Sender<Owner>,
    /// Pipeline mode prepares this reader after state setup and before
    /// assignment.
    pub(crate) deferred: Arc<OnceLock<DeferredTimers>>,
}

pub(crate) struct Owner {
    pub(crate) group: ConsumerGroup,
    pub(crate) topic: Topic,
    pub(crate) partition: Partition,
    pub(crate) segment: SegmentId,
    pub(crate) cells: CassandraCellResources,
    pub(crate) registry: Arc<CollectionDefRegistry>,
    pub(crate) timers: TimerManager<Store>,
    pub(crate) deferred: Option<DeferredTimers>,
    pub(crate) assignment: Assignment,
}

pub(crate) fn subscribe<T: ClientHandler>(
    handler: T,
    producer: Arc<ProsodyProducer<MessageCodec<T>>>,
    loader: KafkaLoader<MessageCodec<T>>,
    routes: Queries,
    subsystem: SubsystemName,
) -> Subscriptions
where
    T::Payload: Clone,
{
    let (tx, mut rx) = mpsc::channel::<Owner>(16);
    tokio::spawn(async move {
        let handler = Arc::new(handler);
        while let Some(owner) = rx.recv().await {
            let assignment = owner.assignment.clone();
            let work = Arc::new(owner).serve(
                handler.clone(),
                producer.clone(),
                loader.clone(),
                routes.clone(),
                subsystem.clone(),
            );
            tokio::spawn(assignment.track(work));
        }
    });
    Subscriptions {
        tx,
        deferred: Arc::default(),
    }
}

impl Owner {
    async fn serve<T: ClientHandler>(
        self: Arc<Self>,
        handler: Arc<T>,
        producer: Arc<ProsodyProducer<MessageCodec<T>>>,
        loader: KafkaLoader<MessageCodec<T>>,
        routes: Queries,
        subsystem: SubsystemName,
    ) where
        T::Payload: Clone,
    {
        let (tx, mut rx) = mpsc::channel(16);
        let serve = routes.serve(
            subsystem,
            &self.group,
            self.topic,
            self.partition,
            producer,
            tx,
        );
        tokio::pin!(serve);
        let mut active = JoinSet::new();
        loop {
            tokio::select! {
                biased;
                () = self.assignment.revoked() => break,
                () = &mut serve => break,
                _ = active.join_next(), if !active.is_empty() => (),
                call = rx.recv(), if active.len() < 16 => {
                    let Some(Call { request, mut reply, span }) = call else { break };
                    let (owner, handler, loader) = (self.clone(), handler.clone(), loader.clone());
                    active.spawn(async move {
                        tokio::select! {
                            biased;
                            () = owner.assignment.revoked() => (),
                            () = reply.closed() => (),
                            result = owner.dispatch(&*handler, loader, request).instrument(span) => {
                                let _ = reply.send(result);
                            }
                        }
                    });
                }
            }
        }
        active.shutdown().await;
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
        if request.format != MessageCodec::<T>::FORMAT_ID {
            return Err(Code::FailedPrecondition);
        }
        let payload =
            MessageCodec::<T>::with_cached_local(|codec| codec.deserialize_bytes(request.payload))
                .map_err(|_| Code::InvalidArgument)?;
        let query = Query {
            topic: self.topic,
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
        match result {
            Ok(output) => Ok(QueryResponse {
                payload: ResponseCodec::<T>::with_cached_local(|codec| {
                    codec.serialize_bytes(output)
                })
                .map_err(|_| Code::Internal)?,
                format: ResponseCodec::<T>::FORMAT_ID.to_owned(),
                error: None,
            }),
            Err(error) => {
                warn!(%error, topic=%self.topic, partition=self.partition,"Query handler failed");
                Ok(QueryResponse {
                    error: Some(error.to_string()),
                    ..QueryResponse::default()
                })
            }
        }
    }
}
