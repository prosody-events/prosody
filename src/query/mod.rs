//! Dispatches read-only requests to the handler of a recovered partition.

mod context;

pub use context::{QueryContext, QuerySession};

use crate::consumer::partition::Assignment;
use crate::high_level::{ClientHandler, MessageCodec, ResponseCodec};
use crate::loader::KafkaLoader;
use crate::peer::{Call, Queries, QueryReply, QueryRequest};
use crate::producer::transaction::Ownership;
use crate::state::cassandra::CassandraCellResources;
use crate::state::registry::CollectionDefRegistry;
use crate::state_reader::PartitionCount;
use crate::subsystem::SubsystemName;
use crate::timers::TimerManager;
use crate::timers::store::TriggerStoreProvider;
use crate::timers::store::cassandra::CassandraTriggerStoreProvider;
use crate::{Codec, Key, Partition, SegmentId, Topic};
use std::sync::Arc;
use tokio::sync::mpsc;
use tokio::task::JoinSet;
use tonic::Code;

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
pub(crate) type Subscriptions = mpsc::Sender<Owner>;

pub(crate) struct Owner {
    pub(crate) topic: Topic,
    pub partition: Partition,
    pub count: PartitionCount,
    pub segment: SegmentId,
    pub cells: CassandraCellResources,
    pub registry: Arc<CollectionDefRegistry>,
    pub timers: TimerManager<Store>,
    pub assignment: Assignment,
}

pub(crate) fn subscribe<T: ClientHandler>(
    handler: T,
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
                loader.clone(),
                routes.clone(),
                subsystem.clone(),
            );
            tokio::spawn(assignment.track(work));
        }
    });
    tx
}

impl Owner {
    async fn serve<T: ClientHandler>(
        self: Arc<Self>,
        handler: Arc<T>,
        loader: KafkaLoader<MessageCodec<T>>,
        routes: Queries,
        subsystem: SubsystemName,
    ) where
        T::Payload: Clone,
    {
        let (tx, mut rx) = mpsc::channel(16);
        let serve = routes.serve(subsystem, self.topic, self.partition, self.count, tx);
        tokio::pin!(serve);
        let mut active = JoinSet::new();
        loop {
            tokio::select! {
                biased;
                () = self.assignment.revoked() => break,
                () = &mut serve => break,
                _ = active.join_next(), if !active.is_empty() => (),
                call = rx.recv(), if active.len() < 16 => {
                    let Some(Call { request, mut reply }) = call else { break };
                    let (owner, handler, loader) = (self.clone(), handler.clone(), loader.clone());
                    active.spawn(async move {
                        tokio::select! {
                            biased;
                            () = owner.assignment.revoked() => (),
                            () = reply.closed() => (),
                            result = owner.dispatch(&*handler, loader, request) => {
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
    ) -> Result<QueryReply, Code>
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
            let (context, _guard) = QueryContext::new(self.clone(), query.key.clone(), loader);
            handler.on_query(context, query).await
        };
        match result {
            Ok(output) => Ok(QueryReply {
                payload: ResponseCodec::<T>::with_cached_local(|codec| {
                    codec.serialize_bytes(output)
                })
                .map_err(|_| Code::Internal)?,
                format: ResponseCodec::<T>::FORMAT_ID.to_owned(),
                error: None,
            }),
            Err(error) => Ok(QueryReply {
                error: Some(error.to_string()),
                ..QueryReply::default()
            }),
        }
    }
}
