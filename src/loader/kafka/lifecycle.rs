//! The lifecycle of the poll thread. The first load that misses the cache
//! starts the thread. A stop or the drop of the last loader handle ends it.

use super::worker::poll_loop;
use super::{KafkaLoaderError, LoaderConfiguration, LogContext, Request};
use crate::Codec;
use crate::heartbeat::HeartbeatRegistry;
use futures::FutureExt;
use futures::future::Shared;
use rdkafka::config::ClientConfig;
use rdkafka::consumer::BaseConsumer;
use rdkafka::error::KafkaError;
use std::mem::replace;
use std::sync::Arc;
use std::sync::mpsc::{SyncSender, TrySendError, sync_channel};
use std::thread;
use tokio::sync::oneshot;
use tracing::debug;

/// Completes when the poll thread ends. It yields `Ok` after a clean end and
/// an error after a panic.
pub(super) type Ended = Shared<oneshot::Receiver<()>>;

/// The state of the poll thread that every clone of one loader shares.
///
/// The state moves only forward: `Idle` → `Running` → `Stopped`, or `Idle` →
/// `Stopped`. So at most one poll thread starts for each loader, and no thread
/// starts after a stop. A failed start leaves the state `Idle`. Only `Running`
/// holds the sender of the request queue, so the move to `Stopped` drops it
/// and ends the thread.
pub(super) enum Lifecycle<P> {
    /// No poll thread exists yet.
    Idle(Box<Start>),
    /// The poll thread serves loads.
    Running(Running<P>),
    /// No poll thread runs, and none can start. It keeps the end signal of the
    /// thread that ran, if one ran, so that each later stop waits for the end.
    Stopped(Option<Ended>),
}

/// The settings that the poll thread needs to start.
pub(super) struct Start {
    /// The validated configuration of the Kafka consumer.
    client: ClientConfig,
    config: LoaderConfiguration,
    heartbeats: HeartbeatRegistry,
}

/// A poll thread that runs.
pub(super) struct Running<P> {
    /// Load requests to the poll thread. The queue allocates one slot for each
    /// permit when the thread starts, and it never allocates again.
    ///
    /// Invariant: the queue is never full. Each queued request holds one
    /// permit, and the queue has a slot for each permit.
    ///
    /// The poll thread holds a weak reference to this sender, so it sees a stop
    /// before the queue drains.
    requests: Arc<SyncSender<Request<P>>>,
    pub(super) ended: Ended,
}

impl<P> Lifecycle<P> {
    /// Sends one load to the poll thread. Starts the thread first when it does
    /// not exist yet.
    ///
    /// Fails with the start error when the thread does not start, and with
    /// [`KafkaLoaderError::LoaderShutdown`] after a stop.
    pub(super) fn load<C>(&mut self, request: Request<P>) -> Result<(), KafkaLoaderError>
    where
        C: Codec<Payload = P>,
        P: Clone,
    {
        if let Self::Idle(start) = self {
            let running = start.spawn::<C>()?;
            *self = Self::Running(running);
        }
        let Self::Running(running) = self else {
            return Err(KafkaLoaderError::LoaderShutdown);
        };
        running
            .requests
            .try_send(request)
            .map_err(|error| match error {
                // The queue invariant makes this arm unreachable.
                TrySendError::Full(_) => KafkaLoaderError::CapacityExhausted,
                TrySendError::Disconnected(_) => KafkaLoaderError::LoaderShutdown,
            })
    }

    /// Moves the state to `Stopped`. Returns the end signal of the poll
    /// thread, or `None` when no thread ever ran.
    ///
    /// The move drops the sender of the request queue. The poll thread sees the
    /// stop before its next librdkafka call and ends, so the end waits at most
    /// for the call in progress. The end fails each queued and pending load
    /// with [`KafkaLoaderError::LoaderShutdown`].
    pub(super) fn stop(&mut self) -> Option<Ended> {
        let ended = match replace(self, Self::Stopped(None)) {
            Self::Idle(_) => None,
            Self::Running(running) => Some(running.ended),
            Self::Stopped(ended) => ended,
        };
        *self = Self::Stopped(ended.clone());
        ended
    }
}

impl Start {
    pub(super) fn new(
        client: ClientConfig,
        config: LoaderConfiguration,
        heartbeats: HeartbeatRegistry,
    ) -> Self {
        Self {
            client,
            config,
            heartbeats,
        }
    }

    /// Starts the poll thread. The thread creates the Kafka consumer and
    /// registers the heartbeat, and this call waits for the creation.
    ///
    /// The thread creates and drops the consumer, so a failed start never
    /// drops it on an async worker. The start runs once for each loader. The
    /// first load blocks its Tokio worker and holds the lifecycle lock while
    /// librdkafka creates the consumer. The creation does no network I/O, so a
    /// concurrent first load waits only for librdkafka to start.
    fn spawn<C>(&self) -> Result<Running<C::Payload>, KafkaLoaderError>
    where
        C: Codec,
        C::Payload: Clone,
    {
        let (requests, queue) = sync_channel(self.config.max_permits);
        let requests = Arc::new(requests);
        let sender = Arc::downgrade(&requests);
        let (created, creation) = sync_channel(1);
        let (done, ended) = oneshot::channel();
        let (client, config, heartbeats) = (
            self.client.clone(),
            self.config.clone(),
            self.heartbeats.clone(),
        );

        // Do not use `spawn_blocking` here: a runtime drop waits for each
        // blocking task.
        thread::Builder::new()
            .name("prosody-loader".to_owned())
            .spawn(move || {
                let started = client
                    .create_with_context::<_, BaseConsumer<_>>(LogContext)
                    .map(|consumer| (consumer, heartbeats.register("kafka loader")));
                // The start waits for this reply, so the send cannot fail.
                let _ = created.send(started.as_ref().map(drop).map_err(Clone::clone));
                let Ok((consumer, heartbeat)) = started else {
                    return;
                };
                poll_loop::<C>(&queue, &sender, &consumer, &config, &heartbeat);
                // Release each resource before the signal, so that a stop
                // returns after the release.
                drop((queue, consumer, heartbeat));
                if done.send(()).is_err() {
                    debug!("No Kafka loader handle remains to observe the stop");
                }
            })
            .map_err(|error| KafkaLoaderError::Thread(Arc::new(error)))?;

        match creation.recv() {
            Ok(Ok(())) => Ok(Running {
                requests,
                ended: ended.shared(),
            }),
            Ok(Err(error)) => Err(KafkaLoaderError::ConsumerCreation(error)),
            Err(_) => Err(KafkaLoaderError::ConsumerCreation(
                KafkaError::ClientCreation(
                    "the poll thread ended before it created its consumer".to_owned(),
                ),
            )),
        }
    }
}
