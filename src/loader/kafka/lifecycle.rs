//! The lifecycle of the poll thread. A load starts the thread when no thread
//! runs. The thread ends when the last loader handle drops, or after it fails
//! to create its Kafka consumer.

use super::worker::poll_loop;
use super::{KafkaLoaderError, LoaderConfiguration, LogContext, Request};
use crate::Codec;
use crate::heartbeat::HeartbeatRegistry;
use rdkafka::config::ClientConfig;
use rdkafka::consumer::BaseConsumer;
use std::iter::once;
use std::sync::Arc;
use std::sync::mpsc::{Receiver, SyncSender, TrySendError, sync_channel};
use std::thread;

/// The poll thread that every clone of one loader shares.
///
/// Invariant: at most one poll thread of a loader holds a Kafka consumer.
/// `requests` holds the only sender of each request queue. A thread with a
/// consumer serves its queue until that sender drops, which happens only when
/// the last loader handle drops. So a load starts a new thread only when no
/// queue exists, or when the queue reports that its thread failed to start.
/// The lock on this state covers a thread spawn and a `try_send`, and never
/// the creation of the Kafka consumer.
pub(super) struct Lifecycle<P> {
    start: Start,
    /// The request queue of the last poll thread that started. `None` until
    /// the first load that misses the cache.
    ///
    /// Invariant: the queue is never full. Each queued request holds one
    /// permit, and the queue has a slot for each permit.
    requests: Option<SyncSender<Request<P>>>,
}

/// The settings that each poll thread needs to start.
struct Start {
    /// The validated configuration of the Kafka consumer.
    client: ClientConfig,
    config: LoaderConfiguration,
    heartbeats: HeartbeatRegistry,
}

impl<P> Lifecycle<P> {
    pub(super) fn new(
        client: ClientConfig,
        config: LoaderConfiguration,
        heartbeats: HeartbeatRegistry,
    ) -> Self {
        Self {
            start: Start {
                client,
                config,
                heartbeats,
            },
            requests: None,
        }
    }

    /// Sends one load to the poll thread. Starts a thread for the load when
    /// no thread runs.
    ///
    /// Fails with [`KafkaLoaderError::Thread`] when the operating system does
    /// not start the thread.
    pub(super) fn load<C>(&mut self, request: Request<P>) -> Result<(), KafkaLoaderError>
    where
        C: Codec<Payload = P>,
        P: Clone,
    {
        let request = match &self.requests {
            Some(requests) => match requests.try_send(request) {
                Ok(()) => return Ok(()),
                // The queue invariant makes this arm unreachable.
                Err(TrySendError::Full(_)) => return Err(KafkaLoaderError::CapacityExhausted),
                Err(TrySendError::Disconnected(request)) => request,
            },
            None => request,
        };
        self.requests = Some(self.start.spawn::<C>(request)?);
        Ok(())
    }
}

impl Start {
    /// Starts a poll thread that serves `first` and then its request queue.
    /// Returns the sender of the queue at once.
    ///
    /// The thread creates its Kafka consumer, registers its heartbeat, and
    /// drops both when it ends. If the creation fails, the thread fails
    /// `first` and each queued load with the creation error, and then ends.
    /// Without a creation, the thread registers no heartbeat.
    fn spawn<C>(
        &self,
        first: Request<C::Payload>,
    ) -> Result<SyncSender<Request<C::Payload>>, KafkaLoaderError>
    where
        C: Codec,
        C::Payload: Clone,
    {
        let (requests, queue) = sync_channel(self.config.max_permits);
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
                match client.create_with_context::<_, BaseConsumer<_>>(LogContext) {
                    Ok(consumer) => {
                        let heartbeat = heartbeats.register("kafka loader");
                        poll_loop::<C>(first, &queue, &consumer, &config, &heartbeat);
                        // The heartbeat outlives the consumer, so a live
                        // heartbeat shows each thread that holds a consumer.
                        drop(consumer);
                    }
                    Err(error) => {
                        fail_each(first, &queue, &KafkaLoaderError::ConsumerCreation(error));
                    }
                }
            })
            .map_err(|error| KafkaLoaderError::Thread(Arc::new(error)))?;

        Ok(requests)
    }
}

/// Fails `first` and each load in `queue` with `error`. A load that reaches
/// the queue after this call fails when the queue drops.
fn fail_each<P>(first: Request<P>, queue: &Receiver<Request<P>>, error: &KafkaLoaderError) {
    for request in once(first).chain(queue.try_iter()) {
        request.waiter.fail(error.clone());
    }
}
