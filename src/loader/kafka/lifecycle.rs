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
use std::sync::Arc;
use std::sync::mpsc::{Sender, channel};
use std::thread;
use tokio::sync::oneshot;
use tracing::debug;

/// One message to the poll thread.
pub(super) enum Command<P> {
    /// Load one message.
    Load(Request<P>),
    /// End the thread. Its pending loads fail with
    /// [`KafkaLoaderError::LoaderShutdown`].
    Stop,
}

/// The state of the poll thread that every clone of one loader shares.
///
/// The state moves only forward: `Idle` → `Running` → `Stopped`, or `Idle` →
/// `Stopped`. So at most one poll thread starts for each loader, and no thread
/// starts after a stop. A failed start leaves the state `Idle`. A stop keeps
/// `Running` until the thread ends, so each concurrent stop waits for the end.
pub(super) enum Lifecycle<P> {
    /// No poll thread exists yet.
    Idle(Box<Start>),
    /// The poll thread serves loads.
    Running(Running<P>),
    /// No poll thread runs, and none can start.
    Stopped,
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
    /// Commands to the poll thread. The queue has no fixed capacity, and it
    /// allocates its slots in blocks as commands arrive. The thread empties
    /// the queue on each pass. Each queued load carries its permit, so the
    /// queue holds no more loads than the permit count.
    commands: Sender<Command<P>>,
    /// Completes when the poll thread ends. It yields `Ok` after a clean end
    /// and an error after a panic.
    pub(super) ended: Shared<oneshot::Receiver<()>>,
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
            .commands
            .send(Command::Load(request))
            .map_err(|_| KafkaLoaderError::LoaderShutdown)
    }

    /// Asks the poll thread to end. Returns the signal of its end, or `None`
    /// after it moves the state to `Stopped` because no thread runs.
    pub(super) fn stop(&mut self) -> Option<Shared<oneshot::Receiver<()>>> {
        match self {
            Self::Running(running) => {
                if running.commands.send(Command::Stop).is_err() {
                    debug!("The poll thread of the Kafka loader already stopped");
                }
                Some(running.ended.clone())
            }
            Self::Idle(_) | Self::Stopped => {
                *self = Self::Stopped;
                None
            }
        }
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

    /// Creates the Kafka consumer, registers the heartbeat, and starts the
    /// poll thread.
    fn spawn<C>(&self) -> Result<Running<C::Payload>, KafkaLoaderError>
    where
        C: Codec,
        C::Payload: Clone,
    {
        // The start runs once for each loader, under the lifecycle lock. It
        // does no network I/O, so a concurrent first load waits only for
        // librdkafka to start.
        let consumer: BaseConsumer<LogContext> = self
            .client
            .create_with_context(LogContext)
            .map_err(KafkaLoaderError::ConsumerCreation)?;
        let (commands, queue) = channel();
        let (done, ended) = oneshot::channel();
        let config = self.config.clone();
        let heartbeat = self.heartbeats.register("kafka loader");

        // Do not use `spawn_blocking` here: a runtime drop waits for each
        // blocking task.
        thread::Builder::new()
            .name("prosody-loader".to_owned())
            .spawn(move || {
                poll_loop::<C>(&queue, &consumer, &config, &heartbeat);
                // Release each resource before the signal, so that a stop
                // returns after the release.
                drop((queue, consumer, heartbeat));
                if done.send(()).is_err() {
                    debug!("No Kafka loader handle remains to observe the stop");
                }
            })
            .map_err(|error| KafkaLoaderError::Thread(Arc::new(error)))?;

        Ok(Running {
            commands,
            ended: ended.shared(),
        })
    }
}
