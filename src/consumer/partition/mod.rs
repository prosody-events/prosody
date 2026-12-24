//! Manages message processing and offset tracking for individual Kafka
//! partitions.
//!
//! This module orchestrates concurrent message processing while maintaining
//! ordering guarantees within key groups:
//!
//! - Processes messages with different keys concurrently for high throughput
//! - Preserves strict ordering for messages with the same key
//! - Tracks and commits message offsets for at-least-once processing
//! - Manages graceful shutdown of partition processing
//!
//! The core component is `PartitionManager`, which coordinates all aspects
//! of partition-level message processing.

use crate::consumer::EventHandler;
use crate::consumer::message::ConsumerRecord;
use crate::consumer::partition::offsets::{OffsetTracker, Progress};
use crate::heartbeat::HeartbeatRegistry;
use crate::loader::MessageLoader;
use crate::otel::SpanRelation;
use crate::state::manager::{PartitionStateManager, PartitionStateProvider};
use crate::state::session::EventSession;
use crate::telemetry::sender::TelemetrySender;
use crate::timers::TimerSemaphores;
use crate::timers::duration::CompactDuration;
use crate::timers::store::TriggerStoreProvider;
use crate::{EventIdentity, EventType, Offset, Partition, Topic};
use aho_corasick::AhoCorasick;
use crossbeam_utils::CachePadded;
use educe::Educe;
use futures::Stream;
use std::marker::PhantomData;
use std::sync::atomic::AtomicUsize;
use std::sync::{Arc, OnceLock};
use std::time::Duration;
use tokio::spawn;
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio::time::{Instant, sleep_until};
use tracing::{debug, error, instrument};

mod assignment;
pub(crate) mod dispatch;
mod keyed;
mod metrics;
pub mod offsets;
mod run;
mod runtime;
mod stop;
mod strategy;
mod util;

#[cfg(test)]
pub(crate) use run::tests::run_records;
use runtime::handle_messages;

pub(crate) use assignment::Assignment;
pub(crate) use keyed::{Rest, Run, RunBuf, Runs, Singles};
pub(crate) use stop::Stop;
pub(crate) use strategy::Strategy;

#[cfg(test)]
mod tests;

/// Grace period numerator: handlers run uninterrupted for this fraction of
/// `shutdown_timeout` before the abort signal fires.
const GRACE_PERIOD_NUMERATOR: u32 = 4;
/// Grace period denominator.
const GRACE_PERIOD_DENOMINATOR: u32 = 5;

/// Lifecycle phase of a partition, used to coordinate shutdown across all
/// partition subsystems.
///
/// Phases advance monotonically in declaration order, which also defines their
/// [`PartialOrd`] / [`Ord`] ordering. Consumers react at different thresholds:
///
/// - `>= Draining` — stop accepting new work
/// - `>= Cancelling` — abort in-flight handlers
/// - `>= Terminating` — hard stop, drop everything
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
pub enum ShutdownPhase {
    /// Normal operation.
    #[default]
    Running,
    /// Dispatch halted; in-flight handlers continue uninterrupted.
    Draining,
    /// Abort signal sent to handlers; operations short-circuit with a
    /// `Shutdown` error.
    Cancelling,
    /// Hard stop — drain loop exits, remaining queued work is dropped.
    Terminating,
}

/// Information about the Kafka partition being processed.
struct PartitionInfo {
    /// The Kafka topic name.
    topic: Topic,
    /// The partition number within the topic.
    partition: Partition,
}

/// Runtime context for partition message processing.
///
/// Groups the record stream and trackers needed for partition processing,
/// separating runtime state from static configuration.
///
/// `Q` is the stream of the partition's records, in offset order.
struct PartitionContext<Q> {
    /// Tracks offset commits and processing progress.
    offsets: OffsetTracker,
    /// The partition's records, in offset order.
    records: Q,
    /// Registry for monitoring processing and timer heartbeats.
    heartbeats: HeartbeatRegistry,
    /// Channel receiving shutdown phase transitions.
    shutdown_rx: watch::Receiver<ShutdownPhase>,
}

/// Configuration settings for a partition manager.
///
/// Contains all the parameters needed to configure message processing
/// for a Kafka partition, including timer concurrency and filtering options.
///
/// `S` is a [`TriggerStoreProvider`] that creates per-partition stores.
/// `SP` is a [`PartitionStateProvider`] that acquires per-partition
/// keyed-state managers. `P` is the payload type carried by consumed
/// messages. `D` is the [`Strategy`] that forms units of work.
#[derive(Clone, Debug)]
pub struct PartitionConfiguration<S, SP, P, D> {
    /// Consumer group identifier
    pub group_id: Arc<str>,

    /// Maximum number of uncommitted messages allowed
    pub max_uncommitted: usize,

    /// Optional automaton for filtering messages by event type
    pub allowed_events: Option<AhoCorasick>,

    /// Timeout duration for shutdown operations
    pub shutdown_timeout: Duration,

    /// Duration of inactivity allowed before considering a partition stalled
    pub stall_threshold: Duration,

    /// Shared counter tracking watermark updates
    pub watermark_version: Arc<CachePadded<AtomicUsize>>,

    /// Deduplication hash version. Threaded into the per-message
    /// [`EventRef::Message`] dedup id so recovery resolves a message's
    /// committed state by the exact id the settle boundary records.
    pub version: Arc<str>,

    /// Trigger store provider — creates per-partition stores with independent
    /// caches.
    pub trigger_provider: S,

    /// Keyed-state provider — acquires per-partition state managers.
    pub state_provider: SP,

    /// Timer slab size
    pub timer_slab_size: CompactDuration,

    /// Per-type semaphores bounding in-flight timer events across all
    /// partitions
    pub timer_semaphores: Arc<TimerSemaphores>,

    /// Telemetry sender for creating partition-scoped telemetry senders
    pub telemetry_sender: TelemetrySender,

    /// How timer dispatch spans relate to the propagated `OTel` context.
    pub timer_spans: SpanRelation,

    /// How the partition forms its units of work: one message, or runs.
    pub(crate) strategy: D,

    /// Phantom marker for the payload type, used to keep `P` consistent
    /// between [`PartitionConfiguration`] and [`PartitionManager`].
    pub(crate) _payload: PhantomData<fn() -> P>,
}

/// Manages message processing and offset tracking for a single Kafka partition.
///
/// Coordinates concurrent message processing by:
/// - Queuing messages by key to maintain ordering for each key
/// - Tracking and committing message offsets to ensure at-least-once processing
/// - Managing graceful partition shutdown during rebalancing
/// - Monitoring for processing stalls
#[derive(Educe)]
#[educe(Debug)]
pub struct PartitionManager {
    /// The Kafka topic this partition belongs to
    topic: Topic,
    /// The partition number this manager handles
    partition: Partition,

    /// First offset taken from the Kafka queue, before any permit wait.
    first: Arc<OnceLock<Offset>>,

    /// Tracks offset commits and processing progress
    #[educe(Debug(ignore))]
    offsets: Progress,

    /// Heartbeat registry
    #[educe(Debug(ignore))]
    heartbeats: HeartbeatRegistry,

    /// Drives partition shutdown phase transitions
    #[educe(Debug(ignore))]
    shutdown_tx: watch::Sender<ShutdownPhase>,

    /// Total time budget for shutdown phase transitions
    shutdown_timeout: Duration,

    /// Handle for the message processing task
    #[educe(Debug(ignore))]
    handle: JoinHandle<()>,
}

impl PartitionManager {
    /// Creates a new partition manager that processes `records`.
    ///
    /// `records` must yield the partition's records in offset order. The
    /// manager reads it until shutdown, and its task drops it then.
    pub fn new<T, D, S, SP, P, Q, R>(
        config: PartitionConfiguration<S, SP, P, D>,
        handler: T,
        topic: Topic,
        partition: Partition,
        records: R,
    ) -> Self
    where
        R: FnOnce(Arc<OnceLock<Offset>>) -> Q,
        Q: Stream<Item = ConsumerRecord<P>> + Send + 'static,
        T: EventHandler<Payload = P> + Send + Sync + 'static,
        D: Strategy<T>,
        S: TriggerStoreProvider,
        SP: PartitionStateProvider<S::Store>,
        <SP::Manager as PartitionStateManager>::Session:
            EventSession<Loader: MessageLoader<Payload = P>>,
        P: Send + Sync + 'static + EventType + EventIdentity,
    {
        // Initialize offset tracker to manage offset state
        let offsets = OffsetTracker::new(
            topic,
            partition,
            config.max_uncommitted,
            config.stall_threshold,
            config.watermark_version.clone(),
        );

        // Initialize heartbeats and shutdown signals
        let heartbeats =
            HeartbeatRegistry::new(format!("{topic}:{partition}"), config.stall_threshold);
        let (shutdown_tx, shutdown_rx) = watch::channel(ShutdownPhase::default());
        let shutdown_timeout = config.shutdown_timeout;

        // Spawn the background task for message handling
        let partition_info = PartitionInfo { topic, partition };
        let first = Arc::default();
        let context = PartitionContext {
            offsets: offsets.clone(),
            records: records(Arc::clone(&first)),
            heartbeats: heartbeats.clone(),
            shutdown_rx,
        };
        // A finished task must expose its final contiguous watermark.
        let progress = offsets.progress.clone();
        let handle = spawn(async move {
            handle_messages(config, partition_info, handler, context).await;
            offsets.shutdown().await;
        });

        Self {
            topic,
            partition,
            first,
            offsets: progress,
            heartbeats,
            shutdown_tx,
            shutdown_timeout,
            handle,
        }
    }

    /// Gets the current committed offset watermark.
    ///
    /// The watermark represents the highest contiguous offset that has been
    /// successfully processed and committed. This is used for offset management
    /// and reporting consumer progress. Returns `None` if no messages have
    /// been committed yet.
    pub fn watermark(&self) -> Option<Offset> {
        self.offsets.watermark()
    }

    /// Checks if message processing has stalled.
    ///
    /// A partition is considered stalled if any of:
    /// - The offset tracker detects uncommitted offsets beyond the stall
    ///   threshold
    /// - The message processing heartbeat hasn't been updated within the stall
    ///   threshold
    /// - The timer system heartbeat (if present) hasn't been updated within the
    ///   stall threshold
    ///
    /// This method is used by health monitoring systems to detect processing
    /// issues.
    pub fn is_stalled(&self) -> bool {
        self.finished() || self.offsets.is_stalled() || self.heartbeats.any_stalled()
    }

    pub(super) fn finished(&self) -> bool {
        self.handle.is_finished()
    }

    /// Never seek past a gap. A failure before the first record leaves the
    /// Kafka queue untouched.
    pub(super) fn resume_offset(&self) -> Option<Offset> {
        self.watermark()
            .map(|offset| offset + 1)
            .or_else(|| self.first.get().copied())
    }

    /// Initiates an orderly partition shutdown.
    ///
    /// This method performs a graceful shutdown sequence:
    /// 1. Stops reading new records and signals handlers to shut down
    ///    gracefully
    /// 2. Waits for in-flight messages to complete processing
    /// 3. Stops offset tracking
    ///
    /// Used during consumer rebalancing or application shutdown. Returns the
    /// final committed offset watermark, or `None` if an error occurs during
    /// shutdown.
    #[instrument(level = "debug")]
    pub async fn shutdown(self) -> Option<Offset> {
        // Advance to Draining immediately, then schedule Cancelling and
        // Terminating at 80% and 100% of shutdown_timeout respectively.
        // If send returns Err, all receivers have dropped (partition already
        // exited) — no point spawning the phase task.
        if self.shutdown_tx.send(ShutdownPhase::Draining).is_ok() {
            debug!(topic = %self.topic, partition = self.partition, phase = "draining", "shutdown phase transition");

            let now = Instant::now();
            let grace = self.shutdown_timeout * GRACE_PERIOD_NUMERATOR / GRACE_PERIOD_DENOMINATOR;
            let cancelling_at = now + grace;
            let terminating_at = now + self.shutdown_timeout;
            let topic = self.topic;
            let partition = self.partition;
            let shutdown_tx = self.shutdown_tx;

            spawn(async move {
                sleep_until(cancelling_at).await;
                if shutdown_tx.send(ShutdownPhase::Cancelling).is_err() {
                    return;
                }
                debug!(topic = %topic, partition, phase = "cancelling", "shutdown phase transition");

                sleep_until(terminating_at).await;
                let _ = shutdown_tx.send(ShutdownPhase::Terminating);
                debug!(topic = %topic, partition, phase = "terminating", "shutdown phase transition");
            });
        }

        // Wait for message processing to complete
        if let Err(error) = self.handle.await {
            error!(
                topic = %self.topic,
                partition = self.partition,
                "error occurred while shutting down partition: {error:#}"
            );
            return None;
        }

        self.offsets.watermark()
    }
}
