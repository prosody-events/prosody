//! The Kafka poll loop: serves the consumer's events and stores its offsets.
//!
//! Records do not pass through this loop. Each partition task reads its own
//! partition queue (see [`source`](crate::consumer::source)). The loop serves
//! rebalances, statistics, and errors. It also stores the committed watermark
//! of each partition so that librdkafka commits it, and it closes the client
//! when the consumer stops.
//!
//! The main entry point is the [`poll`] function.

use crate::consumer::kafka_context::{Context, MakeManager};
use rdkafka::consumer::{BaseConsumer, Consumer, ConsumerContext};
use rdkafka::util::Timeout;
use rdkafka::{Message, Offset, TopicPartitionList};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{RecvTimeoutError, channel};
use std::thread;
use std::time::{Duration, Instant};
use tokio::runtime::Handle;
use tracing::{debug, error, warn};

use crate::Topic;
use crate::consumer::sweep::drain_managers;
use crate::consumer::{Managers, WatermarkVersion};
use crate::heartbeat::Heartbeat;
use crate::kafka::log_error;

#[cfg(test)]
mod tests;

/// The longest wait for the consumer to leave its group.
const CLOSE_LIMIT: Duration = Duration::from_secs(5);

/// Runs the Kafka poll loop until `shutdown` is set, then closes the client.
///
/// Each pass beats `heartbeat`, stores the watermarks that advanced, and
/// serves the events that arrive within `poll_interval`. The loop holds the
/// only reference to `consumer` that no partition queue holds.
pub(super) fn poll<F: MakeManager>(
    poll_interval: Duration,
    consumer: Arc<BaseConsumer<Context<F>>>,
    watermark_version: &WatermarkVersion,
    managers: &Managers,
    heartbeat: &Heartbeat,
    shutdown: &AtomicBool,
) {
    let mut last_version = watermark_version.load(Ordering::Acquire);
    let mut checked = Instant::now();
    while !shutdown.load(Ordering::Relaxed) {
        heartbeat.beat();
        if checked.elapsed() >= Duration::from_secs(1) {
            consumer.context().restart(&consumer);
            checked = Instant::now();
        }
        store_watermarks(&consumer, watermark_version, managers, &mut last_version);

        match consumer.poll(Timeout::After(poll_interval)) {
            None => {}
            // Every assigned partition reads its own queue. A record here
            // belongs to a partition that has no manager.
            Some(Ok(message)) => error!(
                topic = message.topic(),
                partition = message.partition(),
                offset = message.offset(),
                "record reached the consumer queue; discarding"
            ),
            Some(Err(error)) => log_error(&error, "consumer poll failed"),
        }
    }

    debug!("polling stopped");
    close(consumer, managers);
}

/// Stops every partition, then drops the client.
///
/// Each partition task holds a strong reference to the client through its
/// queue. When the sweep ends, every task has stopped, so this loop holds the
/// last reference. The final revoke finds no partition left.
///
/// The drop of the client commits its offsets and leaves the group. It has no
/// time limit, and a broker that does not answer can block it for minutes. So
/// it runs on a thread of its own, and this function waits at most
/// [`CLOSE_LIMIT`] for it. Do not use `spawn_blocking`: a runtime drop waits
/// for each blocking task.
fn close<Ctx: ConsumerContext + 'static>(consumer: Arc<BaseConsumer<Ctx>>, managers: &Managers) {
    let runtime = Handle::current();
    runtime.block_on(drain_managers(managers));

    if let Some(consumer) = Arc::into_inner(consumer) {
        let (closed, close) = channel::<()>();
        let closing = thread::Builder::new()
            .name("prosody-close".to_owned())
            .spawn(move || {
                // The callbacks of the client need the runtime.
                let _runtime = runtime.enter();
                drop(consumer);
                drop(closed);
            });
        if let Err(error) = closing {
            error!("Prosody cannot start the thread that closes the Kafka consumer: {error:#}");
        } else if close.recv_timeout(CLOSE_LIMIT) == Err(RecvTimeoutError::Timeout) {
            warn!(
                "Kafka did not confirm the close of the consumer, so the shutdown continues \
                 without it. Events whose offsets did not commit run again."
            );
        }
    } else {
        error!("a partition queue outlived its partition; the client closes elsewhere");
    }
}

/// Stores the watermark of every partition when a watermark advanced since the
/// last store. librdkafka commits the stored offsets on its commit interval.
fn store_watermarks<Ctx: ConsumerContext>(
    consumer: &BaseConsumer<Ctx>,
    watermark_version: &WatermarkVersion,
    managers: &Managers,
    last_version: &mut usize,
) {
    // Skip if no watermark updates have occurred
    let current_version = watermark_version.load(Ordering::Acquire);
    if current_version == *last_version {
        return;
    }

    // Try to acquire read lock without blocking
    let Some(managers) = managers.try_read() else {
        return;
    };

    let mut success = true;
    let mut list = TopicPartitionList::with_capacity(managers.len());

    // Build list of offsets to commit from each partition manager
    for ((topic, partition), manager) in managers.iter() {
        let Some(watermark) = manager.watermark() else {
            continue;
        };

        // Store next offset after the watermark (Kafka commits the next
        // expected offset)
        let next_offset = Offset::Offset(watermark + 1);
        if let Err(error) = list.add_partition_offset(topic, *partition, next_offset) {
            error!(
                topic = Topic::as_ref(*topic),
                partition, watermark, "failed to add offset to commit list: {error:#}"
            );

            success = false;
        }
    }

    // Skip if no offsets to commit
    if list.count() == 0 {
        debug!("nothing to commit");
        return;
    }

    // Store offsets in librdkafka for auto-commit
    debug!("storing watermarks for commit: {list:?}");
    if let Err(error) = consumer.store_offsets(&list) {
        warn!("failed to store offsets: {error:#}");
        success = false;
    }

    // Update version only if all operations succeeded
    if success {
        *last_version = current_version;
        debug!("watermarks stored successfully");
    }
}
