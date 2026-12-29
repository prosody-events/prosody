//! Manages Kafka message offset tracking and commitment.
//!
//! This module provides concurrent offset management that:
//! - Tracks reserved and committed message offsets
//! - Maintains a watermark of the highest contiguous committed offset
//! - Detects and reports stalled message processing
//! - Ensures ordered offset commitment while enabling concurrent processing
//!
//! The core type is [`OffsetTracker`], which coordinates offset reservations,
//! commitments, and watermark updates through a background task.

use crossbeam_utils::CachePadded;
use educe::Educe;
use humantime::format_duration;
use parking_lot::Mutex;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicI64, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;
use thiserror::Error;
use tokio::sync::mpsc::{OwnedPermit, Receiver, Sender, channel};
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio::time::{Instant, sleep_until};
use tokio::{select, spawn};
use tracing::{Level, debug, error, info, instrument, warn};

use crate::consumer::Uncommitted;
use crate::consumer::partition::Assignment;
use crate::error::{Release, log_at};
use crate::{Offset, Partition, Topic};

#[cfg(test)]
mod test;

/// Manages offset tracking and commitment for a Kafka partition.
///
/// Coordinates offset reservations, commitments, and watermark updates through
/// a background task. Detects stalled message processing and maintains the
/// highest contiguous committed offset.
#[derive(Clone, Educe)]
#[educe(Debug)]
pub struct OffsetTracker {
    /// Channel for sending offset management actions
    #[educe(Debug(ignore))]
    action_tx: Sender<Action>,

    /// The partition assignment of the offsets
    #[educe(Debug(ignore))]
    source: Arc<Source>,

    pub(super) progress: Progress,

    /// Background task handle for watermark updates
    #[educe(Debug(ignore))]
    handle: Arc<Mutex<Option<JoinHandle<()>>>>,
}

/// The partition assignment that each reserved offset belongs to.
struct Source {
    topic: Topic,
    partition: Partition,
    assignment: Assignment,
}

/// The poll loop reads progress without holding the action channel open.
#[derive(Clone, Debug)]
pub(super) struct Progress {
    watermark: Arc<CachePadded<AtomicI64>>,
    stalled: watch::Receiver<bool>,
    /// The first record can wait for a permit before the tracker reserves it.
    pub(super) first: Arc<OnceLock<Offset>>,
}

impl Progress {
    /// Returns the current highest contiguous committed offset, or `None` if
    /// no offsets have been committed.
    pub fn watermark(&self) -> Option<Offset> {
        fetch_watermark(&self.watermark)
    }

    /// Checks if message processing has stalled.
    pub fn is_stalled(&self) -> bool {
        *self.stalled.borrow()
    }

    /// Awaits until the stall flag equals `expected`.
    ///
    /// The background watermark task flips the flag at exactly two points —
    /// when the oldest uncommitted offset exceeds the stall threshold, and
    /// when a watermark advance clears the stall — so this awaits that
    /// transition rather than polling. Returns immediately if the current
    /// state already matches.
    ///
    /// # Errors
    ///
    /// Returns [`OffsetTrackerError::Shutdown`] if the background task has
    /// stopped (the tracker is shutting down).
    #[cfg(test)]
    pub async fn wait_for_stall_state(&self, expected: bool) -> Result<(), OffsetTrackerError> {
        self.stalled
            .clone()
            .wait_for(|&stalled| stalled == expected)
            .await
            .map(drop)
            .map_err(|_| OffsetTrackerError::Shutdown)
    }
}

impl OffsetTracker {
    /// Creates a new offset tracker.
    pub fn new(
        topic: Topic,
        partition: Partition,
        max_uncommitted: usize,
        stall_threshold: Duration,
        watermark_version: Arc<CachePadded<AtomicUsize>>,
        assignment: Assignment,
    ) -> Self {
        // Create channel with space for all uncommitted offsets plus one
        let (action_tx, action_rx) = channel(max_uncommitted + 1);
        let watermark = Arc::new(CachePadded::new(AtomicI64::new(-1)));
        let (stalled_tx, stalled) = watch::channel(false);

        let handle = Arc::new(Mutex::new(Some(spawn(track_watermark(
            topic,
            partition,
            action_rx,
            watermark.clone(),
            watermark_version,
            stall_threshold,
            stalled_tx,
        )))));

        Self {
            action_tx,
            source: Arc::new(Source {
                topic,
                partition,
                assignment,
            }),
            progress: Progress {
                watermark,
                stalled,
                first: Arc::default(),
            },
            handle,
        }
    }

    pub(crate) fn polled(&self, offset: Offset) {
        self.progress.first.get_or_init(|| offset);
    }

    /// Record the next read position after Kafka consumes control records.
    pub(crate) async fn eof(&self, next: Offset) -> Result<(), OffsetTrackerError> {
        self.action_tx
            .send(Action::Eof(next))
            .await
            .map_err(|_| OffsetTrackerError::Shutdown)
    }

    /// Reserves an offset for future commitment.
    ///
    /// # Errors
    ///
    /// Returns `OffsetTrackerError::Shutdown` if the tracker is shutting down
    #[instrument(level = "debug")]
    pub async fn take(&self, offset: Offset) -> Result<UncommittedOffset, OffsetTrackerError> {
        let permit = Some(
            self.action_tx
                .clone()
                .reserve_owned()
                .await
                .map_err(|_| OffsetTrackerError::Shutdown)?,
        );

        self.action_tx
            .send(Action::Take(offset, Instant::now()))
            .await
            .map_err(|_| OffsetTrackerError::Shutdown)?;

        Ok(UncommittedOffset {
            offset,
            source: self.source.clone(),
            permit,
        })
    }

    #[cfg(test)]
    pub fn watermark(&self) -> Option<Offset> {
        self.progress.watermark()
    }

    #[cfg(test)]
    pub fn is_stalled(&self) -> bool {
        self.progress.is_stalled()
    }

    /// Shuts down the offset tracker.
    ///
    /// Closes the action channel and waits for the background task to
    /// complete. Returns the final watermark value, or `None` if no offsets
    /// were committed.
    #[instrument(level = "debug")]
    pub async fn shutdown(self) -> Option<Offset> {
        drop(self.action_tx);
        let Some(handle) = self.handle.lock().take() else {
            warn!("offset tracker already shutdown");
            return self.progress.watermark();
        };

        let _ = handle.await;
        self.progress.watermark()
    }
}

/// A reserved offset pending commitment.
///
/// Provides methods to commit or abort the offset reservation.
/// Automatically aborts the reservation if dropped without commitment.
#[derive(Educe)]
#[educe(Debug)]
pub struct UncommittedOffset {
    /// The reserved offset value
    offset: Offset,

    /// The assignment of the offset
    #[educe(Debug(ignore))]
    source: Arc<Source>,

    /// Channel permit for sending the commit action
    #[educe(Debug(ignore))]
    permit: Option<OwnedPermit<Action>>,
}

impl UncommittedOffset {
    /// Logs that this offset does not commit. After a release, one warning
    /// covers the whole assignment, so the offset itself logs at debug.
    fn log_drop(&self, message: &str) {
        let Source {
            topic,
            partition,
            assignment,
        } = &*self.source;
        let release = assignment.announce_release(*topic, *partition);
        let level = Release::level(release, Level::WARN);
        log_at!(level, %topic, partition, offset = self.offset, "{message}");
    }
}

impl Uncommitted for UncommittedOffset {
    /// Commits this offset.
    async fn commit(mut self) {
        let Some(permit) = self.permit.take() else {
            error!("offset {} already committed", self.offset);
            return;
        };
        permit.send(Action::Commit(self.offset));
    }

    /// Aborts committing this offset.
    async fn abort(mut self) {
        let Some(_) = self.permit.take() else {
            error!("offset {} already committed", self.offset);
            return;
        };

        self.log_drop("commit aborted");
    }
}

impl Drop for UncommittedOffset {
    fn drop(&mut self) {
        let Some(_) = self.permit.take() else {
            return;
        };

        self.log_drop("offset was dropped without committing");
    }
}

/// The reader reserves offsets in strictly increasing order. It sends
/// each EOF after all reservations through that position.
/// Handlers can finish in any order.
enum Action {
    Take(Offset, Instant),
    Commit(Offset),
    Eof(Offset),
}

/// The watermark stops at the last observed offset before the oldest
/// reservation. A later EOF cannot change that boundary.
struct Pending {
    before: Option<Offset>,
    since: Instant,
}

/// Errors that may occur during offset tracking.
#[derive(Debug, Error)]
pub enum OffsetTrackerError {
    /// The tracker is shutting down and cannot process the request
    #[error("operation failed: shutdown")]
    Shutdown,
}

/// Retrieves the current watermark value, or `None` if it does not yet
/// contain a valid offset.
fn fetch_watermark(watermark: &CachePadded<AtomicI64>) -> Option<Offset> {
    let watermark = watermark.load(Ordering::Acquire);
    (watermark >= 0).then_some(watermark)
}

/// Background task that processes offset actions and updates the watermark.
///
/// Maintains an ordered map of offset operations and advances the watermark
/// when contiguous ranges of offsets are committed. Also monitors for stalled
/// message processing.
async fn track_watermark(
    topic: Topic,
    partition: Partition,
    mut action_rx: Receiver<Action>,
    watermark: Arc<CachePadded<AtomicI64>>,
    watermark_version: Arc<CachePadded<AtomicUsize>>,
    stall_threshold: Duration,
    stalled: watch::Sender<bool>,
) {
    let topic = topic.as_ref();

    let mut pending = BTreeMap::new();
    let mut last = None;

    loop {
        let stall_future = wait_for_stall(stall_threshold, &stalled, &pending);

        select! {
            // Handle stalled processing detection
            Some((offset, take_time)) = stall_future => {
                // `wait_for_stall` yields only from the not-stalled state, so
                // this is always a false→true transition.
                stalled.send_replace(true);
                // A stall fails the liveness probe. It also catches a message
                // whose handling retries forever at warn.
                error!(
                    %topic,
                    partition,
                    offset,
                    "Partition {topic}:{partition} made no progress past offset {offset} for \
                     {}. This is more than the stall threshold of {}, so the liveness probe \
                     fails. Look for failure logs about offset {offset}.",
                    format_duration(Duration::from_secs(take_time.elapsed().as_secs())),
                    format_duration(stall_threshold),
                );
            }

            // Process incoming offset actions
            maybe_action = action_rx.recv() => {
                let Some(action) = maybe_action else {
                    break;
                };

                match action {
                    Action::Take(offset, since) => {
                        pending.insert(offset, Pending { before: last, since });
                        last = Some(offset);
                        continue;
                    }
                    Action::Commit(offset) => {
                        pending.remove(&offset);
                    }
                    Action::Eof(next) => {
                        if next <= 0 { continue; }
                        last = last.max(Some(next - 1));
                    }
                }

                let through = pending.first_key_value().map_or(last, |(_, first)| first.before);
                if let Some(new_offset) = through && through > fetch_watermark(&watermark) {
                    watermark.store(new_offset, Ordering::Release);
                    watermark_version.fetch_add(1, Ordering::AcqRel);

                    // Clear stalled state if it was set. `send_if_modified`
                    // notifies waiters only on the true→false transition.
                    let was_stalled = stalled.send_if_modified(|stalled| {
                        let was_stalled = *stalled;
                        *stalled = false;
                        was_stalled
                    });
                    if was_stalled {
                        info!("{topic}:{partition} is no longer stalled");
                    }
                }
            }
        }
    }

    debug!("watermark tracking shutdown");
}

/// Monitors for stalled message processing. Returns the stalled offset and
/// its take timestamp, or `None` if nothing is stalled.
async fn wait_for_stall(
    stall_threshold: Duration,
    stalled: &watch::Sender<bool>,
    pending: &BTreeMap<Offset, Pending>,
) -> Option<(Offset, Instant)> {
    // Skip if already stalled
    if *stalled.borrow() {
        return None;
    }

    let (&offset, first) = pending.first_key_value()?;
    let take_time = first.since;

    // Wait until stall threshold is exceeded
    let expiration = take_time + stall_threshold;
    sleep_until(expiration).await;

    Some((offset, take_time))
}
