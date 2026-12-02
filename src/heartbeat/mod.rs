//! Heartbeat monitoring system for detecting stalled processing components.
//!
//! This module provides heartbeat monitoring for both consumer partition
//! processing and timer system operations. The heartbeat system enables
//! detection of stalled or unresponsive components by tracking regular activity
//! signals.
//!
//! # Core Components
//!
//! - [`Heartbeat`]: Individual monitor for a single component
//! - [`HeartbeatRegistry`]: Collection of heartbeats with shared stall
//!   detection
//!
//! # Integration Points
//!
//! - **Partition processing**: Monitors message processing loops for stalls
//! - **Timer system**: Monitors slab loading and trigger scheduling operations
//! - **Health probes**: Used by readiness/liveness endpoints for service health

use crossbeam_utils::CachePadded;
use educe::Educe;
use humantime::format_duration;
use parking_lot::Mutex;
use quanta::{Clock, Instant};
use std::borrow::Cow;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Weak};
use std::time::Duration;
use tokio::time::sleep;
use tracing::{error, info};

/// Additional safety margin applied to heartbeat check intervals.
///
/// The heartbeat check interval is calculated as the stall threshold divided by
/// this value, resulting in more frequent checks than the threshold itself.
const HEARTBEAT_MARGIN: u32 = 5;

/// Registry for managing multiple heartbeat monitors with a shared stall
/// threshold.
///
/// Maintains a collection of heartbeats that all use the same stall detection
/// threshold, typically representing components within the same processing
/// context (e.g., partition, segment).
#[derive(Educe, Clone)]
#[educe(Debug)]
pub struct HeartbeatRegistry {
    base_name: String,
    stall_threshold: Duration,

    #[educe(Debug(ignore))]
    heartbeats: Arc<Mutex<Vec<Weak<Inner>>>>,
}

impl HeartbeatRegistry {
    /// Creates a new heartbeat registry with the specified base name and stall
    /// threshold.
    #[must_use]
    pub fn new(base_name: String, stall_threshold: Duration) -> Self {
        Self {
            base_name,
            stall_threshold,
            heartbeats: Arc::new(Mutex::new(Vec::new())),
        }
    }

    /// Registers a new heartbeat with the configured stall threshold.
    #[must_use]
    pub fn register(&self, name: &str) -> Heartbeat {
        let mut registry = self.heartbeats.lock();
        let heartbeat = Heartbeat::new(format!("{} {name}", self.base_name), self.stall_threshold);
        registry.push(Arc::downgrade(&heartbeat.inner));
        heartbeat
    }

    /// Returns `true` if at least one registered heartbeat exceeds its stall
    /// threshold.
    #[must_use]
    pub fn any_stalled(&self) -> bool {
        let mut heartbeats = self.heartbeats.lock();
        let mut stalled = false;
        heartbeats.retain(|entry| {
            let Some(inner) = entry.upgrade() else {
                return false;
            };
            stalled |= Heartbeat { inner }.is_stalled();
            true
        });
        stalled
    }

    /// The number of registered heartbeats that still live.
    #[cfg(test)]
    pub(crate) fn active_count(&self) -> usize {
        let mut heartbeats = self.heartbeats.lock();
        heartbeats.retain(|entry| entry.strong_count() > 0);
        heartbeats.len()
    }

    /// Creates a test heartbeat registry with default settings.
    #[cfg(test)]
    #[must_use]
    pub(crate) fn test() -> Self {
        Self::new("test".to_owned(), Duration::from_secs(30))
    }
}

/// A mechanism for monitoring activity and detecting stalled processes.
///
/// `Heartbeat` provides a way to track the liveness of a component by regularly
/// recording activity timestamps and checking if the component has become
/// inactive for longer than a configured threshold.
#[derive(Clone, Educe)]
#[educe(Debug)]
pub struct Heartbeat {
    #[educe(Debug(ignore))]
    inner: Arc<Inner>,
}

/// Internal state for the `Heartbeat` type.
///
/// Contains the shared state that is used to track heartbeat updates
/// and determine if a component has stalled.
#[derive(Educe)]
#[educe(Debug)]
struct Inner {
    /// Heartbeat name
    name: Cow<'static, str>,

    /// Duration of inactivity allowed before considering a partition stalled
    stall_threshold: Duration,

    /// Clock source for all liveness measurements. Production uses
    /// [`Clock::new`]; tests inject a [`Clock::mock`] so time advances
    /// deterministically instead of by wall clock.
    #[educe(Debug(ignore))]
    clock: Clock,

    /// The reference instant when the partition started, used for liveness
    /// checks
    #[educe(Debug(ignore))]
    epoch: Instant,

    /// The duration in milliseconds between the epoch and the last event loop
    /// iteration, used for liveness checks.
    #[educe(Debug(ignore))]
    last_heartbeat: CachePadded<AtomicU64>,

    /// Last stall state used to prevent spamming the logs with stall errors
    last_state: CachePadded<AtomicBool>,
}

impl Heartbeat {
    /// Creates a new heartbeat monitor with the specified name and stall
    /// threshold.
    pub fn new<T>(name: T, stall_threshold: Duration) -> Self
    where
        T: Into<Cow<'static, str>>,
    {
        Self::with_clock(name, stall_threshold, Clock::new())
    }

    /// Creates a heartbeat monitor driven by a caller-supplied clock.
    ///
    /// Production goes through [`Heartbeat::new`] with a real [`Clock`]; tests
    /// pass a [`Clock::mock`] to advance time deterministically.
    fn with_clock<T>(name: T, stall_threshold: Duration, clock: Clock) -> Self
    where
        T: Into<Cow<'static, str>>,
    {
        let epoch = clock.now();
        Self {
            inner: Arc::new(Inner {
                name: name.into(),
                stall_threshold,
                clock,
                epoch,
                last_heartbeat: CachePadded::default(),
                last_state: CachePadded::default(),
            }),
        }
    }

    /// Records a heartbeat, indicating that the component is active.
    ///
    /// This should be called regularly by the monitored component to
    /// indicate it's functioning normally.
    pub fn beat(&self) {
        self.inner.last_heartbeat.store(
            self.inner
                .clock
                .now()
                .duration_since(self.inner.epoch)
                .as_millis() as u64,
            Ordering::Release,
        );
    }

    /// Waits until the next heartbeat check should be performed.
    ///
    /// This method sleeps for a duration calculated as the stall threshold
    /// divided by `HEARTBEAT_MARGIN`.
    pub async fn next(&self) {
        sleep(self.interval()).await;
    }

    /// Returns the time between two heartbeat checks: the stall threshold
    /// divided by `HEARTBEAT_MARGIN`.
    pub(crate) fn interval(&self) -> Duration {
        self.inner.stall_threshold / HEARTBEAT_MARGIN
    }

    /// Returns `true` if the time since the last heartbeat exceeds the
    /// stall threshold. This method also logs state transitions between
    /// stalled and active states.
    pub fn is_stalled(&self) -> bool {
        let heartbeat_millis = self.inner.last_heartbeat.load(Ordering::Acquire);
        let heartbeat_duration = Duration::from_millis(heartbeat_millis);
        let last_heartbeat = self.inner.epoch + heartbeat_duration;
        let inactivity = self.inner.clock.now().duration_since(last_heartbeat);
        let is_stalled = inactivity > self.inner.stall_threshold;
        let last_state = self.inner.last_state.load(Ordering::Acquire);

        match (last_state, is_stalled) {
            (false, true) => {
                self.inner.last_state.store(is_stalled, Ordering::Release);
                error!(
                    "{} has been inactive for {}, which exceeds the stall threshold of {}",
                    self.inner.name,
                    format_duration(inactivity),
                    format_duration(self.inner.stall_threshold)
                );
            }
            (true, false) => {
                self.inner.last_state.store(is_stalled, Ordering::Release);
                info!("{} is now active", self.inner.name);
            }
            _ => {}
        }

        is_stalled
    }
}

#[cfg(test)]
mod tests;
