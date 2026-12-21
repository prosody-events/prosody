//! The timer that a reloaded timer schedules at its own time.

use opentelemetry::Context;
use parking_lot::Mutex;

use crate::timers::TimerChange;
use crate::timers::datetime::CompactDateTime;

/// A timer that the handler of a reloaded timer schedules at the same time.
///
/// **Invariant:** the queue row of a reloaded timer keeps its tag until the
/// reload commits. The queue holds one row for each time, so the context of
/// the reload does not write a schedule at that time. It records the
/// schedule here. The completion removes the row and then applies the
/// schedule. An attempt that ends without a commit drops it.
#[derive(Debug)]
pub(crate) struct Replacement {
    time: CompactDateTime,
    schedule: Mutex<Option<Context>>,
}

impl Replacement {
    /// No schedule yet at `time`, the time of the reloaded timer.
    pub(super) fn new(time: CompactDateTime) -> Self {
        Self {
            time,
            schedule: Mutex::new(None),
        }
    }

    /// The time of the reloaded timer.
    pub(super) fn time(&self) -> CompactDateTime {
        self.time
    }

    /// Records a schedule at the reloaded time with the trace context of its
    /// call. A later schedule replaces it.
    pub(super) fn record(&self, context: Context) {
        *self.schedule.lock() = Some(context);
    }

    /// Drops the recorded schedule, as an unschedule or a clear does.
    pub(super) fn clear(&self) {
        self.schedule.lock().take();
    }

    /// The change that schedules the recorded timer, or `None` when the
    /// handler kept no schedule.
    pub(super) fn change(&self) -> Option<TimerChange> {
        let context = self.schedule.lock().take()?;
        let mut change = TimerChange::default();
        change.schedule(self.time, context);
        Some(change)
    }
}
