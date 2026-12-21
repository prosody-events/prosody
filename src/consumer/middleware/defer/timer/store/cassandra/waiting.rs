//! A bounded duplicate check for requests from explicit commits.

use crate::cassandra::bind_ttl;
use crate::consumer::middleware::defer::timer::store::TimerConflict;
use crate::timers::datetime::CompactDateTime;
use std::num::NonZeroU32;

/// Count the waiting rows and XOR their original times. Removing a time
/// cancels its contribution. At count one the XOR is the remaining time.
/// An expired row can leave an extra count, which only adds probes.
///
/// Update this hint in the same mutation as the row. Use the stored
/// successor to identify a transition, so a repeated write counts once.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct WaitingHint {
    count: NonZeroU32,
    times: i32,
    pub(super) ttl: i32,
}

impl WaitingHint {
    pub(super) fn new(
        (count, times): (i32, i32),
        remaining: Option<i32>,
    ) -> Result<Self, TimerConflict> {
        let count = NonZeroU32::new(count.cast_unsigned()).ok_or(TimerConflict::Invalid)?;
        // Include the rounding second so the hint cannot expire before a row.
        let ttl = remaining.map_or(0_i32, |seconds| {
            bind_ttl(Some(seconds.saturating_add(1).into()))
        });
        Ok(Self { count, times, ttl })
    }

    pub(super) fn value(self) -> (i32, i32) {
        (self.count.get().cast_signed(), self.times)
    }

    pub(super) fn may_include(self, time: CompactDateTime) -> bool {
        self.count.get() > 1_u32 || self.times == time.epoch_seconds().cast_signed()
    }

    pub(super) fn remove(self, time: CompactDateTime) -> Result<Option<Self>, TimerConflict> {
        if !self.may_include(time) {
            return Err(TimerConflict::Invalid);
        }
        Ok(NonZeroU32::new(self.count.get() - 1).map(|count| Self {
            count,
            times: self.times ^ time.epoch_seconds().cast_signed(),
            ttl: self.ttl,
        }))
    }
}

/// Refresh the retention even when a retry writes the same request.
pub(super) fn request(
    previous: Option<WaitingHint>,
    time: CompactDateTime,
    ttl: i32,
    repeated: bool,
) -> Result<WaitingHint, TimerConflict> {
    let bits = time.epoch_seconds().cast_signed();
    let Some(old) = previous else {
        if repeated {
            return Err(TimerConflict::Invalid);
        }
        return Ok(WaitingHint {
            count: NonZeroU32::MIN,
            times: bits,
            ttl,
        });
    };
    let ttl = if old.ttl == 0_i32 || ttl == 0_i32 {
        0_i32
    } else {
        old.ttl.max(ttl)
    };
    if repeated {
        if !old.may_include(time) {
            return Err(TimerConflict::Invalid);
        }
        return Ok(WaitingHint { ttl, ..old });
    }
    let count = old.count.checked_add(1).ok_or(TimerConflict::Invalid)?;
    Ok(WaitingHint {
        count,
        times: old.times ^ bits,
        ttl,
    })
}
