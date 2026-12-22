//! Rows use unsigned times. Cassandra orders the same bits as signed integers.

use super::{CassandraTimerDeferStore, DeferredNextTimer, StoredSuccessor};
use crate::consumer::middleware::defer::timer::store::{Next, Selected, TimerConflict, validate};
use crate::timers::datetime::CompactDateTime;
use opentelemetry::Context;
use std::time::{Duration, Instant};

/// Only a write can prove that the head is the sole live row. Deletions
/// can leave the signed maximum high. This can add a probe but never skip one.
#[derive(Clone, Copy, Debug)]
pub(super) enum Bound {
    OnlyHead,
    AtMost(i32),
}

impl Bound {
    pub(super) fn append(self, head: CompactDateTime, time: CompactDateTime) -> Self {
        if time == head {
            return self;
        }
        let previous = match self {
            Self::OnlyHead => i32::from(head),
            Self::AtMost(bound) => bound,
        };
        Self::AtMost(previous.max(i32::from(time)))
    }
}

/// A copy of one live delivery. Never cache the dispatch span.
#[derive(Clone, Debug)]
pub(super) struct Row {
    pub(super) time: CompactDateTime,
    pub(super) tag: i32,
    pub(super) context: Context,
    pub(super) next: Option<Next>,
    pub(super) expiry: Option<Instant>,
    pub(super) legacy: bool,
}

impl Row {
    pub(super) fn new(time: CompactDateTime, tag: i32, context: Context, ttl: i32) -> Self {
        Self {
            time,
            tag,
            context,
            next: None,
            expiry: expiry(Instant::now(), Some(ttl)),
            legacy: false,
        }
    }

    pub(super) fn selected(selected: &Selected) -> Self {
        Self {
            time: selected.trigger.time,
            tag: selected.trigger.tag,
            context: selected.context.clone(),
            next: selected.next.clone(),
            expiry: selected.snapshot.and_then(|snapshot| snapshot.expiry),
            legacy: false,
        }
    }

    /// Do not renew an old row when it becomes the minimum.
    pub(super) fn ttl(&self) -> Result<i32, TimerConflict> {
        let Some(expiry) = self.expiry else {
            return Ok(0);
        };
        let seconds = expiry.saturating_duration_since(Instant::now()).as_secs();
        if seconds == 0 {
            return Err(TimerConflict::Stale);
        }
        i32::try_from(seconds).map_err(|_| TimerConflict::Invalid)
    }

    pub(super) fn encode(&self, store: &CassandraTimerDeferStore) -> DeferredNextTimer {
        DeferredNextTimer {
            time: self.time,
            tag: (!self.legacy).then_some(self.tag),
            span: store.span_map_from_context(&self.context),
            successor: self.next.as_ref().map(|next| StoredSuccessor {
                tag: next.tag,
                span: store.span_map_from_context(&next.context),
            }),
        }
    }
}

impl DeferredNextTimer {
    pub(super) fn decode(
        &self,
        store: &CassandraTimerDeferStore,
        start: Instant,
        ttl: Option<i32>,
    ) -> Result<Row, TimerConflict> {
        if self.tag.is_none() && self.successor.is_some() {
            return Err(TimerConflict::Invalid);
        }
        let tag = self.tag.unwrap_or_default();
        let next = self.successor.as_ref().map(|saved| Next {
            tag: saved.tag,
            context: store.extract_context(&saved.span),
        });
        validate(tag, next.as_ref())?;
        Ok(Row {
            time: self.time,
            tag,
            context: store.extract_context(&self.span),
            next,
            expiry: expiry(start, ttl),
            legacy: self.tag.is_none(),
        })
    }
}

fn expiry(start: Instant, ttl: Option<i32>) -> Option<Instant> {
    ttl.filter(|&seconds| seconds > 0_i32)
        .map(|seconds| start + Duration::from_secs(u64::from(seconds.cast_unsigned())))
}

/// The next delivery starts its lifetime when the retry moves.
/// Leave one second for the two Cassandra writes to round their TTLs.
pub(super) fn successor_ttl(
    store: &CassandraTimerDeferStore,
    time: CompactDateTime,
    wakeup: Option<CompactDateTime>,
) -> Result<i32, TimerConflict> {
    let ttl = store.store.calculate_ttl(time);
    let Some(deadline) = wakeup else {
        return Ok(ttl);
    };
    let remaining = deadline
        .compact_duration_from_now()
        .map_err(|_| TimerConflict::Stale)?
        .seconds();
    if remaining <= 1 {
        return Err(TimerConflict::Stale);
    }
    let covered = i32::try_from(remaining - 1).unwrap_or(i32::MAX);
    Ok(if ttl > 0_i32 {
        ttl.min(covered)
    } else {
        covered
    })
}
