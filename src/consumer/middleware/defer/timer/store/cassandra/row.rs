//! Encode a successor in both the clustering row and the minimum hint.

use super::{CassandraTimerDeferStore, DeferredNextTimer, StoredSuccessor, WaitingHint};
use crate::consumer::middleware::defer::timer::store::{
    CachedTimerEntry, Next, Successor, TimerConflict, Window,
};
use crate::timers::datetime::CompactDateTime;

impl DeferredNextTimer {
    pub(super) fn entry(
        &self,
        store: &CassandraTimerDeferStore,
        retry_count: u32,
        pending: Option<CompactDateTime>,
        waiting: Option<WaitingHint>,
    ) -> Result<CachedTimerEntry, TimerConflict> {
        let tag = self.tag.unwrap_or_default();
        let successor = match &self.successor {
            Some(saved) => saved.decode(store)?,
            None => Successor::Empty,
        };
        successor.validate(tag)?;
        if successor.pending() != (pending == Some(self.time)) {
            return Err(TimerConflict::Invalid);
        }
        Ok(CachedTimerEntry {
            time: self.time,
            tag,
            context: store.extract_context(&self.span),
            successor,
            pending,
            waiting,
            retry_count,
        })
    }
}

impl StoredSuccessor {
    pub(super) fn decode(
        &self,
        store: &CassandraTimerDeferStore,
    ) -> Result<Successor, TimerConflict> {
        let Some((tag, span, written, ttl)) = &self.delivery else {
            return if self.cancelling.is_none() && self.assignment.is_none() {
                Ok(Successor::Empty)
            } else {
                Err(TimerConflict::Invalid)
            };
        };
        let next = Next {
            tag: *tag,
            context: store.extract_context(span),
        };
        let window = Window {
            assignment: self.assignment.ok_or(TimerConflict::Invalid)?,
            written: *written,
            ttl: *ttl,
        };
        Ok(match self.cancelling {
            None => Successor::Waiting(next, window),
            Some(false) => Successor::Adding(next, window),
            Some(true) => Successor::Cancelling(next, window),
        })
    }

    pub(super) fn new(store: &CassandraTimerDeferStore, successor: &Successor) -> Self {
        let (next, window, cancelling) = match successor {
            Successor::Empty => return Self::default(),
            Successor::Waiting(next, window) => (next, window, None),
            Successor::Adding(next, window) => (next, window, Some(false)),
            Successor::Cancelling(next, window) => (next, window, Some(true)),
        };
        Self {
            delivery: Some((
                next.tag,
                store.span_map_from_context(&next.context),
                window.written,
                window.ttl,
            )),
            cancelling,
            assignment: Some(window.assignment),
        }
    }
}
