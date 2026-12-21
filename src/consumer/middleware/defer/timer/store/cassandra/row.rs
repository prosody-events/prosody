//! Encode a successor in both the clustering row and the minimum hint.

use super::{CassandraTimerDeferStore, DeferredNextTimer, StoredSuccessor};
use crate::consumer::middleware::defer::timer::store::{
    CachedTimerEntry, Next, Successor, TimerConflict, Window,
};
use crate::timers::datetime::CompactDateTime;

impl CassandraTimerDeferStore {
    pub(super) fn entry(
        &self,
        row: &DeferredNextTimer,
        retry_count: u32,
        pending: Option<CompactDateTime>,
        waiting_ttl: Option<i32>,
    ) -> Result<CachedTimerEntry, TimerConflict> {
        let tag = row.tag.unwrap_or_default();
        let successor = self.decode(row.successor.as_ref())?;
        successor.validate(tag)?;
        if successor.pending() != (pending == Some(row.time)) {
            return Err(TimerConflict::Invalid);
        }
        Ok(CachedTimerEntry {
            time: row.time,
            tag,
            context: self.extract_context(&row.span),
            successor,
            pending,
            waiting_ttl,
            retry_count,
        })
    }

    fn decode(&self, stored: Option<&StoredSuccessor>) -> Result<Successor, TimerConflict> {
        let Some(stored) = stored else {
            return Ok(Successor::Empty);
        };
        let Some((tag, span, written, ttl)) = &stored.delivery else {
            return if stored.cancelling.is_none() {
                Ok(Successor::Empty)
            } else {
                Err(TimerConflict::Invalid)
            };
        };
        let next = Next {
            tag: *tag,
            context: self.extract_context(span),
        };
        let window = Window {
            written: *written,
            ttl: *ttl,
        };
        Ok(match stored.cancelling {
            None => Successor::Waiting(next, window),
            Some(false) => Successor::Adding(next, window),
            Some(true) => Successor::Cancelling(next, window),
        })
    }

    pub(super) fn encode(&self, successor: &Successor) -> StoredSuccessor {
        let (next, window, cancelling) = match successor {
            Successor::Empty => return StoredSuccessor::default(),
            Successor::Waiting(next, window) => (next, window, None),
            Successor::Adding(next, window) => (next, window, Some(false)),
            Successor::Cancelling(next, window) => (next, window, Some(true)),
        };
        StoredSuccessor {
            delivery: Some((
                next.tag,
                self.span_map_from_context(&next.context),
                window.written,
                window.ttl,
            )),
            cancelling,
        }
    }
}
