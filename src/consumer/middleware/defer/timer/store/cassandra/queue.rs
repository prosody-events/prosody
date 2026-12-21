//! The key owner writes the clustering row, the minimum hint and the retry
//! count in one mutation. A failed write leaves the cache empty.

use super::waiting::request;
use super::{CassandraTimerDeferStore, DeferredNextTimer, StoredSuccessor, WaitingHint, probed};
use crate::Key;
use crate::cassandra::errors::CassandraStoreError;
use crate::consumer::middleware::defer::cache::Cached;
use crate::consumer::middleware::defer::error::CassandraDeferStoreError;
use crate::consumer::middleware::defer::timer::store::{
    CachedTimerEntry, Retry, Successor, TimerConflict, TimerRetryCompletionResult,
};
use crate::timers::Trigger;
use crate::timers::datetime::CompactDateTime;
use scylla::value::MaybeUnset;
use std::time::Instant;
use uuid::Uuid;

pub(super) struct Queue<'a> {
    store: &'a CassandraTimerDeferStore,
    segment: Uuid,
    key: &'a Key,
    cached: Cached<Option<CachedTimerEntry>>,
}

impl Retry {
    fn bind(self) -> MaybeUnset<i32> {
        match self {
            Self::Keep => MaybeUnset::Unset,
            Self::Reset => MaybeUnset::Set(0),
        }
    }
}

impl<'a> Queue<'a> {
    pub(super) async fn new(
        store: &'a CassandraTimerDeferStore,
        key: &'a Key,
    ) -> Result<Self, CassandraDeferStoreError> {
        let (segment, cached) = store.resolve_cache_or_read(key).await?;
        Ok(Self {
            store,
            segment,
            key,
            cached,
        })
    }

    pub(super) fn head(&self) -> Option<&CachedTimerEntry> {
        self.cached.value.as_ref()
    }

    pub(super) fn pending(&self) -> Option<CompactDateTime> {
        self.head()?.pending
    }

    /// A change can move behind an earlier timer. In that case only a
    /// point read can establish which tag still owns its row.
    pub(super) async fn row(
        &self,
        time: CompactDateTime,
    ) -> Result<Option<CachedTimerEntry>, CassandraDeferStoreError> {
        let Some(head) = self.head() else {
            return Ok(None);
        };
        if time <= head.time {
            return Ok((time == head.time).then(|| head.clone()));
        }
        let result = self
            .store
            .session()
            .execute_unpaged(
                &self.store.queries.probe_time,
                (self.segment, self.key.as_ref(), time),
            )
            .await
            .map_err(CassandraStoreError::from)?;
        let Some((row, _)) = probed(result)? else {
            return Ok(None);
        };
        Ok(Some(row.entry(
            self.store,
            head.retry_count,
            head.pending,
            head.waiting,
        )?))
    }

    fn retry_count(&self, retry: Retry) -> u32 {
        match retry {
            Retry::Keep => self.head().map_or(0, |head| head.retry_count),
            Retry::Reset => 0,
        }
    }

    pub(super) fn guard(&self, time: CompactDateTime) -> Result<(), TimerConflict> {
        if self.pending() == Some(time) {
            return Err(TimerConflict::Pending);
        }
        Ok(())
    }

    /// Avoid a probe for a time without a waiting request.
    fn may_wait(&self, time: CompactDateTime) -> bool {
        self.head()
            .and_then(|head| head.waiting)
            .is_some_and(|hint| hint.may_include(time))
    }

    fn waiting_without(&self, time: CompactDateTime) -> Result<Option<WaitingHint>, TimerConflict> {
        self.head()
            .and_then(|head| head.waiting)
            .ok_or(TimerConflict::Invalid)?
            .remove(time)
    }

    pub(super) async fn insert(
        &self,
        trigger: &Trigger,
        retry: Retry,
    ) -> Result<(), CassandraDeferStoreError> {
        self.guard(trigger.time)?;
        if self.may_wait(trigger.time)
            && self
                .row(trigger.time)
                .await?
                .is_some_and(|row| matches!(row.successor, Successor::Waiting(..)))
        {
            return Ok(());
        }
        let row = DeferredNextTimer {
            time: trigger.time,
            tag: Some(trigger.tag),
            span: self.store.span_map_from_context(&trigger.context()),
            successor: None,
        };
        let retry = if self.head().is_none() {
            Retry::Reset
        } else {
            retry
        };
        self.put(&row, retry, self.pending(), &Successor::Empty)
            .await
    }

    pub(super) async fn change(
        &self,
        row: &CachedTimerEntry,
        next: &Successor,
    ) -> Result<(), CassandraDeferStoreError> {
        let pending = next.pending_after(row.time, row.tag, self.pending())?;
        let previous = &row.successor;
        let row = DeferredNextTimer {
            time: row.time,
            tag: Some(row.tag),
            span: self.store.span_map_from_context(&row.context),
            successor: Some(StoredSuccessor::new(self.store, next)),
        };
        self.put(&row, Retry::Keep, pending, previous).await
    }

    pub(super) async fn complete(
        &self,
        row: &CachedTimerEntry,
    ) -> Result<TimerRetryCompletionResult, CassandraDeferStoreError> {
        let pending = self.pending().filter(|&time| time != row.time);
        let Some(next) = row.successor.replacement() else {
            return self.remove(row.time, Retry::Reset).await;
        };
        let replacement = DeferredNextTimer {
            time: row.time,
            tag: Some(next.tag),
            span: self.store.span_map_from_context(&next.context),
            successor: None,
        };
        self.put(&replacement, Retry::Reset, pending, &row.successor)
            .await?;
        Ok(TimerRetryCompletionResult::MoreTimers)
    }

    async fn put(
        &self,
        row: &DeferredNextTimer,
        retry: Retry,
        pending: Option<CompactDateTime>,
        original: &Successor,
    ) -> Result<(), CassandraDeferStoreError> {
        let store = self.store;
        let ttl = store.store.calculate_ttl(row.time);

        let previous = self.head().and_then(|head| head.waiting);
        let requested = row
            .successor
            .as_ref()
            .is_some_and(|saved| saved.delivery.is_some() && saved.cancelling.is_none());
        let was_waiting = matches!(original, Successor::Waiting(..));
        let waiting = if requested {
            Some(request(previous, row.time, ttl, was_waiting)?)
        } else if was_waiting {
            self.waiting_without(row.time)?
        } else {
            previous
        };
        let count = self.retry_count(retry);
        let (head, hint) = match self.head() {
            Some(head) if head.time < row.time => (
                CachedTimerEntry {
                    retry_count: count,
                    pending,
                    waiting,
                    ..head.clone()
                },
                None,
            ),
            _ => (row.entry(store, count, pending, waiting)?, Some(row)),
        };
        let cached = self.cached.then(Some(head), ttl);
        let key = self.key.as_ref();
        let segment = self.segment;
        let retry = retry.bind();
        let hint = MaybeUnset::from_option(hint);
        // A full overwrite must erase an older successor without a tombstone.
        let empty = StoredSuccessor::default();
        let successor = row.successor.as_ref().unwrap_or(&empty);
        let locator = if self.pending() == Some(row.time) || pending == Some(row.time) {
            MaybeUnset::Set(pending)
        } else {
            MaybeUnset::Unset
        };
        let write = async {
            if requested || waiting != previous {
                let limit = waiting.map_or(ttl, |hint| hint.ttl);
                let waiting = waiting.map(WaitingHint::value);
                store
                    .store
                    .execute_unpaged_discard(
                        &store.queries.put_waiting,
                        (
                            segment, key, row.time, &row.span, row.tag, successor, retry, hint,
                            locator, ttl, limit, waiting, segment, key,
                        ),
                    )
                    .await
            } else {
                store
                    .store
                    .execute_unpaged_discard(
                        &store.queries.put,
                        (
                            segment, key, row.time, &row.span, row.tag, successor, retry, hint,
                            locator, ttl,
                        ),
                    )
                    .await
            }
        };
        store.cache.write(self.key, cached, write).await?;
        Ok(())
    }

    pub(super) async fn remove(
        &self,
        time: CompactDateTime,
        retry: Retry,
    ) -> Result<TimerRetryCompletionResult, CassandraDeferStoreError> {
        let Some(head) = self.head() else {
            return Ok(TimerRetryCompletionResult::Completed);
        };
        let store = self.store;
        let key = self.key.as_ref();
        let segment = self.segment;
        let pending = self.pending().filter(|&current| current != time);
        // Completion passes through here only for a row without a successor.
        let waiting = if retry == Retry::Keep
            && self.may_wait(time)
            && self
                .row(time)
                .await?
                .is_some_and(|row| matches!(row.successor, Successor::Waiting(..)))
        {
            self.waiting_without(time)?
        } else {
            head.waiting
        };
        let count = self.retry_count(retry);
        let (entry, hint, ttl) = if time == head.time {
            let probe = Instant::now();
            let result = store
                .session()
                .execute_unpaged(&store.queries.probe_next, (segment, key, time))
                .await
                .map_err(CassandraStoreError::from)?;
            let Some((next, remaining)) = probed(result)? else {
                self.clear().await?;
                return Ok(TimerRetryCompletionResult::Completed);
            };
            let ttl = store.hint_ttl(&next, remaining, probe);
            (
                next.entry(store, count, pending, waiting)?,
                MaybeUnset::Set((ttl != 1_i32).then_some(next)),
                ttl,
            )
        } else {
            if retry == Retry::Keep && waiting == head.waiting {
                store
                    .store
                    .execute_unpaged_discard(
                        &store.queries.remove_deferred_timer,
                        (segment, key, time),
                    )
                    .await?;
                return Ok(TimerRetryCompletionResult::MoreTimers);
            }
            (
                CachedTimerEntry {
                    retry_count: count,
                    pending,
                    waiting,
                    ..head.clone()
                },
                MaybeUnset::Unset,
                store.store.calculate_ttl(head.time),
            )
        };
        let locator = if self.pending() == Some(time) {
            MaybeUnset::Set(None::<CompactDateTime>)
        } else {
            MaybeUnset::Unset
        };
        let limit = waiting.map_or(ttl, |hint| hint.ttl);
        let update = if waiting == head.waiting {
            MaybeUnset::Unset
        } else {
            MaybeUnset::Set(waiting.map(WaitingHint::value))
        };
        let cached = self.cached.then(Some(entry), ttl);
        let write = store.store.execute_unpaged_discard(
            &store.queries.remove,
            (
                segment,
                key,
                time,
                ttl,
                hint,
                retry.bind(),
                locator,
                segment,
                key,
                limit,
                update,
                segment,
                key,
            ),
        );
        store.cache.write(self.key, cached, write).await?;
        Ok(TimerRetryCompletionResult::MoreTimers)
    }

    pub(super) async fn delete(&self) -> Result<(), CassandraDeferStoreError> {
        if self.head().is_none() {
            return Ok(());
        }
        if self.pending().is_some() {
            return Err(TimerConflict::Pending.into());
        }
        self.clear().await
    }

    async fn clear(&self) -> Result<(), CassandraDeferStoreError> {
        let write = self.store.store.execute_unpaged_discard(
            &self.store.queries.delete_key,
            (self.segment, self.key.as_ref()),
        );
        self.store
            .cache
            .write(self.key, Cached::lasting(None), write)
            .await?;
        Ok(())
    }
}
