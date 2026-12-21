//! The [`TimerDeferStore`] operations of [`CassandraTimerDeferStore`]. Each
//! write keeps the `next_timer` static column equal to the minimum live timer
//! row, and updates the write-through cache.

use super::queue::Queue;
use super::{CassandraTimerDeferStore, StoredSuccessor};
use crate::Key;
use crate::cassandra::errors::CassandraStoreError;
use crate::consumer::middleware::defer::error::CassandraDeferStoreError;
use crate::consumer::middleware::defer::timer::store::{
    CachedTimerEntry, Head, Retry, Successor, TimerConflict, TimerDeferStore,
    TimerRetryCompletionResult,
};
use crate::timers::Trigger;
use crate::timers::datetime::CompactDateTime;
use futures::TryStreamExt;
use std::future::Future;
use tokio::task::coop::cooperative;
use tracing::{debug, instrument};
use uuid::Uuid;

impl TimerDeferStore for CassandraTimerDeferStore {
    type Error = CassandraDeferStoreError;

    fn assignment(&self) -> Uuid {
        self.assignment
    }

    #[instrument(level = "debug", skip(self), err(level = "warn"))]
    async fn defer_first_timer(&self, trigger: &Trigger) -> Result<(), Self::Error> {
        Queue::new(self, &trigger.key)
            .await?
            .insert(trigger, Retry::Reset)
            .await
    }

    #[instrument(level = "debug", skip(self), err(level = "warn"))]
    async fn read_head(&self, key: &Key) -> Result<Option<Head>, Self::Error> {
        // Cache hit — a fresh span is created from the cached Context and
        // attributed as cached
        if let Some(cached) = self.cache.get(key) {
            return Ok(cached.value.map(|entry| {
                let trigger = self.reconstruct_trigger(key, &entry, true);
                (
                    trigger,
                    entry.retry_count,
                    entry.successor,
                    entry.pending.is_some(),
                )
            }));
        }

        // Cache miss: single static-column + UDT read, reverse-scan skips
        // the FIFO tombstone graveyard at low `original_time`.
        let read = async {
            let segment_id = self.segment_id().await?;
            self.read_next_static(&segment_id, key).await
        };
        let entry_opt = self.cache.read(key, read).await?.value;

        Ok(entry_opt.map(|entry| {
            let trigger = self.reconstruct_trigger(key, &entry, false);
            (
                trigger,
                entry.retry_count,
                entry.successor,
                entry.pending.is_some(),
            )
        }))
    }

    async fn pending(&self, key: &Key) -> Result<Option<(Trigger, Successor)>, Self::Error> {
        let queue = Queue::new(self, key).await?;
        let Some(time) = queue.pending() else {
            return Ok(None);
        };
        let row = queue.row(time).await?.ok_or(TimerConflict::Invalid)?;
        let cached = queue.head().is_some_and(|head| head.time == time);
        Ok(Some((
            self.reconstruct_trigger(key, &row, cached),
            row.successor,
        )))
    }

    async fn has_pending(&self, key: &Key) -> Result<bool, Self::Error> {
        let queue = Queue::new(self, key).await?;
        let Some(head) = queue.head() else {
            return Ok(false);
        };
        if queue.pending().is_some() || !matches!(head.successor, Successor::Empty) {
            return Ok(true);
        }
        let segment = self.segment_id().await?;
        let mut rows = self
            .session()
            .execute_iter(self.queries.successors.clone(), (segment, key.as_ref()))
            .await
            .map_err(CassandraStoreError::from)?
            .rows_stream::<(Option<StoredSuccessor>,)>()
            .map_err(CassandraStoreError::from)?;
        while let Some((value,)) = cooperative(rows.try_next())
            .await
            .map_err(CassandraStoreError::from)?
        {
            if let Some(saved) = value
                && !matches!(saved.decode(self)?, Successor::Empty)
            {
                return Ok(true);
            }
        }
        Ok(false)
    }

    fn scan(
        &self,
        key: &Key,
    ) -> impl Future<Output = Result<(Vec<CompactDateTime>, bool), Self::Error>> + Send + 'static
    {
        let store = self.store.clone();
        let query = self.queries.get_deferred_times.clone();
        let segment = self.segment.clone();
        let key = key.clone();

        async move {
            let segment_id = segment.get().await?.id();
            let mut rows = store
                .session()
                .execute_iter(query, (&segment_id, key.as_ref()))
                .await
                .map_err(CassandraStoreError::from)?
                .rows_stream::<(Option<CompactDateTime>, Option<CompactDateTime>)>()
                .map_err(CassandraStoreError::from)?;

            let mut times = Vec::new();
            let mut pending = false;
            while let Some((time, change)) = cooperative(rows.try_next())
                .await
                .map_err(CassandraStoreError::from)?
            {
                times.extend(time);
                pending |= change.is_some();
            }
            Ok((times, pending))
        }
    }

    #[instrument(level = "debug", skip(self), err(level = "warn"))]
    async fn complete_retry_success(
        &self,
        key: &Key,
        time: CompactDateTime,
        tag: i32,
    ) -> Result<TimerRetryCompletionResult, Self::Error> {
        let queue = Queue::new(self, key).await?;
        let Some(row) = queue.row(time).await?.filter(|row| row.tag == tag) else {
            return Ok(if queue.head().is_some() {
                TimerRetryCompletionResult::MoreTimers
            } else {
                TimerRetryCompletionResult::Completed
            });
        };
        queue.complete(&row).await
    }

    #[instrument(level = "debug", skip(self, next), err(level = "warn"))]
    async fn set_successor(
        &self,
        key: &Key,
        time: CompactDateTime,
        tag: i32,
        next: &Successor,
    ) -> Result<(), Self::Error> {
        let queue = Queue::new(self, key).await?;
        let row = queue
            .row(time)
            .await?
            .filter(|row| row.tag == tag)
            .ok_or(TimerConflict::Stale)?;
        queue.change(&row, next).await
    }

    #[instrument(level = "debug", skip(self), err(level = "warn"))]
    async fn append_deferred_timer(&self, trigger: &Trigger) -> Result<(), Self::Error> {
        Queue::new(self, &trigger.key)
            .await?
            .insert(trigger, Retry::Keep)
            .await
    }

    #[instrument(level = "debug", skip(self), err(level = "warn"))]
    async fn remove_deferred_timer(
        &self,
        key: &Key,
        time: CompactDateTime,
    ) -> Result<(), Self::Error> {
        let queue = Queue::new(self, key).await?;
        queue.guard(time)?;
        queue.remove(time, Retry::Keep).await?;
        Ok(())
    }

    #[instrument(level = "debug", skip(self), err(level = "warn"))]
    async fn set_retry_count(&self, key: &Key, retry_count: u32) -> Result<(), Self::Error> {
        // No-op on a partition with no live timers. Cassandra's blind UPDATE
        // upserts a static-only row and leaves an orphan retry_count after
        // all timers have been processed. resolve_cache_or_read also fires
        // legacy repair, so a partition with clustering rows but a NULL
        // next_timer still resolves as Some(_) here.
        let (segment_id, cached) = self.resolve_cache_or_read(key).await?;
        let Some(entry) = cached.value.clone() else {
            debug!(key = %key, "The key has no deferred timers, so Prosody does not change the retry count");
            return Ok(());
        };

        let ttl = self.store.base_ttl();
        let retry_count_i32: i32 = retry_count.try_into().unwrap_or(i32::MAX);

        let next = cached.then(
            Some(CachedTimerEntry {
                retry_count,
                ..entry
            }),
            ttl.into(),
        );
        let write = self.session().execute_unpaged(
            &self.queries.update_retry_count,
            (ttl, retry_count_i32, &segment_id, key.as_ref()),
        );
        self.cache
            .write(key, next, write)
            .await
            .map_err(CassandraStoreError::from)?;

        debug!(key = %key, retry_count, "Prosody updated the retry count");
        Ok(())
    }

    #[instrument(level = "debug", skip(self), err(level = "warn"))]
    async fn delete_key(&self, key: &Key) -> Result<(), Self::Error> {
        Queue::new(self, key).await?.delete().await
    }
}
