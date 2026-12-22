//! The [`TimerDeferStore`] operations of [`CassandraTimerDeferStore`]. Each
//! write keeps the `next_timer` static column equal to the minimum live timer
//! row, and updates the write-through cache.

use super::queue::Queue;
use super::{CachedTimerEntry, CassandraTimerDeferStore};
use crate::Key;
use crate::cassandra::errors::CassandraStoreError;
use crate::consumer::middleware::defer::error::CassandraDeferStoreError;
use crate::consumer::middleware::defer::timer::store::{
    Insert, Next, Prepared, Selected, Snapshot, Stamp, TimerDeferStore,
};
use crate::timers::Trigger;
use crate::timers::datetime::CompactDateTime;
use futures::TryStreamExt;
use std::future::Future;
use tokio::task::coop::cooperative;
use tracing::{debug, instrument};

impl TimerDeferStore for CassandraTimerDeferStore {
    type Error = CassandraDeferStoreError;

    #[instrument(level = "debug", skip(self), err(level = "warn"))]
    async fn defer_first_timer(&self, trigger: &Trigger) -> Result<(), Self::Error> {
        Queue::new(self, &trigger.key)
            .await?
            .insert(trigger, Insert::First)
            .await
    }

    #[instrument(level = "debug", skip(self), err(level = "warn"))]
    async fn defer_additional_timer(&self, trigger: &Trigger) -> Result<(), Self::Error> {
        Queue::new(self, &trigger.key)
            .await?
            .insert(trigger, Insert::Transfer)
            .await
    }

    #[instrument(level = "debug", skip(self), err(level = "warn"))]
    async fn get_next_deferred_timer(&self, key: &Key) -> Result<Option<Selected>, Self::Error> {
        let cached = self.cache.get(key);
        let from_cache = cached.is_some();
        let value = match cached {
            Some(entry) => entry,
            None => self.resolve_cache_or_read(key).await?.1,
        };
        let Some(entry) = value.value.clone() else {
            return Ok(None);
        };
        if entry.head.legacy {
            let ttl = entry.head.ttl()?;
            let segment = self.segment_id().await?;
            let mut repaired = entry.clone();
            repaired.head.legacy = false;
            let hint = entry.head.encode(self);
            let write = self.repair(segment, key, hint, ttl);
            self.cache
                .write(key, value.then(Some(repaired), ttl), write)
                .await?;
        }
        Ok(Some(Selected {
            trigger: self.reconstruct_trigger(key, &entry.head, from_cache),
            retry_count: entry.retry_count,
            next: entry.head.next,
            context: entry.head.context,
            assignment: self.assignment,
            snapshot: Some(Snapshot {
                revision: entry.revision,
                expiry: entry.head.expiry,
            }),
        }))
    }

    async fn head(&self, key: &Key) -> Result<Option<(CompactDateTime, u32)>, Self::Error> {
        let (_, cached) = self.resolve_cache_or_read(key).await?;
        Ok(cached
            .value
            .map(|entry| (entry.head.time, entry.retry_count)))
    }

    async fn has_time(&self, key: &Key, time: CompactDateTime) -> Result<bool, Self::Error> {
        Ok(Queue::new(self, key).await?.row(time).await?.is_some())
    }

    fn deferred_times(
        &self,
        key: &Key,
    ) -> impl Future<Output = Result<Vec<CompactDateTime>, Self::Error>> + Send + 'static {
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
                .rows_stream::<(Option<CompactDateTime>,)>()
                .map_err(CassandraStoreError::from)?;

            let mut times = Vec::new();
            while let Some((time,)) = cooperative(rows.try_next())
                .await
                .map_err(CassandraStoreError::from)?
            {
                times.extend(time);
            }
            let split = times.partition_point(|&time| i32::from(time) < 0_i32);
            times.rotate_left(split);
            Ok(times)
        }
    }

    #[instrument(level = "debug", skip(self), err(level = "warn"))]
    async fn prepare(
        &self,
        selected: &Selected,
        next: Option<Next>,
        stage: Option<Stamp>,
    ) -> Result<Prepared, Self::Error> {
        let queue = Queue::new(self, &selected.trigger.key).await?;
        let row = queue.selected(selected).await?;
        queue.plan(row, next, stage).await
    }

    async fn recover(
        &self,
        key: &Key,
        time: CompactDateTime,
        tag: i32,
        next: Option<Next>,
        stage: Option<Stamp>,
    ) -> Result<Prepared, Self::Error> {
        Queue::new(self, key)
            .await?
            .recover(time, tag, next, stage)
            .await
    }

    async fn finish(&self, prepared: Prepared) -> Result<(), Self::Error> {
        let Some(change) = prepared.change else {
            return Ok(());
        };
        Queue::new(self, &prepared.key).await?.finish(change).await
    }

    async fn set_successor(
        &self,
        selected: &Selected,
        next: Option<&Next>,
    ) -> Result<(), Self::Error> {
        Queue::new(self, &selected.trigger.key)
            .await?
            .change(selected, next)
            .await
    }

    async fn clear_except(&self, selected: &Selected) -> Result<(), Self::Error> {
        Queue::new(self, &selected.trigger.key)
            .await?
            .clear_except(selected)
            .await
    }

    #[instrument(level = "debug", skip(self), err(level = "warn"))]
    async fn append_deferred_timer(&self, trigger: &Trigger) -> Result<(), Self::Error> {
        Queue::new(self, &trigger.key)
            .await?
            .insert(trigger, Insert::Schedule)
            .await
    }

    #[instrument(level = "debug", skip(self), err(level = "warn"))]
    async fn remove_deferred_timer(
        &self,
        key: &Key,
        time: CompactDateTime,
    ) -> Result<(), Self::Error> {
        Queue::new(self, key).await?.discard(time).await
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
