//! The [`TimerDeferStore`] operations of [`CassandraTimerDeferStore`]. Each
//! write keeps the `next_timer` static column equal to the minimum live timer
//! row, and updates the write-through cache.

use super::{CassandraTimerDeferStore, Queries};
use crate::cassandra::CassandraStore;
use crate::cassandra::errors::CassandraStoreError;
use crate::consumer::middleware::defer::cache::Cached;
use crate::consumer::middleware::defer::error::CassandraDeferStoreError;
use crate::consumer::middleware::defer::timer::store::cassandra::queries::DeferredNextTimer;
use crate::consumer::middleware::defer::timer::store::{
    CachedTimerEntry, TimerDeferStore, TimerRetryCompletionResult,
};
use crate::timers::Trigger;
use crate::timers::datetime::CompactDateTime;
use crate::{Key, SegmentId};
use futures::TryStreamExt;
use std::future::Future;
use std::sync::Arc;
use tracing::{debug, instrument};

/// Reads the queue directly. A query cannot create a segment or fill the writer
/// cache.
#[derive(Clone)]
pub(crate) struct DeferredTimers {
    store: CassandraStore,
    queries: Arc<Queries>,
}

impl DeferredTimers {
    pub(super) fn new(store: &CassandraStore, queries: &Arc<Queries>) -> Self {
        Self {
            store: store.clone(),
            queries: queries.clone(),
        }
    }

    pub(crate) async fn times(
        &self,
        segment: SegmentId,
        key: &Key,
    ) -> Result<Vec<CompactDateTime>, CassandraDeferStoreError> {
        self.store
            .session()
            .execute_iter(
                self.queries.get_deferred_times.clone(),
                (&segment, key.as_ref()),
            )
            .await
            .map_err(CassandraStoreError::from)?
            .rows_stream::<(Option<CompactDateTime>,)>()
            .map_err(CassandraStoreError::from)?
            .try_filter_map(|(time_opt,)| async move { Ok(time_opt) })
            .try_collect()
            .await
            .map_err(CassandraStoreError::from)
            .map_err(CassandraDeferStoreError::from)
    }
}

impl TimerDeferStore for CassandraTimerDeferStore {
    type Error = CassandraDeferStoreError;

    #[instrument(level = "debug", skip(self), err(level = "warn"))]
    async fn defer_first_timer(&self, trigger: &Trigger) -> Result<(), Self::Error> {
        // Consult current state so we don't violate I1 when the caller's
        // "fresh key" precondition is violated: the new row must not raise
        // `next_timer` above a lower live time that already exists.
        let (segment_id, cached) = self.resolve_cache_or_read(&trigger.key).await?;
        self.defer_first_timer_resolved(&segment_id, trigger, &cached)
            .await?;

        debug!(key = %trigger.key, time = %trigger.time, "Prosody stored the first deferred timer for the key");
        Ok(())
    }

    #[instrument(level = "debug", skip(self), err(level = "warn"))]
    async fn get_next_deferred_timer(
        &self,
        key: &Key,
    ) -> Result<Option<(Trigger, u32)>, Self::Error> {
        // Cache hit — a fresh span is created from the cached Context and
        // attributed as cached
        if let Some(cached) = self.cache.get(key) {
            return Ok(cached.value.map(|entry| {
                let trigger = self.reconstruct_trigger(key, &entry, true);
                (trigger, entry.retry_count)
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
            (trigger, entry.retry_count)
        }))
    }

    fn deferred_times(
        &self,
        key: &Key,
    ) -> impl Future<Output = Result<Vec<CompactDateTime>, Self::Error>> + Send + 'static {
        let reader = DeferredTimers::new(&self.store, &self.queries);
        let segment = self.segment.clone();
        let key = key.clone();
        async move { reader.times(segment.get().await?.id(), &key).await }
    }

    #[instrument(level = "debug", skip(self), err(level = "warn"))]
    async fn complete_retry_success(
        &self,
        key: &Key,
        time: CompactDateTime,
    ) -> Result<TimerRetryCompletionResult, Self::Error> {
        let (segment_id, cached) = self.resolve_cache_or_read(key).await?;

        // Empty partition: precondition violation. delete_key wipes any
        // orphan static (matching message store) and reports Completed.
        let Some(entry) = cached.value.clone() else {
            self.delete_key(key).await?;
            return Ok(TimerRetryCompletionResult::Completed);
        };

        let cur_next_time = Some(entry.time);

        if cur_next_time == Some(time) {
            // FIFO hot path: probe for the successor before deleting
            let found = self.probe_next(&segment_id, key, time).await?;
            if let Some(next_udt) = found {
                // Match next_timer's TTL to the referenced successor row so the
                // static hint cannot expire before the row it points to.
                let ttl = self.store.calculate_ttl(next_udt.time);
                let next = cached.then(Some(self.udt_to_cache_entry(&next_udt)), ttl);
                let write = self.session().execute_unpaged(
                    &self.queries.batch_complete_retry,
                    (
                        &segment_id,
                        key.as_ref(),
                        time,
                        ttl,
                        &next_udt,
                        &segment_id,
                        key.as_ref(),
                    ),
                );
                self.cache
                    .write(key, next, write)
                    .await
                    .map_err(CassandraStoreError::from)?;

                debug!(key = %key, time = %time, next_time = %next_udt.time, "A deferred timer finished, so Prosody moves to the next deferred timer of the key");
                Ok(TimerRetryCompletionResult::MoreTimers)
            } else {
                self.delete_key(key).await?;
                debug!(key = %key, time = %time, "The last deferred timer for the key finished");
                Ok(TimerRetryCompletionResult::Completed)
            }
        } else {
            // Non-FIFO path: offset is not the minimum; leave next_timer alone.
            // Only retry_count is rewritten — base_ttl is safe
            // (read_next_static defaults retry_opt = None to 0, matching the
            // value being written).
            let ttl = self.store.base_ttl();
            // cur_next is unchanged; retry_count reset to 0
            let entry = CachedTimerEntry {
                retry_count: 0,
                ..entry
            };
            let next = cached.then(Some(entry), ttl.into());
            let write = self.session().execute_unpaged(
                &self.queries.batch_complete_retry_no_advance,
                (
                    &segment_id,
                    key.as_ref(),
                    time, // DELETE params
                    ttl,
                    &segment_id,
                    key.as_ref(), // UPDATE retry_count=0 params
                ),
            );
            self.cache
                .write(key, next, write)
                .await
                .map_err(CassandraStoreError::from)?;
            Ok(TimerRetryCompletionResult::MoreTimers)
        }
    }

    #[instrument(level = "debug", skip(self), err(level = "warn"))]
    async fn append_deferred_timer(&self, trigger: &Trigger) -> Result<(), Self::Error> {
        let (segment_id, cached) = self.resolve_cache_or_read(&trigger.key).await?;
        let ttl = self.store.calculate_ttl(trigger.time);
        let span_map = self.inject_span_context(trigger);

        match &cached.value {
            None => {
                // Empty partition: precondition violation (caller should have
                // used defer_first_timer). Recover via the shared
                // first-deferral INSERT, which writes retry_count = 0 and so
                // wipes any orphan static left by a prior set_retry_count.
                self.defer_first_timer_resolved(&segment_id, trigger, &cached)
                    .await?;
            }
            Some(entry) if trigger.time <= entry.time => {
                // Out-of-order, or a new row at the minimum time: rewrite
                // next_timer in the same BATCH, so it keeps the row's span
                // and tag (I4).
                let new_udt = DeferredNextTimer {
                    time: trigger.time,
                    span: span_map.clone(),
                    tag: Some(trigger.tag),
                };
                let entry = CachedTimerEntry {
                    retry_count: entry.retry_count,
                    ..self.udt_to_cache_entry(&new_udt)
                };
                let next = cached.then(Some(entry), ttl);
                let write = self.session().execute_unpaged(
                    &self.queries.batch_append_with_next,
                    (
                        &segment_id,
                        trigger.key.as_ref(),
                        trigger.time,
                        &span_map,
                        trigger.tag,
                        ttl, // INSERT params
                        ttl,
                        &new_udt,
                        &segment_id,
                        trigger.key.as_ref(), // UPDATE params
                    ),
                );
                self.cache
                    .write(&trigger.key, next, write)
                    .await
                    .map_err(CassandraStoreError::from)?;
            }
            Some(_) => {
                // Monotonic append: current next_timer remains the minimum,
                // just INSERT
                self.session()
                    .execute_unpaged(
                        &self.queries.insert_deferred_timer_without_retry_count,
                        (
                            &segment_id,
                            trigger.key.as_ref(),
                            trigger.time,
                            &span_map,
                            trigger.tag,
                            ttl,
                        ),
                    )
                    .await
                    .map_err(CassandraStoreError::from)?;
            }
        }

        debug!(key = %trigger.key, time = %trigger.time, "Prosody added a deferred timer to the key's queue");
        Ok(())
    }

    #[instrument(level = "debug", skip(self), err(level = "warn"))]
    async fn remove_deferred_timer(
        &self,
        key: &Key,
        time: CompactDateTime,
    ) -> Result<(), Self::Error> {
        let (segment_id, cached) = self.resolve_cache_or_read(key).await?;

        let cur_next_time = cached.value.as_ref().map(|e| e.time);

        if cur_next_time == Some(time) {
            // Min-removal: must repair next_timer in the same BATCH
            let found = self.probe_next(&segment_id, key, time).await?;
            match found {
                Some(next_udt) => {
                    // Match next_timer's TTL to the referenced successor row so
                    // the static hint cannot expire before the row it points
                    // to.
                    let ttl = self.store.calculate_ttl(next_udt.time);
                    let entry = CachedTimerEntry {
                        retry_count: cached.value.as_ref().map_or(0, |e| e.retry_count),
                        ..self.udt_to_cache_entry(&next_udt)
                    };
                    let next = cached.then(Some(entry), ttl);
                    let write = self.session().execute_unpaged(
                        &self.queries.batch_remove_and_repair_next,
                        (
                            &segment_id,
                            key.as_ref(),
                            time, // DELETE params
                            ttl,
                            &next_udt,
                            &segment_id,
                            key.as_ref(), // UPDATE params
                        ),
                    );
                    self.cache
                        .write(key, next, write)
                        .await
                        .map_err(CassandraStoreError::from)?;
                }
                None => {
                    self.delete_key(key).await?;
                }
            }
        } else {
            // Non-min removal: plain DELETE, next_timer unchanged
            self.session()
                .execute_unpaged(
                    &self.queries.remove_deferred_timer,
                    (&segment_id, key.as_ref(), time),
                )
                .await
                .map_err(CassandraStoreError::from)?;
        }

        debug!(key = %key, time = %time, "Prosody removed a deferred timer");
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
        let segment_id = self.segment_id().await?;

        let write = self
            .session()
            .execute_unpaged(&self.queries.delete_key, (&segment_id, key.as_ref()));
        self.cache
            .write(key, Cached::lasting(None), write)
            .await
            .map_err(CassandraStoreError::from)?;

        debug!(key = %key, "Prosody deleted the deferred timers of the key");
        Ok(())
    }
}
