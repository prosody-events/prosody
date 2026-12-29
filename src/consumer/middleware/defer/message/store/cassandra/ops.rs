//! The [`MessageDeferStore`] operations of [`CassandraMessageDeferStore`].
//! Each write keeps the `next_offset` static column equal to the minimum live
//! offset row, and updates the write-through cache.

use super::CassandraMessageDeferStore;
use crate::cassandra::errors::CassandraStoreError;
use crate::consumer::middleware::defer::cache::Cached;
use crate::consumer::middleware::defer::error::CassandraDeferStoreError;
use crate::consumer::middleware::defer::message::store::{
    MessageDeferStore, MessageRetryCompletionResult,
};
use crate::{Key, Offset};
use smallvec::SmallVec;
use tracing::{debug, instrument};

impl MessageDeferStore for CassandraMessageDeferStore {
    type Error = CassandraDeferStoreError;

    #[instrument(level = "debug", skip(self), err(level = "warn"))]
    async fn defer_first_message(&self, key: &Key, offset: Offset) -> Result<(), Self::Error> {
        // Consult current state so we don't violate I1 when the caller's
        // "fresh key" precondition is violated: the new row must not raise
        // `next_offset` above a lower live offset that already exists.
        let (segment_id, cached) = self.resolve_cache_or_read(key).await?;
        self.defer_first_message_resolved(&segment_id, key, offset, &cached)
            .await
    }

    #[instrument(level = "debug", skip(self), err(level = "warn"))]
    async fn get_next_deferred_message(
        &self,
        key: &Key,
    ) -> Result<Option<(Offset, u32)>, Self::Error> {
        // On a cache miss: one static-column read. The reverse scan skips the
        // FIFO tombstone graveyard at low `offset`.
        let read = async {
            let segment_id = self.segment_id().await?;
            self.read_next_static(&segment_id, key).await
        };
        Ok(self.cache.read(key, read).await?.value)
    }

    #[instrument(level = "debug", skip(self), err(level = "warn"))]
    async fn complete_retry_success(
        &self,
        key: &Key,
        offset: Offset,
    ) -> Result<MessageRetryCompletionResult, Self::Error> {
        self.complete_through(key, offset, offset, None).await
    }

    async fn offsets_after(
        &self,
        key: &Key,
        head: Offset,
        limit: usize,
    ) -> Result<SmallVec<[Offset; 16]>, Self::Error> {
        if limit == 0 {
            return Ok(SmallVec::new());
        }
        let limit = i32::try_from(limit).unwrap_or(i32::MAX);
        let rows = self
            .session()
            .execute_unpaged(
                &self.queries.offsets_after,
                (self.segment_id().await?, key.as_ref(), head, limit),
            )
            .await
            .map_err(CassandraStoreError::from)?
            .into_rows_result()
            .map_err(CassandraStoreError::from)?;
        let mut offsets = SmallVec::with_capacity(rows.rows_num());
        for row in rows
            .rows::<(Option<Offset>,)>()
            .map_err(CassandraStoreError::from)?
        {
            let (offset,) = row.map_err(CassandraStoreError::from)?;
            offsets.extend(offset);
        }
        Ok(offsets)
    }

    async fn complete_through(
        &self,
        key: &Key,
        offset: Offset,
        last: Offset,
        retry: Option<Offset>,
    ) -> Result<MessageRetryCompletionResult, Self::Error> {
        let (segment_id, cached) = self.resolve_cache_or_read(key).await?;
        let ttl = self.store.base_ttl();

        // A `None` value means no live offsets. Still need
        // to clean up the partition because `retry_count` may hold an orphan
        // value from a prior `set_retry_count`; leaving it leaks state that
        // differs from the memory store / model.
        let Some((cur_next, _cur_rc)) = cached.value else {
            self.delete_key(key).await?;
            return Ok(MessageRetryCompletionResult::Completed);
        };

        if cur_next == offset {
            // FIFO hot path: probe for the successor before deleting
            let found_next = self.offsets_after(key, last, 1).await?.first().copied();
            if let Some(next_offset) = found_next {
                let retry = retry == Some(next_offset);
                let next = cached.then(Some((next_offset, u32::from(retry))), ttl.into());
                let write = self.session().execute_unpaged(
                    &self.queries.batch_complete_retry,
                    (
                        &segment_id,
                        key.as_ref(),
                        offset,
                        last,
                        ttl,
                        next_offset,
                        i32::from(retry),
                        &segment_id,
                        key.as_ref(),
                    ),
                );
                self.cache
                    .write(key, next, write)
                    .await
                    .map_err(CassandraStoreError::from)?;
                Ok(MessageRetryCompletionResult::MoreMessages)
            } else {
                self.delete_key(key).await?;
                Ok(MessageRetryCompletionResult::Completed)
            }
        } else {
            // Non-FIFO path: offset is not the minimum; leave next_offset alone
            let next = cached.then(Some((cur_next, 0)), ttl.into());
            let write = self.session().execute_unpaged(
                &self.queries.batch_complete_retry_no_advance,
                (
                    &segment_id,
                    key.as_ref(),
                    offset,
                    ttl,
                    &segment_id,
                    key.as_ref(),
                ),
            );
            self.cache
                .write(key, next, write)
                .await
                .map_err(CassandraStoreError::from)?;
            Ok(MessageRetryCompletionResult::MoreMessages)
        }
    }

    #[instrument(level = "debug", skip(self), err(level = "warn"))]
    async fn append_deferred_message(&self, key: &Key, offset: Offset) -> Result<(), Self::Error> {
        let (segment_id, cached) = self.resolve_cache_or_read(key).await?;
        let ttl = self.store.base_ttl();

        match cached.value {
            None => {
                // Empty partition: precondition violation (caller should have
                // used defer_first_message). Recover via the shared
                // first-deferral INSERT, which writes retry_count = 0 and so
                // wipes any orphan static left by a prior set_retry_count.
                self.defer_first_message_resolved(&segment_id, key, offset, &cached)
                    .await?;
            }
            Some((cur_next, cur_rc)) if offset < cur_next => {
                // Out-of-order: lower next_offset in the same BATCH as the
                // INSERT
                let next = cached.then(Some((offset, cur_rc)), ttl.into());
                let write = self.session().execute_unpaged(
                    &self.queries.batch_append_with_next,
                    (
                        &segment_id,
                        key.as_ref(),
                        offset,
                        ttl,
                        ttl,
                        offset,
                        &segment_id,
                        key.as_ref(),
                    ),
                );
                self.cache
                    .write(key, next, write)
                    .await
                    .map_err(CassandraStoreError::from)?;
            }
            Some(_) => {
                // Monotonic append: cur_next remains the minimum, just INSERT
                self.session()
                    .execute_unpaged(
                        &self.queries.insert_deferred_message_without_retry_count,
                        (&segment_id, key.as_ref(), offset, ttl),
                    )
                    .await
                    .map_err(CassandraStoreError::from)?;
            }
        }

        Ok(())
    }

    #[instrument(level = "debug", skip(self), err(level = "warn"))]
    async fn remove_deferred_message(&self, key: &Key, offset: Offset) -> Result<(), Self::Error> {
        let (segment_id, cached) = self.resolve_cache_or_read(key).await?;
        let ttl = self.store.base_ttl();

        let cur_next = cached.value.map(|(o, _)| o);

        if cur_next == Some(offset) {
            let found_next = self.offsets_after(key, offset, 1).await?.first().copied();
            match found_next {
                Some(next_offset) => {
                    let cur_rc = cached.value.map_or(0, |(_, rc)| rc);
                    let next = cached.then(Some((next_offset, cur_rc)), ttl.into());
                    let write = self.session().execute_unpaged(
                        &self.queries.batch_remove_and_repair_next,
                        (
                            &segment_id,
                            key.as_ref(),
                            offset,
                            ttl,
                            next_offset,
                            &segment_id,
                            key.as_ref(),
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
            self.session()
                .execute_unpaged(
                    &self.queries.remove_deferred_message,
                    (&segment_id, key.as_ref(), offset),
                )
                .await
                .map_err(CassandraStoreError::from)?;
        }

        Ok(())
    }

    #[instrument(level = "debug", skip(self), err(level = "warn"))]
    async fn set_retry_count(&self, key: &Key, retry_count: u32) -> Result<(), Self::Error> {
        // No-op on a partition with no live messages. Cassandra's blind UPDATE
        // upserts a static-only row and leaves an orphan retry_count after
        // all messages have been processed. resolve_cache_or_read also fires
        // legacy repair, so a partition with clustering rows but a NULL
        // next_offset still resolves as Some(_) here.
        let (segment_id, cached) = self.resolve_cache_or_read(key).await?;
        let Some((cur_next, _)) = cached.value else {
            debug!(key = %key, "The key has no deferred messages, so Prosody does not change the retry count");
            return Ok(());
        };

        let ttl = self.store.base_ttl();
        let retry_count_i32: i32 = retry_count.try_into().unwrap_or(i32::MAX);

        let next = cached.then(Some((cur_next, retry_count)), ttl.into());
        let write = self.session().execute_unpaged(
            &self.queries.update_retry_count,
            (ttl, retry_count_i32, &segment_id, key.as_ref()),
        );
        self.cache
            .write(key, next, write)
            .await
            .map_err(CassandraStoreError::from)?;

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

        Ok(())
    }
}
