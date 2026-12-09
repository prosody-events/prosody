//! The slab size migration of a v2 or later segment: it moves each trigger
//! to the slab of the new size, records the new size, and then removes the
//! old slabs.

use super::MIGRATION_SLAB_CONCURRENCY;
use crate::timers::DELETE_CONCURRENCY;
use crate::timers::duration::CompactDuration;
use crate::timers::slab::Slab;
use crate::timers::store::cassandra::{CassandraTriggerStore, CassandraTriggerStoreError};
use crate::timers::store::operations::TriggerOperations;
use crate::timers::store::{Segment, SegmentId, SegmentVersion, SlabId, StoredSegment};
use ahash::HashSet;
use futures::{StreamExt, TryStreamExt, stream};
use tokio::task::coop::cooperative;
use tracing::{debug, info, instrument, warn};

/// Checks if a segment needs slab size migration.
#[must_use]
pub(crate) fn needs_slab_size_migration(
    segment: &Segment,
    desired_slab_size: CompactDuration,
) -> bool {
    segment.slab_size != desired_slab_size
}

/// Migrates triggers from old slabs to new slabs with recalculated slab IDs.
///
/// Processes slabs concurrently (bounded by [`MIGRATION_SLAB_CONCURRENCY`]),
/// streaming triggers within each slab sequentially. Returns the set of new
/// slab IDs created during migration.
async fn migrate_triggers_to_new_slabs(
    store: &CassandraTriggerStore,
    segment: &Segment,
    old_slab_ids: &[SlabId],
    desired_slab_size: CompactDuration,
) -> Result<HashSet<SlabId>, CassandraTriggerStoreError> {
    // Process slabs concurrently, streaming triggers within each slab
    let new_slab_id_sets: Vec<HashSet<SlabId>> = stream::iter(old_slab_ids.iter().copied())
        .map(|old_slab_id| {
            let store = store.clone();

            async move {
                let old_slab_size = segment.slab_size;
                let old_slab = Slab::new(old_slab_id, old_slab_size);
                let mut new_slab_ids = HashSet::default();
                let trigger_stream = store.get_slab_triggers_all_types(old_slab);
                tokio::pin!(trigger_stream);

                while let Some(trigger) = cooperative(trigger_stream.try_next()).await? {
                    let new_slab = Slab::from_time(desired_slab_size, trigger.time);

                    // Register new slab metadata if first time seeing this ID
                    if new_slab_ids.insert(new_slab.id()) {
                        store.insert_slab(new_slab.clone()).await?;
                    }

                    // Write trigger to new slab (key table unchanged)
                    store.insert_slab_trigger(new_slab, trigger).await?;
                }

                debug!(
                    "Migrated old slab {old_slab_id} to {} new unique slabs",
                    new_slab_ids.len()
                );

                Ok::<_, CassandraTriggerStoreError>(new_slab_ids)
            }
        })
        .buffer_unordered(MIGRATION_SLAB_CONCURRENCY)
        .try_collect()
        .await?;

    // Merge all new slab IDs from all old slabs
    let new_slab_ids: HashSet<SlabId> = new_slab_id_sets.into_iter().flatten().collect();

    debug!(
        "Migrated {} old slabs to {} new unique slab IDs",
        old_slab_ids.len(),
        new_slab_ids.len()
    );

    Ok(new_slab_ids)
}

/// Removes the old slabs, and keeps each metadata row that a new slab shares.
///
/// A trigger row lives in the partition `(segment_id, slab_size, id)`. An old
/// and a new slab with the same `slab_id` but another `slab_size` are two
/// partitions. Keep the shared metadata row of a reused `slab_id`. Delete each
/// old trigger partition.
///
/// For example, with a reused `slab_id` of 2 and a change from 100 to 30:
/// - Delete the old partition `(segment_id, 100, 2)`.
/// - Keep the new partition `(segment_id, 30, 2)`.
/// - Keep the metadata row `(segment_id, 2)`, which both slabs share.
async fn cleanup_old_slabs_with_overlap_protection(
    store: &CassandraTriggerStore,
    segment_id: SegmentId,
    old_slab_size: CompactDuration,
    old_slab_ids: Vec<SlabId>,
    new_slab_ids: &HashSet<SlabId>,
) {
    let old_slab_count = old_slab_ids.len();
    let reused_count = old_slab_ids
        .iter()
        .filter(|id| new_slab_ids.contains(id))
        .count();

    if reused_count > 0 {
        debug!(
            "{} slab IDs are reused by the new slab_size. Their metadata stays, and their old \
             triggers are cleared.",
            reused_count
        );
    }

    debug!("Cleaning up {old_slab_count} old slabs for segment {segment_id}");

    // Each old slab clears its triggers. Only a slab that is not reused
    // deletes its metadata.
    stream::iter(old_slab_ids)
        .for_each_concurrent(DELETE_CONCURRENCY, |slab_id| {
            let store = store.clone();
            let is_reused = new_slab_ids.contains(&slab_id);

            async move {
                // A reused slab shares its metadata row in `timer_segments`.
                if !is_reused && let Err(error) = store.delete_slab(slab_id).await {
                    warn!(
                        "Failed to delete metadata for old slab {slab_id} (segment {segment_id}): \
                         {error:#}"
                    );
                    // A failed metadata delete still clears the triggers.
                }

                // The old triggers have their own partition, because the
                // partition key holds the old slab size.
                let old_slab = Slab::new(slab_id, old_slab_size);
                if let Err(error) = store.clear_slab_triggers(&old_slab).await {
                    warn!(
                        "Failed to clear triggers for old slab {slab_id} (segment {segment_id}): \
                         {error:#}"
                    );
                }
            }
        })
        .await;

    debug!(
        "Cleaned up {old_slab_count} old slabs for segment {segment_id} ({reused_count} metadata \
         deletions skipped for reused IDs)"
    );
}

/// Migrates a v2 segment to a new slab size.
///
/// Reads each trigger from the slabs of the old size, and writes it to the
/// slab of the new size. Then it records the new `slab_size` and the converted
/// slab watermark, and removes the old slabs.
///
/// Only the Cassandra store migrates. The version migration must run first. A
/// V1 segment has no slab layout, so the function logs a warning and returns
/// it unchanged.
#[instrument(level = "debug", skip(store, stored), fields(segment_id = %stored.segment.id), err(level = "warn"))]
pub(crate) async fn migrate_slab_size(
    store: &CassandraTriggerStore,
    stored: StoredSegment,
    desired_slab_size: CompactDuration,
) -> Result<StoredSegment, CassandraTriggerStoreError> {
    let segment = &stored.segment;
    let segment_id = segment.id;
    let old_slab_size = segment.slab_size;

    // Every version after V1 has the slab layout.
    if segment.version == SegmentVersion::V1 {
        warn!(
            "Cannot migrate slab_size for segment {segment_id}: segment is v1. Run version \
             migration first."
        );
        return Ok(stored);
    }

    info!(
        "Starting slab_size migration for segment {segment_id}: {old_slab_size} to \
         {desired_slab_size}"
    );

    // Collect: read the slabs of the old size. This step changes nothing.
    let old_slab_ids: Vec<_> = store.get_slabs().try_collect().await?;

    debug!(
        "Found {} slabs to migrate for segment {segment_id}",
        old_slab_ids.len()
    );

    // Move: write each trigger to the slab of the new size.
    let new_slab_ids =
        migrate_triggers_to_new_slabs(store, segment, &old_slab_ids, desired_slab_size).await?;

    // Record: write the new slab size and the converted watermark. This write
    // marks the migration complete.
    let resized = stored.resize(desired_slab_size);
    store.update_segment_slab_size(&resized).await?;

    info!(
        "Successfully migrated segment {segment_id}, slab_size updated from {old_slab_size} to \
         {desired_slab_size}"
    );

    // Clean up: remove the old slabs, best-effort.
    cleanup_old_slabs_with_overlap_protection(
        store,
        segment_id,
        old_slab_size,
        old_slab_ids,
        &new_slab_ids,
    )
    .await;

    Ok(resized)
}
