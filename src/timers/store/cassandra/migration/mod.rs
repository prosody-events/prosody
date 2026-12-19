//! Timer schema migration from v1 to v2 and slab size changes.
//!
//! This module handles two types of migrations:
//!
//! ## Phase 1: Version Migration (v1 → v2)
//!
//! Migrates timer data from v1 schema (without timer types) to v2 schema (with
//! timer types). Migration is performed on-demand per segment when first
//! accessed after deployment.
//!
//! **Strategy:**
//! - **Lazy Migration**: Segments are migrated only when accessed, not all at
//!   once
//! - **Atomic Per-Segment**: Each segment migration is atomic and independent
//! - **Default Timer Type**: All v1 timers are migrated as
//!   `TimerType::Application`
//! - **Version Tracking**: Segment version is updated to v2 after successful
//!   migration
//! - **V1 Data Cleanup**: V1 data is deleted after successful migration to v2
//!
//! **Process:**
//! 1. Check segment version
//! 2. If v1 (None or Some(1)): a. Read all v1 triggers from v1 tables b.
//!    Convert to v2 triggers with `TimerType::Application` c. Write v2 triggers
//!    to v2 tables d. Update segment version to v2 (atomic marker) e. Delete v1
//!    data (cleanup, can fail safely)
//! 3. If v2 (Some(2)): No version migration needed
//!
//! ## Phase 2: Slab Size Migration (v2 → v2)
//!
//! Changes the slab size for a v2 segment, recalculating slab IDs for all
//! triggers.
//!
//! **Strategy:**
//! - **Preserves Timer Types**: All `timer_type` values are preserved during
//!   migration
//! - **Recalculates Slab IDs**: Each trigger's slab ID is recalculated based on
//!   new slab size
//! - **Slab Size Tracking**: Segment `slab_size` is updated after successful
//!   migration
//! - **Old Slab Cleanup**: Old v2 slabs are deleted after successful migration
//!
//! **Process:**
//! 1. Check segment `slab_size` vs `desired_slab_size`
//! 2. If different: a. Read all triggers from old v2 slabs b. Recalculate slab
//!    ID for each trigger: `floor(time / new_slab_size)` c. Write triggers to
//!    new v2 slabs d. Update segment `slab_size` (atomic marker) e. Delete old
//!    slabs (cleanup, can fail safely)
//! 3. If same: No slab size migration needed

use super::{CassandraTriggerStore, CassandraTriggerStoreError};
use crate::Key;
use crate::timers::duration::CompactDuration;
use crate::timers::slab::Slab;
use crate::timers::store::operations::TriggerOperations;
use crate::timers::store::{Segment, SegmentId, SegmentVersion, SlabId, StoredSegment};
use crate::timers::{DELETE_CONCURRENCY, TimerType, Trigger};
use ahash::HashSet;
use futures::stream;
use futures::{StreamExt, TryStreamExt};
use rand::RngExt;
use slab::{migrate_slab_size, needs_slab_size_migration};
use tokio::try_join;
use tracing::{debug, info, instrument, warn};

mod slab;

/// Maximum concurrent slab migrations.
///
/// Conservative limit to avoid overwhelming Cassandra during migration.
/// With 4 slabs × 4 triggers = 16 total concurrent operations.
const MIGRATION_SLAB_CONCURRENCY: usize = 4;

/// Maximum concurrent trigger writes per slab during migration.
///
/// Conservative limit for write operations during migration.
/// Combined with [`MIGRATION_SLAB_CONCURRENCY`]: 4 × 4 = 16 total operations.
const MIGRATION_WRITE_CONCURRENCY: usize = 4;

/// Migrates a segment if necessary, performing version and slab size
/// migrations.
///
/// This function orchestrates the three-phase migration process:
/// 1. **Phase 1**: V1→V2 schema migration (if needed)
/// 2. **Phase 2**: Slab size migration (if needed)
/// 3. **Phase 3**: V2→V3 key state backfill (if needed)
///
/// Each phase is performed atomically and independently. If no migrations are
/// needed, the segment is returned unchanged.
#[instrument(level = "debug", skip(store), err(level = "warn"))]
pub(crate) async fn migrate_segment_if_needed(
    store: &CassandraTriggerStore,
    mut stored: StoredSegment,
    desired_slab_size: CompactDuration,
) -> Result<StoredSegment, CassandraTriggerStoreError> {
    // Phase 1: V1→V2 schema migration
    if needs_migration(&stored.segment) {
        stored.segment = migrate_segment_version(store, stored.segment).await?;
    }

    // Phase 2: Slab size migration
    if needs_slab_size_migration(&stored.segment, desired_slab_size) {
        stored = migrate_slab_size(store, stored, desired_slab_size).await?;
    }

    // Phase 3: V2→V3 key state backfill
    if needs_key_state_migration(&stored.segment) {
        stored.segment = migrate_key_states(store, stored.segment).await?;
    }

    if matches!(
        stored.segment.version,
        SegmentVersion::V3 | SegmentVersion::V4
    ) {
        store.update_segment_version(SegmentVersion::V5).await?;
        stored.segment.version = SegmentVersion::V5;
    }

    Ok(stored)
}

/// Checks if a segment needs migration from v1 to v2.
#[must_use]
pub(crate) fn needs_migration(segment: &Segment) -> bool {
    matches!(segment.version, SegmentVersion::V1)
}

/// Checks if a segment needs V2→V3 key state backfill.
///
/// V3 guarantees that all keys with clustering rows have a state MAP entry,
/// making NULL state unambiguously mean "new key, 0 timers."
#[must_use]
pub(crate) fn needs_key_state_migration(segment: &Segment) -> bool {
    matches!(segment.version, SegmentVersion::V2)
}

/// Migrates a segment from v1 to v2 schema.
///
/// Reads all v1 triggers, converts them to v2 with `TimerType::Application`,
/// writes to v2 tables using coordinated high-level operations, updates the
/// segment version, and cleans up v1 data.
///
/// **Note**: This function is Cassandra-specific since V1 schema only exists
/// for Cassandra storage.
#[instrument(level = "debug", skip(store, segment), fields(segment_id = %segment.id), err(level = "warn"))]
pub(crate) async fn migrate_segment_version(
    store: &CassandraTriggerStore,
    mut segment: Segment,
) -> Result<Segment, CassandraTriggerStoreError> {
    let segment_id = segment.id;
    info!("Starting v1 to v2 migration for segment {segment_id}");

    // Create V1 operations on-demand for migration
    let v1_ops = store.v1();

    // Phase 1: Collect all v1 slabs (non-destructive)
    let slab_ids: Vec<_> = v1_ops.get_slabs(&segment_id).try_collect().await?;

    debug!("Found {} v1 slabs to migrate", slab_ids.len());

    // Phase 2: Read all v1 data and write to v2 (idempotent, no deletes)
    // Process all slabs and triggers concurrently for maximum throughput
    stream::iter(
        slab_ids
            .iter()
            .copied()
            .map(Ok::<_, CassandraTriggerStoreError>),
    )
    .try_for_each_concurrent(MIGRATION_SLAB_CONCURRENCY, |slab_id| {
        let v1_ops = v1_ops.clone();
        let store = store.clone();
        let segment_id = segment.id;
        let slab_size = segment.slab_size;

        async move {
            // Stream v1 triggers and write to v2 concurrently
            let triggers = v1_ops.get_slab_triggers(&segment_id, slab_id);

            triggers
                .try_for_each_concurrent(MIGRATION_WRITE_CONCURRENCY, |v1_trigger| {
                    let store = store.clone();

                    async move {
                        // Convert v1 trigger to v2 with Application timer
                        // type; mint a fresh random tag (v1 rows have none)
                        // and carry the restored scheduling context.
                        let v2_trigger = Trigger::restored(
                            v1_trigger.key.clone(),
                            v1_trigger.time,
                            TimerType::Application,
                            rand::rng().random::<i32>(),
                            v1_trigger.context,
                        );

                        // Recalculate slab based on trigger time and segment
                        // slab_size. Since slab_size is unchanged during
                        // version migration, this produces the same slab_id as
                        // V1, so slab metadata row already exists.
                        let target_slab = Slab::from_time(slab_size, v2_trigger.time);

                        // Write to V2 tables (slab and key indices).
                        // Use add_key_trigger_clustering (not
                        // upsert_key_trigger) to write directly to clustering
                        // rows without touching the state column. V2→V3
                        // migration (migrate_key_states) will backfill
                        // the state column afterward, which handles the case of
                        // multiple concurrent writes for the same (key,
                        // timer_type).
                        try_join!(
                            store.insert_slab_trigger(target_slab, v2_trigger.clone()),
                            store.add_key_trigger_clustering(&segment_id, v2_trigger),
                        )?;

                        Ok(())
                    }
                })
                .await?;

            debug!("Migrated slab {slab_id}");
            Ok(())
        }
    })
    .await?;

    // Phase 3: Update segment version (atomic marker indicating migration
    // complete) This is the critical point - after this, the system uses v2
    // tables
    store.update_segment_version(SegmentVersion::V2).await?;

    info!("Successfully migrated segment {segment_id} from V1 to V2");

    // Phase 4: Clean up V1 trigger data (can fail safely - data is orphaned but
    // harmless)
    if let Err(error) = cleanup_v1_data(&v1_ops, &segment_id, &slab_ids).await {
        warn!(
            "Failed to clean up V1 data for segment {segment_id}: {error:#}; v1 data is orphaned \
             but migration completed successfully"
        );
    }

    // Update segment version and return
    segment.version = SegmentVersion::V2;
    Ok(segment)
}

/// Cleans up V1 trigger data after migration.
///
/// This function removes V1 trigger data from `timer_slabs` and `timer_keys`
/// tables. Slab metadata in `timer_segments` is left intact as it is shared
/// between V1 and V2 and does not need to be cleaned up.
async fn cleanup_v1_data(
    v1_ops: &super::v1::V1Operations,
    segment_id: &SegmentId,
    slab_ids: &[SlabId],
) -> Result<(), CassandraTriggerStoreError> {
    // Process all slabs concurrently for maximum throughput
    stream::iter(
        slab_ids
            .iter()
            .copied()
            .map(Ok::<_, CassandraTriggerStoreError>),
    )
    .try_for_each_concurrent(DELETE_CONCURRENCY, |slab_id| {
        let v1_ops = v1_ops.clone();
        let segment_id = *segment_id;

        async move {
            // Stream triggers from slab and delete from key index concurrently
            let triggers = v1_ops.get_slab_triggers(&segment_id, slab_id);
            triggers
                .try_for_each_concurrent(DELETE_CONCURRENCY, |trigger| {
                    let v1_ops = v1_ops.clone();
                    async move {
                        v1_ops
                            .delete_key_trigger(&segment_id, &trigger.key, trigger.time)
                            .await
                    }
                })
                .await?;

            // Clear slab triggers (separate table, can't combine with above)
            v1_ops.clear_slab_triggers(&segment_id, slab_id).await?;

            Ok(())
        }
    })
    .await?;

    debug!(
        "Cleaned up V1 trigger data for {} slabs in segment {segment_id}",
        slab_ids.len()
    );

    Ok(())
}

/// Migrates a V2 segment to V3 by backfilling the key state MAP column.
///
/// For each `(key, timer_type)` pair that has clustering rows but no state
/// entry, this function writes the appropriate state:
/// - 1 clustering row → move data to inline state + delete clustering row
/// - ≥2 clustering rows → set overflow marker
///
/// The version is bumped to V3 only after all backfills complete (commit
/// point). If migration crashes before the version bump, the next access
/// will re-run it — all writes are idempotent.
#[instrument(level = "debug", skip(store, segment), fields(segment_id = %segment.id), err(level = "warn"))]
pub(crate) async fn migrate_key_states(
    store: &CassandraTriggerStore,
    mut segment: Segment,
) -> Result<Segment, CassandraTriggerStoreError> {
    let segment_id = segment.id;
    info!("Starting V2→V3 key state migration for segment {segment_id}");

    // Collect all slab IDs.
    let slab_ids: Vec<SlabId> = store.get_slabs().try_collect().await?;
    debug!(
        "Found {} slabs to scan for key state migration",
        slab_ids.len()
    );

    // Collect unique (key, timer_type) pairs from all slabs.
    let pairs: HashSet<(Key, TimerType)> = stream::iter(slab_ids.iter().copied())
        .map(|slab_id| {
            let store = store.clone();
            let slab_size = segment.slab_size;

            async move {
                let slab = Slab::new(slab_id, slab_size);
                let triggers: Vec<_> = store
                    .get_slab_triggers_all_types(slab)
                    .try_collect()
                    .await?;
                let pairs: HashSet<(Key, TimerType)> = triggers
                    .into_iter()
                    .map(|t| (t.key, t.timer_type))
                    .collect();
                Ok::<_, CassandraTriggerStoreError>(pairs)
            }
        })
        .buffer_unordered(MIGRATION_SLAB_CONCURRENCY)
        .try_fold(HashSet::default(), |mut acc, pairs| async move {
            acc.extend(pairs);
            Ok(acc)
        })
        .await?;

    debug!(
        "Found {} unique (key, timer_type) pairs to backfill",
        pairs.len()
    );

    // Backfill state for each pair concurrently.
    stream::iter(pairs.into_iter().map(Ok::<_, CassandraTriggerStoreError>))
        .try_for_each_concurrent(MIGRATION_WRITE_CONCURRENCY, |(key, timer_type)| {
            let store = store.clone();

            async move {
                store
                    .backfill_key_state(&segment_id, &key, timer_type)
                    .await
            }
        })
        .await?;

    // Commit point: bump version to V3.
    store.update_segment_version(SegmentVersion::V3).await?;

    info!("Successfully migrated segment {segment_id} from V2 to V3");

    segment.version = SegmentVersion::V3;
    Ok(segment)
}
