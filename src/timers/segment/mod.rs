//! Segment bootstrap helper used by the [`TimerManager`] constructor before
//! the scheduler actor spawns.
//!
//! [`TimerManager`]: crate::timers::manager::TimerManager

use crate::timers::error::TimerManagerError;
use crate::timers::store::{SegmentVersion, StoredSegment, TriggerStore};
use tracing::info;

/// Retrieves or creates the store's segment, at `segment_version` or later.
///
/// If a segment already exists in the store, it is returned with its slab
/// watermark. Otherwise, a new segment is inserted using the store's segment
/// identity, and it has no watermark.
///
/// A stored version below `segment_version` is raised to `segment_version`, and a stored version
/// never decreases. So a partition whose keyed-state rows can carry a run list
/// stays at V5, and a release that does not know V5 refuses it.
pub(super) async fn get_or_create_segment<T>(
    store: &T,
    segment_version: SegmentVersion,
) -> Result<StoredSegment, TimerManagerError<T::Error>>
where
    T: TriggerStore,
{
    let stored = if let Some(stored) = store
        .get_segment()
        .await
        .map_err(TimerManagerError::Store)?
    {
        stored
    } else {
        store
            .insert_segment()
            .await
            .map_err(TimerManagerError::Store)?;
        store.segment().into()
    };

    // Prosody inserts a new segment at V4 and then raises its version.
    // `Segment::for_partition` must keep its signature and its V4 result,
    // because several callers use it.
    let (mut segment, watermark) = stored.into_parts();
    if segment.version < segment_version {
        store
            .update_segment_version(segment_version)
            .await
            .map_err(TimerManagerError::Store)?;
        info!(
            segment = %segment.id,
            from = ?segment.version,
            to = ?segment_version,
            "Prosody raised the timer segment version of the partition, because its consumer processes \
             runs of messages. A release that does not know this version cannot process the \
             partition."
        );
        segment.version = segment_version;
    }
    Ok(StoredSegment::new(segment, watermark))
}

#[cfg(test)]
mod tests;
