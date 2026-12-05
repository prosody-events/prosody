//! Segment bootstrap helper used by the [`TimerManager`] constructor before
//! the scheduler actor spawns.
//!
//! [`TimerManager`]: crate::timers::manager::TimerManager

use crate::timers::error::TimerManagerError;
use crate::timers::store::{Segment, SegmentVersion, StoredSegment, TriggerStore};
use tracing::info;

/// Retrieves or creates the store's segment, at `layout` or later.
///
/// If a segment already exists in the store, it is returned with its slab
/// watermark. Otherwise, a new segment is inserted using the store's segment
/// identity, and it has no watermark.
///
/// A stored version below `layout` is raised to `layout`, and a stored version
/// never decreases. So a partition whose keyed-state rows can carry a run list
/// stays at V5, and a release that does not know V5 refuses it.
pub(super) async fn get_or_create_segment<T>(
    store: &T,
    layout: SegmentVersion,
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
        store.segment().clone().into()
    };
    let (segment, watermark) = stored.into_parts();
    if segment.version >= layout {
        return Ok(StoredSegment::new(segment, watermark));
    }

    store
        .update_segment_version(layout)
        .await
        .map_err(TimerManagerError::Store)?;
    info!(
        segment = %segment.id,
        from = ?segment.version,
        to = ?layout,
        "Prosody raised the storage layout of the partition, because its consumer processes \
         runs of messages. A release that does not know this layout cannot process the \
         partition."
    );
    Ok(StoredSegment::new(
        Segment {
            version: layout,
            ..segment
        },
        watermark,
    ))
}

#[cfg(test)]
mod tests;
