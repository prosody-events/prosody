//! Process-shared in-memory cells and committed reader projections.

use crate::state::cell::{Cell, Committed, Projection, ProvisionalCell, resolve_for_reader};
use crate::state::cell_key::{CellKey, CellRef, Direction, Scan, Section};
#[cfg(test)]
use crate::state::marker::EventMarker;
use crate::state::marker::{MarkerState, ReaderEvidence};
use crate::state::store::{Answers, ReadBatch};
use crate::state::{CollectionId, EventRef};
use ahash::RandomState;
use async_stream::try_stream;
use bytes::Bytes;
use futures::Stream;
use std::convert::Infallible;
use std::sync::Arc;
use tokio::task::coop::cooperative;

pub(super) type CellMap = scc::HashMap<(CollectionId, CellKey), StoredCell, RandomState>;
/// A borrowed key for [`CellMap`] lookups.
///
/// Its derived `Hash` must equal the hash of the owned
/// `(CollectionId, CellKey)` key. It does, because `CellKey` hashes through
/// its `CellRef`.
#[derive(Hash)]
struct CellLookup<'a>(&'a CollectionId, CellRef<'a>);

impl scc::Equivalent<(CollectionId, CellKey)> for CellLookup<'_> {
    fn equivalent(&self, key: &(CollectionId, CellKey)) -> bool {
        self.0 == &key.0 && self.1 == key.1.as_ref()
    }
}

/// This map is the memory store itself.
/// The test and mock store has no clock. It retains Committed evidence for its
/// lifetime. This is the only retention that a clockless store can express.
/// Abort removes entries without evidence.
type MarkerMap = scc::HashMap<CollectionId, MarkerState, RandomState>;

/// A process-shared in-memory cell map.
///
/// Cells and unsettled event markers survive partition reassignment within the
/// process because clones share these maps.
///
/// # Lock discipline
///
/// Every access to these maps uses the async interface of scc. Never mix a
/// `_sync` call with an `_async` call on one map, and never await anything
/// else while you hold an entry. scc gives a released bucket lock to the next
/// waiter, so a blocking waiter can stop the worker thread that must run the
/// async task that owns the lock.
#[derive(Clone, Debug, Default)]
pub struct MemoryCells {
    pub(super) inner: Arc<CellMap>,
    pub(super) markers: Arc<MarkerMap>,
}

impl MemoryCells {
    /// Creates an empty shared cell map.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    pub(super) async fn read_committed_cell(
        &self,
        collection: &CollectionId,
        cell: CellRef<'_>,
    ) -> Cell {
        self.inner
            .read_async(&CellLookup(collection, cell), |_, stored| stored.to_cell())
            .await
            .unwrap_or_else(|| Cell::Resolved(Committed::new(None)))
    }

    pub(crate) async fn marker_state(&self, collection: &CollectionId) -> MarkerState {
        self.markers
            .read_async(collection, |_, state| state.clone())
            .await
            .unwrap_or_default()
    }

    /// Copies the raw cells that `scan` selects, in scan order.
    ///
    /// The copy completes before the caller resolves a cell, so no entry stays
    /// held across a resolve.
    pub(super) async fn snapshot(
        &self,
        collection: &CollectionId,
        scan: Scan<'_>,
    ) -> Vec<(CellKey, Cell)> {
        let mut raw = Vec::new();
        self.inner
            .iter_async(|(id, cell), stored| {
                if id == collection
                    && cell.section == scan.section
                    && scan.contains(&cell.coordinate)
                {
                    raw.push((cell.clone(), stored.to_cell()));
                }
                true
            })
            .await;

        raw.sort_by(|(a, _), (b, _)| a.coordinate.cmp(&b.coordinate));
        if scan.dir == Direction::Backward {
            raw.reverse();
        }
        raw
    }

    async fn reader_evidence(&self, collection: &CollectionId) -> ReaderEvidence {
        let state = self.marker_state(collection).await;

        let mut staged_committed = false;
        if let Some(marker) = &state.staged {
            for (state_type, name) in marker.touched() {
                if *state_type == collection.state_type() && name == collection.name() {
                    continue;
                }
                let id =
                    CollectionId::new(collection.state_key().clone(), *state_type, name.clone());
                staged_committed = self
                    .markers
                    .read_async(&id, |_, other| {
                        other
                            .committed
                            .as_ref()
                            .is_some_and(|evidence| evidence.certifies(marker))
                    })
                    .await
                    .unwrap_or(false);
                if staged_committed {
                    break;
                }
            }
        }

        ReaderEvidence {
            state,
            staged_committed,
        }
    }

    pub(crate) async fn read_committed(
        &self,
        collection: &CollectionId,
        cell: CellRef<'_>,
    ) -> Option<Bytes> {
        let evidence = self.reader_evidence(collection).await;
        if !evidence.survives(cell) {
            return None;
        }
        resolve_for_reader(&self.read_committed_cell(collection, cell).await, &evidence).cloned()
    }

    pub(crate) async fn read_committed_many<'a, P: Projection>(
        &self,
        collection: &CollectionId,
        section: Section,
        batch: &ReadBatch<'a>,
    ) -> Result<Answers<Option<P::Payload>>, Infallible> {
        let evidence = &self.reader_evidence(collection).await;
        batch
            .read(|coordinate: &'a [u8]| {
                cooperative(async move {
                    let key = CellRef {
                        section,
                        coordinate,
                    };
                    if !evidence.survives(key) {
                        return Ok(None);
                    }
                    let stored = self.read_committed_cell(collection, key).await;
                    Ok(resolve_for_reader(&stored, evidence)
                        .cloned()
                        .map(P::from_value))
                })
            })
            .await
    }

    pub(crate) fn scan_committed<'a>(
        &'a self,
        collection: &'a CollectionId,
        scan: Scan<'a>,
    ) -> impl Stream<Item = Result<(CellKey, Bytes), Infallible>> + Send + use<'a> {
        try_stream! {
            let evidence = self.reader_evidence(collection).await;
            for (cell, stored) in self.snapshot(collection, scan).await {
                if !evidence.survives(cell.as_ref()) { continue; }
                if let Some(bytes) =
                    cooperative(async { resolve_for_reader(&stored, &evidence).cloned() }).await
                {
                    yield (cell, bytes);
                }
            }
        }
    }

    #[cfg(test)]
    pub(crate) async fn stored_coordinates(&self, collection: &CollectionId) -> Vec<CellKey> {
        let mut out = Vec::new();
        self.inner
            .iter_async(|(id, cell), _stored| {
                if id == collection {
                    out.push(cell.clone());
                }
                true
            })
            .await;
        out
    }

    #[cfg(test)]
    pub(crate) async fn provisional_coordinates(&self, collection: &CollectionId) -> Vec<CellKey> {
        let mut out = Vec::new();
        self.inner
            .iter_async(|(id, cell), stored| {
                if id == collection && matches!(stored, StoredCell::Provisional { .. }) {
                    out.push(cell.clone());
                }
                true
            })
            .await;
        out
    }

    #[cfg(test)]
    pub(crate) async fn unsettled_marker_of(
        &self,
        collection: &CollectionId,
    ) -> Option<EventMarker> {
        self.markers
            .read_async(collection, |_, marker| marker.staged.clone())
            .await
            .flatten()
    }
}

#[derive(Clone, Debug)]
pub(super) enum StoredCell {
    Resolved(Option<Bytes>),
    Provisional {
        data: Option<Bytes>,
        prev: Option<Bytes>,
        event: EventRef,
    },
}

impl StoredCell {
    pub(super) fn to_cell(&self) -> Cell {
        match self {
            Self::Resolved(data) => Cell::Resolved(Committed::new(data.clone())),
            Self::Provisional { data, prev, event } => {
                Cell::Provisional(ProvisionalCell::new(data.clone(), prev.clone(), *event))
            }
        }
    }
}
