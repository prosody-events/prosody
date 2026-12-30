//! The per-partition dirty store of cells.
//!
//! [`DirtyStore`] is the in-memory write buffer that the [`Overlay`] reads and
//! writes. A handler `set` or `clear` stores the latest outcome per cell here.
//! The attempt stage reads the cells back when it stages provisional cells. Each cell
//! holds only [`DirtyVal::Set`]`(bytes)` or [`DirtyVal::Cleared`]. One handler
//! owns a key at a time, so every cell is last-writer-wins. There is no op
//! algebra and no compaction.
//!
//! # Two layers
//!
//! [`DirtyStore`] has a base [`Layer`] and a call layer over it. A single
//! event writes only the base. In a run, the first call writes the base.
//! Each later call writes the call layer.
//!
//! The call layer merges into the base before the next call. So a `rollback()`
//! in a run discards only the changes of the current call. Reads, stages, and
//! checkpoints read the call layer over the base.
//!
//! # One shared structure, per-key sub-ranges
//!
//! Each layer is **one per-partition shared** [`scc::TreeIndex`] keyed by
//! `DirtyKey` = `(key, state_type, name, cell)`, ordered so a single event's
//! cells (one Kafka `key`) form a contiguous sub-range. One handler owns a key
//! at a time, so one key's sub-range has one writer during its event.
//! [`Layer::clear_event`] sweeps that sub-range with point removals. See
//! [`remove_span`] for why it does not use `remove_range_sync`.
//!
//! The sweep needs no `Mutex` and no per-event map. Its only allocation is the
//! snapshot of the keys to remove, which the cells of the event bound. The full
//! `(state_type, name)` in the key keeps collections of one key apart in the
//! shared tree.
//!
//! Section clears use a second tree for dirty clear markers.
//! [`Layer::clear_section`] stores a *dirty clear marker* keyed
//! `(key, state_type, name, section)` and discards the buffered cells of the
//! section. Later reads see the section as deleted. Later `set`s fill it
//! again. The overlay reads the marker through [`Layer::section_cleared`].
//! [`Layer::cleared_sections`] reports the cleared sections of a collection
//! beside its cells. [`Layer::clear_event`] and [`Layer::remove_collection`]
//! sweep both trees.
//!
//! The dirty store is volatile and discarded at each settle or attempt
//! boundary. It is **never** a durability or recovery source. Crash recovery
//! runs off the Cassandra provisional cells and collection evidence.
//!
//! [`Overlay`]: crate::state::overlay::Overlay

use super::CELLS_INLINE;
use super::cell_key::{CellKey, Section};
use super::identity::{CollectionId, StateName, StateType};
use crate::Key;
use crate::state::cell_key::CellRef;
use bytes::Bytes;
use scc::Guard;
use smallvec::SmallVec;

mod keys;
mod layers;
#[cfg(test)]
mod tests;

pub use layers::DirtyStore;

pub(crate) use keys::Edge;
pub(in crate::state) use keys::remove_span;
use keys::{
    CollectionScope, DirtyKey, DirtyRef, KeyScope, MarkerCollectionScope, MarkerKey,
    MarkerKeyScope, SectionScope, dirty_key, marker_key,
};

/// Inline capacity of one event's touched-collection names; an event touches
/// a handful of collections.
const COLLECTIONS_INLINE: usize = 4;

/// One collection-section's snapshotted cells (`(cell, outcome)`), owned and
/// coordinate-ordered.
pub type CellSnapshot = SmallVec<[(CellKey, DirtyVal); CELLS_INLINE]>;

/// One collection's dirty cells in committed-write form `(cell, data)`, owned
/// and in coordinate order. [`CellStore::write_resolved`] takes this shape as
/// input. The cells are inline, like [`CellSnapshot`], so the stage of a Value
/// or a small Map or Deque allocates nothing.
///
/// [`CellStore::write_resolved`]: crate::state::store::CellStore::write_resolved
pub type ResolvedCells = SmallVec<[(CellKey, Option<Bytes>); CELLS_INLINE]>;

/// Inline capacity of one collection's cleared-section list; a collection has
/// two or three sections.
const SECTIONS_INLINE: usize = 2;

/// One collection's sections under a standing dirty clear marker, inline for
/// the handful of sections a collection has.
pub type ClearedSections = SmallVec<[Section; SECTIONS_INLINE]>;

/// One event's distinct touched `(state_type, name)` collections, inline for
/// the common handful: the work-list of a stage.
/// [`Layer::touched_collections`] returns it.
pub type TouchedCollectionNames = SmallVec<[(StateType, StateName); COLLECTIONS_INLINE]>;

/// The latest staged outcome for a dirty cell (last-writer-wins).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DirtyVal {
    /// The cell was set to these bytes.
    Set(Bytes),

    /// The cell was cleared (set-to-absent).
    Cleared,
}

impl DirtyVal {
    /// The committed bytes this outcome stages to (`Set` → its bytes,
    /// `Cleared` → absence).
    #[must_use]
    pub fn into_data(self) -> Option<Bytes> {
        match self {
            Self::Set(bytes) => Some(bytes),
            Self::Cleared => None,
        }
    }
}

/// One layer of the buffer: the latest [`DirtyVal`] per touched cell plus
/// the standing dirty clear markers, keyed by `DirtyKey`/`MarkerKey`, shared
/// per partition.
#[derive(Debug, Default)]
pub struct Layer {
    /// The buffered cells.
    ///
    /// Invariant: each [`Bytes`] in this tree, in a key or a value, is a clone.
    /// The first clone of a [`Bytes`] can allocate its reference count. A leaf
    /// split copies entries bit for bit, so the count must exist before the
    /// insert. Without it, each copy starts its own count, and one count frees
    /// bytes that the other copy still reads.
    entries: scc::TreeIndex<DirtyKey, DirtyVal>,
    markers: scc::TreeIndex<MarkerKey, ()>,
}

impl Layer {
    /// Buffers a set of one cell's bytes (last-writer-wins).
    pub fn set(&self, collection: &CollectionId, cell: &CellKey, bytes: &Bytes) {
        // Store a clone, as the invariant on `entries` requires.
        self.entries
            .upsert_sync(dirty_key(collection, cell), DirtyVal::Set(bytes.clone()));
    }

    /// Buffers a clear of one cell (last-writer-wins).
    pub fn clear(&self, collection: &CollectionId, cell: &CellKey) {
        self.entries
            .upsert_sync(dirty_key(collection, cell), DirtyVal::Cleared);
    }

    /// Buffers a dirty clear marker for one collection-section and discards
    /// the section's already-buffered cells. Later reads see the section as
    /// deleted, and later `set`s fill it again. Each cell is last-writer-wins,
    /// and the marker adds no op algebra.
    ///
    /// Discarding buffered `Cleared` cells is safe. Under the marker they read
    /// as absent. The gap erase of the durable clear removes every outcome that
    /// came before the marker. For the same reason, the attempt stage skips a `Cleared`
    /// cell in a cleared section. One writer per key makes this call safe for
    /// the same reason as [`Self::clear_event`].
    pub fn clear_section(&self, collection: &CollectionId, section: Section) {
        self.markers
            .upsert_sync(marker_key(collection, section), ());
        remove_span(&self.entries, SectionScope::range(collection, section));
    }

    /// Whether a dirty clear marker covers the section of the collection. The
    /// [`Overlay`] calls it on reads. It uses the lock-free
    /// [`scc::TreeIndex::peek_with`] for the reason on [`Self::lookup`].
    ///
    /// [`Overlay`]: crate::state::overlay::Overlay
    #[must_use]
    fn section_cleared(&self, collection: &CollectionId, section: Section) -> bool {
        self.markers
            .peek_with(&marker_key(collection, section), |_, ()| ())
            .is_some()
    }

    /// The buffered outcome of the cell, if any. The [`Overlay`] calls it for
    /// a point lookup.
    ///
    /// Uses the lock-free [`scc::TreeIndex::peek_with`], not `read_sync`. A
    /// [`DirtyVal`] is replaced as a whole by [`Self::set`] and
    /// [`Self::clear`] and never changed in place, so a lock-free read is
    /// correct. `read_sync` retries its lock forever on a key that a drain just
    /// removed.
    ///
    /// [`Overlay`]: crate::state::overlay::Overlay
    #[must_use]
    fn lookup(&self, collection: &CollectionId, cell: CellRef<'_>) -> Option<DirtyVal> {
        self.entries
            .peek_with(&DirtyRef(collection, cell), |_, value| value.clone())
    }

    /// Returns owned dirty cells from one collection section in coordinate
    /// order. The snapshot releases the [`Guard`] before the overlay awaits
    /// its merge. [`crate::state::overlay::Overlay::scan`] uses this
    /// snapshot for either projection.
    #[must_use]
    fn section_snapshot(&self, collection: &CollectionId, section: Section) -> CellSnapshot {
        let guard = Guard::new();
        self.entries
            .range(SectionScope::range(collection, section), &guard)
            .map(|(k, v)| (k.cell.clone(), v.clone()))
            .collect()
    }

    /// An owned, coordinate-ordered snapshot of one collection's dirty
    /// outcomes across every section: the cells of a stage.
    /// [`Self::cleared_sections`] is its clear half. Same owned-snapshot
    /// rationale as [`Self::section_snapshot`].
    #[must_use]
    fn collection_snapshot(&self, collection: &CollectionId) -> CellSnapshot {
        let guard = Guard::new();
        self.entries
            .range(CollectionScope::range(collection), &guard)
            .map(|(k, v)| (k.cell.clone(), v.clone()))
            .collect()
    }

    /// One collection's sections under a standing dirty clear marker: the
    /// clear half of a stage, beside [`Self::collection_snapshot`].
    #[must_use]
    fn cleared_sections(&self, collection: &CollectionId) -> ClearedSections {
        let guard = Guard::new();
        self.markers
            .range(MarkerCollectionScope::range(collection), &guard)
            .map(|(key, ())| key.section)
            .collect()
    }

    /// Discards one collection's buffered outcomes and dirty clear markers.
    /// Every caller holds the session operation gate (`SessionGate` in
    /// [`crate::state::session`]) for its whole body. So no other session op
    /// can run during the drain.
    pub fn remove_collection(&self, collection: &CollectionId) {
        remove_span(&self.entries, CollectionScope::range(collection));
        remove_span(&self.markers, MarkerCollectionScope::range(collection));
    }

    /// Whether any dirty cell or clear marker is buffered for the collection —
    /// the mid-handler `rollback()`'s `Applied`/`NoOp` probe, beside
    /// [`Self::remove_collection`]. A lock-free range peek over both trees.
    #[must_use]
    pub fn collection_dirty(&self, collection: &CollectionId) -> bool {
        let guard = Guard::new();
        self.entries
            .range(CollectionScope::range(collection), &guard)
            .next()
            .is_some()
            || self
                .markers
                .range(MarkerCollectionScope::range(collection), &guard)
                .next()
                .is_some()
    }

    /// The distinct `(state_type, name)` collections this event's dirty overlay
    /// touched, for the single `key`. Projects the marker and entry ranges to
    /// their collection identity. Clones no cell values or snapshots.
    #[must_use]
    pub fn touched_collections(&self, key: &Key) -> TouchedCollectionNames {
        let guard = Guard::new();
        let mut names = TouchedCollectionNames::new();
        let mut push_distinct = |collection: (StateType, StateName)| {
            if !names.contains(&collection) {
                names.push(collection);
            }
        };
        for (marker_key, ()) in self
            .markers
            .range(MarkerKeyScope::range(key.clone()), &guard)
        {
            push_distinct((marker_key.state_type, marker_key.name.clone()));
        }
        for (dirty_key, _value) in self.entries.range(KeyScope::range(key.clone()), &guard) {
            push_distinct((dirty_key.state_type, dirty_key.name.clone()));
        }
        names
    }

    /// Discards every cell and dirty clear marker buffered for one event's
    /// `key` — the clear-at-settle / reset move. Race-free:
    /// single-writer-per-key makes this key's sub-range exclusively owned
    /// during its event.
    fn clear_event(&self, key: &Key) {
        remove_span(&self.entries, KeyScope::range(key.clone()));
        remove_span(&self.markers, MarkerKeyScope::range(key.clone()));
    }
}
