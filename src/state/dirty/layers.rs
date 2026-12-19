//! The two layers of the per-partition buffer, and their merged reads.

use super::{CellSnapshot, ClearedSections, DirtyVal, Layer, TouchedCollectionNames, dirty_key};
use crate::Key;
use crate::state::cell_key::{CellRef, Section};
use crate::state::identity::CollectionId;

/// The per-partition dirty store: a base layer, and a call layer over it.
///
/// A read takes the call layer's outcome of a cell, then the base outcome of a
/// cell whose section the call layer did not clear. A clear marker of either
/// layer clears the section. Every call-layer write is later than every base
/// write, so the merged reads equal the reads of one layer that took each
/// write in order.
#[derive(Debug, Default)]
pub struct DirtyStore {
    base: Layer,
    call: Layer,
}

impl DirtyStore {
    /// Creates an empty dirty store.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// The layer of a single event and of the first call of a run. Earlier
    /// calls of a run merge into it.
    #[must_use]
    pub fn base(&self) -> &Layer {
        &self.base
    }

    /// The layer of the current call of a run after its first call.
    #[must_use]
    pub fn call(&self) -> &Layer {
        &self.call
    }

    /// The cell's merged outcome, if any: the [`Overlay`] point lookup.
    ///
    /// [`Overlay`]: crate::state::overlay::Overlay
    #[must_use]
    pub fn lookup(&self, collection: &CollectionId, cell: CellRef<'_>) -> Option<DirtyVal> {
        self.call.lookup(collection, cell).or_else(|| {
            (!self.call.section_cleared(collection, cell.section))
                .then(|| self.base.lookup(collection, cell))
                .flatten()
        })
    }

    /// Whether a dirty clear marker of either layer covers the section of the
    /// collection.
    #[must_use]
    pub fn section_cleared(&self, collection: &CollectionId, section: Section) -> bool {
        self.call.section_cleared(collection, section)
            || self.base.section_cleared(collection, section)
    }

    /// The merged cells of one collection section, in coordinate order.
    #[must_use]
    pub fn section_snapshot(&self, collection: &CollectionId, section: Section) -> CellSnapshot {
        let hidden = ClearedSections::from_iter(
            self.call
                .section_cleared(collection, section)
                .then_some(section),
        );
        merge(
            self.base.section_snapshot(collection, section),
            self.call.section_snapshot(collection, section),
            &hidden,
        )
    }

    /// The merged cells of one collection across every section, in
    /// coordinate order: the cells of a stage.
    #[must_use]
    pub fn collection_snapshot(&self, collection: &CollectionId) -> CellSnapshot {
        merge(
            self.base.collection_snapshot(collection),
            self.call.collection_snapshot(collection),
            &self.call.cleared_sections(collection),
        )
    }

    /// The sections that a clear marker of either layer clears: the clear
    /// half of a stage, beside [`Self::collection_snapshot`].
    #[must_use]
    pub fn cleared_sections(&self, collection: &CollectionId) -> ClearedSections {
        let mut cleared = self.base.cleared_sections(collection);
        for section in self.call.cleared_sections(collection) {
            if !cleared.contains(&section) {
                cleared.push(section);
            }
        }
        cleared
    }

    /// Whether either layer buffers a cell or a clear marker of the
    /// collection.
    #[must_use]
    pub fn collection_dirty(&self, collection: &CollectionId) -> bool {
        self.call.collection_dirty(collection) || self.base.collection_dirty(collection)
    }

    /// The distinct collections that either layer touched for `key`.
    #[must_use]
    pub fn touched_collections(&self, key: &Key) -> TouchedCollectionNames {
        let mut names = self.base.touched_collections(key);
        for name in self.call.touched_collections(key) {
            if !names.contains(&name) {
                names.push(name);
            }
        }
        names
    }

    /// Moves the call layer's changes of one collection into the base. The
    /// merged reads stay the same.
    pub fn merge_call_layer(&self, collection: &CollectionId) {
        for section in self.call.cleared_sections(collection) {
            self.base.clear_section(collection, section);
        }
        for (cell, value) in self.call.collection_snapshot(collection) {
            self.base
                .entries
                .upsert_sync(dirty_key(collection, &cell), value);
        }
        self.call.remove_collection(collection);
    }

    /// Discards the call layer's changes of `key`: the discard of a failed
    /// call of a run. The base keeps the changes of the earlier calls.
    pub fn discard_call(&self, key: &Key) {
        self.call.clear_event(key);
    }

    /// Discards one collection's changes from both layers: the drain after a
    /// checkpoint promotes.
    pub fn remove_collection(&self, collection: &CollectionId) {
        self.call.remove_collection(collection);
        self.base.remove_collection(collection);
    }

    /// Discards every change of `key` from both layers, at the end of an
    /// event or an attempt.
    pub fn clear_event(&self, key: &Key) {
        self.call.clear_event(key);
        self.base.clear_event(key);
    }
}

/// Merges `above` over `below`, both in coordinate order. A cell of `above`
/// wins a tie, and a cell of `below` in a `hidden` section drops. When
/// `above` is empty and hides nothing, it returns `below` with no copy.
fn merge(below: CellSnapshot, above: CellSnapshot, hidden: &ClearedSections) -> CellSnapshot {
    if above.is_empty() && hidden.is_empty() {
        return below;
    }
    let mut merged = CellSnapshot::with_capacity(below.len() + above.len());
    let mut below = below
        .into_iter()
        .filter(|(cell, _)| !hidden.contains(&cell.section))
        .peekable();
    for entry in above {
        while let Some(lower) = below.next_if(|(cell, _)| *cell < entry.0) {
            merged.push(lower);
        }
        below.next_if(|(cell, _)| *cell == entry.0);
        merged.push(entry);
    }
    merged.extend(below);
    merged
}
