//! Regression tests for dirty-store tree ranges and section clears.

use super::*;
use crate::state::StateKey;
use crate::state::cell_key::Coordinate;
use crate::state::order_codec::{I64KeyCodec, OrderedKeyCodec};
use crate::state::tests::support::fresh_collection;
use color_eyre::eyre::Result;
use quickcheck::{Arbitrary, Gen, QuickCheck, TestResult};
use std::collections::{BTreeMap, BTreeSet};
use std::ptr;
use std::sync::Arc;
use uuid::Uuid;

mod model;

/// Each collection that `layer` touched for `key`, with its cleared sections
/// and its cells, as a stage reads them.
fn touched(
    layer: &Layer,
    key: &StateKey,
) -> Vec<((StateType, StateName), ClearedSections, CellSnapshot)> {
    layer
        .touched_collections(&key.key)
        .into_iter()
        .map(|(state_type, name)| {
            let id = CollectionId::new(key.clone(), state_type, name.clone());
            let (cleared, cells) = (layer.cleared_sections(&id), layer.collection_snapshot(&id));
            ((state_type, name), cleared, cells)
        })
        .collect()
}

/// Regression: a `lookup` after a same-collection drain must return `None`
/// promptly, never hang. `remove_collection` is the drain after a checkpoint
/// promotes; a subsequent `get` re-reads the dirty leg via `lookup`. The
/// lock-free `peek_with` read makes this terminate — the lock-based
/// `read_sync` spins forever here under single-threaded execution
/// (scc 3.7.0).
#[test]
fn lookup_after_remove_returns_none_without_spinning() -> Result<()> {
    let store = Layer::default();
    let c = fresh_collection("c")?;
    let cell = CellKey {
        section: Section::new(0),
        coordinate: Coordinate::empty(),
    };
    store.set(&c, &cell, &Bytes::from_static(b"x"));
    assert!(store.lookup(&c, cell.as_ref()).is_some());
    store.remove_collection(&c);
    assert!(store.lookup(&c, cell.as_ref()).is_none());
    // Re-set after the drain must be visible again (no stale tombstone).
    store.set(&c, &cell, &Bytes::from_static(b"y"));
    assert_eq!(
        store.lookup(&c, cell.as_ref()),
        Some(DirtyVal::Set(Bytes::from_static(b"y")))
    );
    Ok(())
}

/// Invariant: every copy of a buffered key or value shares one reference count.
///
/// A full leaf of the tree splits by a bitwise copy of its entries. A guard
/// keeps the old leaf readable, so two copies of one entry then exist. When
/// each copy starts its own count, one count frees bytes that the other still
/// reads.
///
/// The test keeps references to the old leaf across the splits. While a clone
/// from the new leaf is alive, no old copy can be the only owner.
///
/// Falsify: take `bytes` by value in [`Layer::set`], or `cell` by value in
/// [`dirty_key`], and store it with no clone.
#[test]
fn split_leaf_copies_share_one_reference_count() -> Result<()> {
    let store = DirtyStore::new();
    let c = fresh_collection("c")?;
    let cell = |index: u8| CellKey {
        section: Section::new(0),
        coordinate: Coordinate::from_bytes(vec![index]),
    };
    let base = store.base();
    let set = |index: u8| base.set(&c, &cell(index), &vec![index].into());

    // Insert the held cells first: only a lower key makes a full ordered leaf split.
    let (held, rest) = (56..64, 0..56);
    held.clone().for_each(set);
    let guard = Guard::new();
    let entries = &base.entries;
    let old: Vec<_> = held
        .clone()
        .filter_map(|index| entries.peek_entry(&DirtyRef(&c, cell(index).as_ref()), &guard))
        .collect();
    assert_eq!(old.len(), held.len());
    rest.for_each(set);

    let mut moved = 0_usize;
    for (index, (old_key, old_value)) in held.zip(old) {
        let current = entries.peek_entry(&DirtyRef(&c, cell(index).as_ref()), &guard);
        moved += usize::from(current.is_some_and(|(_, value)| !ptr::eq(value, old_value)));
        let clone = current.map(|(key, value)| (key.cell.clone(), value.clone()));
        assert_eq!(
            clone.as_ref().map(|(cell, value)| (cell, value)),
            Some((&old_key.cell, old_value))
        );
        assert!(
            !old_key.cell.coordinate.is_unique(),
            "the old key of cell {index} does not count the clone"
        );
        assert!(
            matches!(old_value, DirtyVal::Set(bytes) if !bytes.is_unique()),
            "the old value of cell {index} does not count the clone"
        );
    }
    assert!(moved > 0, "no split moved a held cell");
    Ok(())
}

/// Regression: a section snapshot must return **every** cell in that section,
/// including the ones at the front of the coordinate order, even when a cell in
/// a lower section is present.
///
/// The scan bounds the dirty tree by a `(key, state_type, name, section)`
/// prefix. A bound that compares `Equal` to the whole section span lets scc's
/// range start-seek land in the *middle* of the span whenever a neighbouring
/// section shifts the tree's leaf layout, silently dropping the section's
/// leading cells. A deque triggers exactly this: its head/tail meta cell sits
/// in a lower section than its entries, so streaming a deque within the same
/// event that mutated it dropped the front of the queue. The strict-separator
/// bounds (see [`Edge`]) keep the seek at the span's true edge.
#[test]
fn section_snapshot_returns_whole_section_beside_a_lower_section() -> Result<()> {
    let store = Layer::default();
    let c = fresh_collection("c")?;

    // A single meta cell in the lower section, like a deque's head/tail bounds.
    store.set(
        &c,
        &CellKey {
            section: Section::new(0),
            coordinate: Coordinate::empty(),
        },
        &Bytes::from_static(b"meta"),
    );

    // Entry cells in the upper section spanning the i64 sign boundary, inserted
    // out of order (a deque's interleaved push-front/push-back). The sign-flipped
    // encoding keeps byte order equal to signed order, so the negatives sort
    // first — exactly the cells the buggy seek dropped. The population spans
    // many scc leaf nodes (capacity 15), so a mid-span seek lands well inside
    // the section and drops a prefix — the fat-bound regression fails loudly.
    let mut indices: Vec<i64> = Vec::new();
    for step in 0..60_i64 {
        indices.push(step);
        indices.push(-step - 1);
    }
    for &index in &indices {
        store.set(
            &c,
            &CellKey {
                section: Section::new(1),
                coordinate: I64KeyCodec::encode(&index),
            },
            &Bytes::from_static(b"e"),
        );
    }

    let snapshot = store.section_snapshot(&c, Section::new(1));
    let got = snapshot
        .iter()
        .map(|(cell, _)| I64KeyCodec::decode(cell.coordinate.as_bytes()))
        .collect::<Result<Vec<i64>, _>>()?;
    let mut expected = indices.clone();
    expected.sort_unstable();
    assert_eq!(
        got, expected,
        "section snapshot dropped or misordered cells"
    );
    Ok(())
}

/// After `clear_section` sweeps one section, range reads over the other
/// section must still see every buffered cell.
///
/// A tree built with [`scc::TreeIndex::remove_range_sync`] in scc 3.8.4 could
/// answer a `range` seek through the strict-separator bounds of [`Edge`] with
/// nothing, for the surviving section. Then `section_snapshot` and the stage
/// reads missed all seven cells, although point `lookup`s found them. The
/// attempt stage staged nothing, so a write was lost. [`remove_span`] takes a snapshot and
/// removes each key by point. This test replays the shrunk trace of
/// `prop_memory_cached_overlay_view`.
#[test]
fn clear_section_keeps_sibling_section_ranges() -> Result<()> {
    let store = Layer::default();
    let c = fresh_collection("entries")?;
    let cell = |section: i8, coord: u8| CellKey {
        section: Section::new(section),
        coordinate: Coordinate::from_bytes(vec![coord]),
    };
    // The exact buffered-op order that shaped the failing tree; `None` is a
    // buffered clear, `Some` a buffered set.
    let ops: &[(i8, u8, Option<u8>)] = &[
        (1, 0, None),
        (1, 7, None),
        (0, 10, Some(211)),
        (0, 4, Some(83)),
        (1, 1, Some(106)),
        (0, 11, Some(119)),
        (1, 7, Some(94)),
        (0, 7, None),
        (1, 2, Some(174)),
        (0, 5, None),
        (1, 0, None),
        (1, 5, None),
        (0, 2, None),
        (1, 9, Some(139)),
        (1, 4, None),
        (0, 3, Some(219)),
    ];
    for &(section, coord, value) in ops {
        let cell = cell(section, coord);
        match value {
            Some(byte) => store.set(&c, &cell, &Bytes::copy_from_slice(&[byte])),
            None => store.clear(&c, &cell),
        }
    }

    store.clear_section(&c, Section::new(0));

    // Section 1's seven buffered cells survive the sweep of section 0. Both
    // `section_snapshot` and the stage reads must return them.
    let survivors: Vec<u8> = store
        .section_snapshot(&c, Section::new(1))
        .iter()
        .filter_map(|(key, _)| key.coordinate.as_bytes().first().copied())
        .collect();
    assert_eq!(
        survivors,
        [0, 1, 2, 4, 5, 7, 9],
        "the sibling section's snapshot lost cells after clear_section"
    );
    let collections = touched(&store, c.state_key());
    let [((state_type, name), cleared, cells)] = collections.as_slice() else {
        color_eyre::eyre::bail!("expected exactly one touched collection: {collections:?}");
    };
    assert_eq!((*state_type, name), (StateType::Application, c.name()));
    assert_eq!(cleared.as_slice(), [Section::new(0)]);
    let staged: Vec<u8> = cells
        .iter()
        .filter_map(|(key, _)| key.coordinate.as_bytes().first().copied())
        .collect();
    assert_eq!(
        staged,
        [0, 1, 2, 4, 5, 7, 9],
        "the attempt stage work-list lost the cells of the other section: {cells:?}"
    );
    Ok(())
}

/// Regression test for the marker tree. The tree spans several scc leaf nodes,
/// and a neighbouring key is populated below. The key scope must report every
/// marker in the sub-range of the key. `remove_collection` is the drain after a
/// checkpoint promotes. It must remove exactly the markers of its collection.
/// `clear_event` must remove exactly the markers of the key.
///
/// A key bound that spans several scc leaf nodes could hide markers from a
/// seek. A dirty clear marker then stayed after the checkpoint promoted the
/// erasure, and later reads in the same event still answered "cleared". See
/// [`section_snapshot_returns_whole_section_beside_a_lower_section`] for the
/// same hazard in the cell tree.
#[test]
fn marker_scopes_span_multiple_leaf_nodes() -> Result<()> {
    let store = Layer::default();
    let segment = Uuid::new_v4();
    let coll = |key: &str, name: &str| -> Result<CollectionId> {
        Ok(CollectionId::new(
            StateKey::new(segment, Arc::from(key)),
            StateType::Application,
            StateName::try_new(name)?,
        ))
    };

    // 40 collections × 2 sections under "kb", plus 40 markers under the
    // neighbouring "ka" — 120 markers span many scc leaf nodes (capacity 15),
    // so a fat range bound would seek mid-span and drop leading markers.
    for i in 0..40_u8 {
        let name = format!("c{i:02}");
        store.clear_section(&coll("ka", &name)?, Section::new(0));
        store.clear_section(&coll("kb", &name)?, Section::new(0));
        store.clear_section(&coll("kb", &name)?, Section::new(1));
    }

    let kb = StateKey::new(segment, Arc::from("kb"));
    let kb_touched = touched(&store, &kb);
    assert_eq!(kb_touched.len(), 40, "every kb collection is reported");
    assert!(
        kb_touched
            .iter()
            .all(|(_, cleared, cells)| cleared.len() == 2 && cells.is_empty()),
        "each kb collection reports both cleared sections and no cells"
    );

    // The collection scope's strict-`Edge` bounds are load-bearing for scc
    // range *seeks*: a fat bound comparing `Equal` to a span that itself
    // straddles leaf nodes lands mid-span and skips leading markers. Probe
    // the seek contract directly through a range read over one wide span,
    // populated out of order like the cell tree's seek regression so the
    // leaf layout diverges from rank order (the drains below exercise the
    // same seek through `remove_span`'s doomed-key snapshot, but a read
    // asserts the yielded set explicitly).
    let wide = coll("kc", "wide")?;
    for step in 0..60_i8 {
        store.clear_section(&wide, Section::new(step));
        store.clear_section(&wide, Section::new(-step - 1));
    }
    // `cleared_sections` IS the `MarkerCollectionScope` range walk (the
    // `commit()` drain's clear half), so probing through it pins both the
    // scope's seek contract and the accessor.
    let sections: Vec<i8> = store
        .cleared_sections(&wide)
        .into_iter()
        .map(i8::from)
        .collect();
    let expected: Vec<i8> = (-60..60).collect();
    assert_eq!(
        sections, expected,
        "the collection scope must span exactly its own markers"
    );
    // The key scope walks the same straddling span, so a fat key bound also
    // lands mid-span here — deterministically, unlike the narrow kb spans.
    let kc: Key = Arc::from("kc");
    let kc_markers = store
        .markers
        .range(MarkerKeyScope::range(kc), &Guard::new())
        .count();
    assert_eq!(kc_markers, 120, "the key scope must span every kc marker");

    // Drain every even-numbered kb collection so the drains reach every part
    // of the multi-leaf layout. The stage reads prove that each drain removed
    // exactly the markers of its collection.
    for i in (0..40_u8).step_by(2) {
        store.remove_collection(&coll("kb", &format!("c{i:02}"))?);
    }
    let survivors = touched(&store, &kb);
    let names: Vec<&str> = survivors
        .iter()
        .map(|((_, name), ..)| name.as_str())
        .collect();
    let expected: Vec<String> = (1..40_u8).step_by(2).map(|i| format!("c{i:02}")).collect();
    assert_eq!(
        names, expected,
        "exactly the drained collections' markers vanish"
    );
    assert!(
        survivors
            .iter()
            .all(|(_, cleared, cells)| cleared.len() == 2 && cells.is_empty()),
        "each surviving kb collection keeps both cleared sections"
    );

    store.clear_event(&kb.key);
    assert!(touched(&store, &kb).is_empty(), "kb's markers are swept");
    let ka = StateKey::new(segment, Arc::from("ka"));
    assert_eq!(
        touched(&store, &ka).len(),
        40,
        "the neighbouring key's markers are untouched"
    );
    Ok(())
}
