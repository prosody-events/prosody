//! The dirty store tracks a two-layer model over generated operation traces.

use super::*;
use color_eyre::eyre::ensure;

/// The bounded op pools the dirty-store trace ranges over: 2 keys × 2
/// collections × 2 sections × 3 coordinates, small enough that ops collide.
const OP_KEYS: u8 = 2;

const OP_COLLS: u8 = 2;

const OP_SECTIONS: i8 = 2;

const OP_COORDS: u8 = 3;

/// One dirty-store op over the bounded pools. A write names its layer: the
/// call layer when its flag is `true`, else the base.
#[derive(Clone, Copy, Debug)]
enum DirtyOp {
    Set(bool, u8, u8, i8, u8, u8),
    Clear(bool, u8, u8, i8, u8),
    ClearSection(bool, u8, u8, i8),
    Fold(u8, u8),
    RemoveCollection(u8, u8),
    ClearEvent(u8),
    DiscardCall(u8),
}

impl Arbitrary for DirtyOp {
    fn arbitrary(g: &mut Gen) -> Self {
        let on_call = bool::arbitrary(g);
        let key = u8::arbitrary(g) % OP_KEYS;
        let coll = u8::arbitrary(g) % OP_COLLS;
        let section = i8::arbitrary(g).rem_euclid(OP_SECTIONS);
        let coord = u8::arbitrary(g) % OP_COORDS;
        match u8::arbitrary(g) % 10 {
            0 | 1 => Self::Set(on_call, key, coll, section, coord, u8::arbitrary(g)),
            2 => Self::Clear(on_call, key, coll, section, coord),
            3 | 4 => Self::ClearSection(on_call, key, coll, section),
            5 | 6 => Self::Fold(key, coll),
            7 => Self::RemoveCollection(key, coll),
            8 => Self::DiscardCall(key),
            _ => Self::ClearEvent(key),
        }
    }
}

/// A shrinkable dirty-store trace.
#[derive(Clone, Debug)]
struct DirtyTrace(Vec<DirtyOp>);

impl Arbitrary for DirtyTrace {
    fn arbitrary(g: &mut Gen) -> Self {
        Self(Vec::<DirtyOp>::arbitrary(g).into_iter().take(40).collect())
    }

    fn shrink(&self) -> Box<dyn Iterator<Item = Self>> {
        Box::new(self.0.shrink().map(Self))
    }
}

/// The plain model of one layer: cells and markers keyed by pool indices.
#[derive(Clone, Default)]
struct LayerModel {
    cells: BTreeMap<(u8, u8, i8, u8), DirtyVal>,
    markers: BTreeSet<(u8, u8, i8)>,
}

/// The plain model of both layers.
#[derive(Default)]
struct DirtyModel {
    base: LayerModel,
    call: LayerModel,
}

/// Every read of one store over the whole pool, in a form to compare. The
/// collections are in `(key, collection)` order.
#[derive(Debug, PartialEq)]
struct View {
    collections: Vec<CollectionView>,
    /// The collection indices that each key touched.
    touched: Vec<BTreeSet<u8>>,
}

/// Every read of one collection.
#[derive(Debug, PartialEq)]
struct CollectionView {
    cleared: BTreeSet<i8>,
    dirty: bool,
    /// The whole-collection snapshot, as `(section, coordinate, outcome)`.
    cells: Vec<(i8, u8, DirtyVal)>,
    /// Per section: whether a marker clears it, and its snapshot.
    sections: Vec<(bool, Vec<(u8, DirtyVal)>)>,
    /// Per `(section, coordinate)`: the point lookup.
    lookups: Vec<Option<DirtyVal>>,
}

impl LayerModel {
    fn clear_section(&mut self, key: u8, coll: u8, section: i8) {
        self.markers.insert((key, coll, section));
        // The marker supersedes every buffered outcome of its section: the
        // durable clear's gap erase subsumes them all.
        self.cells
            .retain(|&(k, c, s, _), _| !(k == key && c == coll && s == section));
    }

    fn remove_collection(&mut self, key: u8, coll: u8) {
        self.cells.retain(|&(k, c, ..), _| !(k == key && c == coll));
        self.markers.retain(|&(k, c, _)| !(k == key && c == coll));
    }

    fn clear_event(&mut self, key: u8) {
        self.cells.retain(|&(k, ..), _| k != key);
        self.markers.retain(|&(k, ..)| k != key);
    }

    /// The reads that a store with exactly this content must give.
    fn view(&self) -> View {
        let mut collections = Vec::new();
        for k in 0..OP_KEYS {
            for c in 0..OP_COLLS {
                let cleared: BTreeSet<i8> = self
                    .markers
                    .iter()
                    .filter(|&&(k2, c2, _)| k2 == k && c2 == c)
                    .map(|&(.., s)| s)
                    .collect();
                let cells: Vec<(i8, u8, DirtyVal)> = self
                    .cells
                    .iter()
                    .filter(|&(&(k2, c2, ..), _)| k2 == k && c2 == c)
                    .map(|(&(.., s, x), val)| (s, x, val.clone()))
                    .collect();
                let sections = (0..OP_SECTIONS)
                    .map(|s| {
                        let snapshot = cells
                            .iter()
                            .filter(|(s2, ..)| *s2 == s)
                            .map(|(_, x, val)| (*x, val.clone()))
                            .collect();
                        (cleared.contains(&s), snapshot)
                    })
                    .collect();
                let lookups = (0..OP_SECTIONS)
                    .flat_map(|s| (0..OP_COORDS).map(move |x| (s, x)))
                    .map(|(s, x)| self.cells.get(&(k, c, s, x)).cloned())
                    .collect();
                let dirty = !cleared.is_empty() || !cells.is_empty();
                collections.push(CollectionView {
                    cleared,
                    dirty,
                    cells,
                    sections,
                    lookups,
                });
            }
        }
        let touched = (0..OP_KEYS)
            .map(|k| {
                let marked = self.markers.iter().filter(|m| m.0 == k).map(|m| m.1);
                let written = self.cells.keys().filter(|at| at.0 == k).map(|at| at.1);
                marked.chain(written).collect()
            })
            .collect();
        View {
            collections,
            touched,
        }
    }
}

impl DirtyModel {
    fn layer(&mut self, on_call: bool) -> &mut LayerModel {
        if on_call {
            &mut self.call
        } else {
            &mut self.base
        }
    }

    /// The single layer whose reads the merged reads must equal: the call
    /// layer's outcomes over the base outcomes that its markers do not hide.
    fn merged(&self) -> LayerModel {
        let mut merged = self.base.clone();
        for &(k, c, s) in &self.call.markers {
            merged.clear_section(k, c, s);
        }
        merged.cells.extend(self.call.cells.clone());
        merged
    }

    /// Moves the call layer's changes of one collection into the base.
    fn merge_call_layer(&mut self, key: u8, coll: u8) {
        let ours = |k: u8, c: u8| k == key && c == coll;
        let markers: Vec<_> = self.call.markers.iter().copied().collect();
        for (k, c, s) in markers {
            if ours(k, c) {
                self.base.clear_section(k, c, s);
            }
        }
        for (&at, val) in &self.call.cells {
            if ours(at.0, at.1) {
                self.base.cells.insert(at, val.clone());
            }
        }
        self.call.remove_collection(key, coll);
    }
}

/// The pool cell at `(section, coord)` — single-byte coordinates, so byte
/// order is numeric order.
fn pool_cell(section: i8, coord: u8) -> CellKey {
    CellKey {
        section: Section::new(section),
        coordinate: Coordinate::from_bytes(vec![coord]),
    }
}

/// Collects every read of `$store` over the pool into a [`View`]. A
/// collection that `touched_collections` names twice fails the trace. A macro
/// serves both [`Layer`] and [`DirtyStore`], which share the read names but
/// no trait.
macro_rules! view {
    ($store:expr, $ids:expr) => {{
        let store = $store;
        let ids: &[Vec<CollectionId>] = $ids;
        let mut collections = Vec::new();
        for k in 0..OP_KEYS {
            for c in 0..OP_COLLS {
                let id = &ids[k as usize][c as usize];
                let cleared = store
                    .cleared_sections(id)
                    .into_iter()
                    .map(i8::from)
                    .collect();
                let cells = store
                    .collection_snapshot(id)
                    .into_iter()
                    .map(|(cell, val)| (i8::from(cell.section), cell.coordinate.as_bytes()[0], val))
                    .collect();
                let sections = (0..OP_SECTIONS)
                    .map(|s| {
                        let snapshot = store
                            .section_snapshot(id, Section::new(s))
                            .into_iter()
                            .map(|(cell, val)| (cell.coordinate.as_bytes()[0], val))
                            .collect();
                        (store.section_cleared(id, Section::new(s)), snapshot)
                    })
                    .collect();
                let lookups = (0..OP_SECTIONS)
                    .flat_map(|s| (0..OP_COORDS).map(move |x| (s, x)))
                    .map(|(s, x)| store.lookup(id, pool_cell(s, x).as_ref()))
                    .collect();
                collections.push(CollectionView {
                    cleared,
                    dirty: store.collection_dirty(id),
                    cells,
                    sections,
                    lookups,
                });
            }
        }
        let mut touched = Vec::new();
        for k in 0..OP_KEYS {
            let mut names = BTreeSet::new();
            let key = &ids[k as usize][0].state_key().key;
            for (state_type, name) in store.touched_collections(key) {
                ensure!(state_type == StateType::Application);
                let c: u8 = name.as_str().trim_start_matches('c').parse()?;
                ensure!(names.insert(c), "collection c{c} named twice");
            }
            touched.push(names);
        }
        View {
            collections,
            touched,
        }
    }};
}

/// Drives a random op trace over both layers against a plain model of each.
/// After every op it compares each layer's reads with its model, and the
/// merged reads with [`DirtyModel::merged`]. A merge of the call layer must also
/// leave the merged reads as they were.
fn run_dirty_trace(DirtyTrace(ops): DirtyTrace) -> Result<()> {
    let segment = Uuid::new_v4();
    let ids: Vec<Vec<CollectionId>> = (0..OP_KEYS)
        .map(|k| {
            (0..OP_COLLS)
                .map(|c| {
                    Ok(CollectionId::new(
                        StateKey::new(segment, Arc::from(format!("k{k}").as_str())),
                        StateType::Application,
                        StateName::try_new(format!("c{c}"))?,
                    ))
                })
                .collect::<Result<_>>()
        })
        .collect::<Result<_>>()?;
    let store = DirtyStore::new();
    let mut model = DirtyModel::default();

    for op in ops {
        let layer = |on_call: bool| if on_call { store.call() } else { store.base() };
        match op {
            DirtyOp::Set(on_call, key, coll, section, coord, value) => {
                let id = &ids[key as usize][coll as usize];
                let bytes = Bytes::copy_from_slice(&[value]);
                layer(on_call).set_owned(id, &pool_cell(section, coord), bytes.clone());
                let set = DirtyVal::Set(bytes);
                model
                    .layer(on_call)
                    .cells
                    .insert((key, coll, section, coord), set);
            }
            DirtyOp::Clear(on_call, key, coll, section, coord) => {
                let id = &ids[key as usize][coll as usize];
                layer(on_call).clear(id, &pool_cell(section, coord));
                let at = (key, coll, section, coord);
                model.layer(on_call).cells.insert(at, DirtyVal::Cleared);
            }
            DirtyOp::ClearSection(on_call, key, coll, section) => {
                let id = &ids[key as usize][coll as usize];
                layer(on_call).clear_section(id, Section::new(section));
                model.layer(on_call).clear_section(key, coll, section);
            }
            DirtyOp::Fold(key, coll) => {
                let before = view!(&store, &ids);
                store.merge_call_layer(&ids[key as usize][coll as usize]);
                ensure!(
                    view!(&store, &ids) == before,
                    "{op:?} changed the merged reads"
                );
                model.merge_call_layer(key, coll);
            }
            DirtyOp::RemoveCollection(key, coll) => {
                store.remove_collection(&ids[key as usize][coll as usize]);
                model.base.remove_collection(key, coll);
                model.call.remove_collection(key, coll);
            }
            DirtyOp::ClearEvent(key) => {
                store.clear_event(&ids[key as usize][0].state_key().key);
                model.base.clear_event(key);
                model.call.clear_event(key);
            }
            DirtyOp::DiscardCall(key) => {
                store.discard_call(&ids[key as usize][0].state_key().key);
                model.call.clear_event(key);
            }
        }
        ensure!(
            view!(store.base(), &ids) == model.base.view(),
            "{op:?}: base diverged"
        );
        ensure!(
            view!(store.call(), &ids) == model.call.view(),
            "{op:?}: call diverged"
        );
        let merged = model.merged().view();
        ensure!(
            view!(&store, &ids) == merged,
            "{op:?}: merged reads diverged"
        );
    }
    Ok(())
}

/// The dirty store matches the two-layer model over random traces of set,
/// clear, clear-section, merge, remove, clear-event, and discard ops. A trace
/// uses 2 keys, 2 collections, and 2 sections. The test checks the reads of
/// each layer and the merged reads after every op.
#[test]
fn prop_dirty_store_tracks_model() {
    fn property(trace: DirtyTrace) -> TestResult {
        match run_dirty_trace(trace) {
            Ok(()) => TestResult::passed(),
            Err(error) => TestResult::error(format!("{error:#}")),
        }
    }
    QuickCheck::new().quickcheck(property as fn(DirtyTrace) -> TestResult);
}
