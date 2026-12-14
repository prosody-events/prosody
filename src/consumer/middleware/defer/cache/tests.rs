//! The views of a shared defer cache stay apart.

use super::SharedCache;
use crate::Key;
use quickcheck_macros::quickcheck;
use std::collections::HashMap;

/// Views that the trace uses at once.
const VIEWS: usize = 3;

/// Keys that the trace uses, so that the views write the same keys.
const KEYS: u8 = 6;

/// A capacity far above the entries of a trace, so that no entry is evicted.
const CAPACITY: usize = 1 << 16;

/// After every step, each view reads exactly the values that it wrote. A view
/// never reads a value of another view, and a new assignment starts empty.
///
/// A step `(view, Some((key, value)))` writes through a view, and
/// `(view, None)` replaces the view with the view of a new assignment.
///
/// Falsify: key the entries by `Key` alone in `SharedCache`, or give a new
/// assignment the number of the last one.
#[quickcheck]
fn views_read_only_their_own_writes(trace: Vec<(usize, Option<(u8, u8)>)>) -> bool {
    let shared = SharedCache::new(CAPACITY);
    let mut views: Vec<_> = (0..VIEWS).map(|_| shared.assignment()).collect();
    let mut model: Vec<HashMap<u8, u8>> = vec![HashMap::new(); VIEWS];
    let keys: Vec<Key> = (0..KEYS).map(|key| Key::from(key.to_string())).collect();

    trace.into_iter().all(|(view, write)| {
        let view = view % VIEWS;
        if let Some((key, value)) = write {
            let key = key % KEYS;
            views[view].insert(&keys[usize::from(key)], value);
            model[view].insert(key, value);
        } else {
            views[view] = shared.assignment();
            model[view].clear();
        }

        views.iter().zip(&model).all(|(cache, written)| {
            (0..KEYS).all(|key| cache.get(&keys[usize::from(key)]) == written.get(&key).copied())
        })
    })
}
