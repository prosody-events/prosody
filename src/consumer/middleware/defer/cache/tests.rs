//! The views of a shared defer cache stay apart.

use super::SharedCache;
use crate::Key;
use quickcheck::{Arbitrary, Gen};
use quickcheck_macros::quickcheck;
use std::collections::HashMap;

/// Views that the trace uses at once.
const VIEWS: usize = 3;

/// Keys that the trace uses, so that the views write the same keys.
const KEYS: u8 = 6;

/// A capacity far above the entries of a trace, so that no entry is evicted.
const CAPACITY: usize = 1 << 16;

/// One step of a trace against one view.
#[derive(Clone, Debug)]
enum Step {
    Insert {
        view: usize,
        key: u8,
        value: u8,
    },
    Remove {
        view: usize,
        key: u8,
    },
    /// Replaces the view with the view of a new assignment.
    Reassign {
        view: usize,
    },
}

impl Arbitrary for Step {
    fn arbitrary(g: &mut Gen) -> Self {
        let view = usize::arbitrary(g) % VIEWS;
        let key = u8::arbitrary(g) % KEYS;
        match u8::arbitrary(g) % 5 {
            0 => Self::Remove { view, key },
            1 => Self::Reassign { view },
            _ => Self::Insert {
                view,
                key,
                value: u8::arbitrary(g),
            },
        }
    }
}

/// After every step, each view reads exactly the values that it wrote. A view
/// never reads a value of another view, and a new assignment starts empty.
///
/// Falsify: key the entries by `Key` alone in `SharedCache`, or give a new
/// assignment the number of the last one.
#[quickcheck]
fn views_read_only_their_own_writes(trace: Vec<Step>) -> bool {
    let shared = SharedCache::new(CAPACITY);
    let mut views: Vec<_> = (0..VIEWS).map(|_| shared.assignment()).collect();
    let mut model: Vec<HashMap<u8, u8>> = vec![HashMap::new(); VIEWS];
    let keys: Vec<Key> = (0..KEYS).map(|key| Key::from(key.to_string())).collect();

    for step in trace {
        match step {
            Step::Insert { view, key, value } => {
                views[view].insert(&keys[usize::from(key)], value);
                model[view].insert(key, value);
            }
            Step::Remove { view, key } => {
                views[view].remove(&keys[usize::from(key)]);
                model[view].remove(&key);
            }
            Step::Reassign { view } => {
                views[view] = shared.assignment();
                model[view].clear();
            }
        }

        let agrees = views.iter().zip(&model).all(|(cache, written)| {
            (0..KEYS).all(|key| cache.get(&keys[usize::from(key)]) == written.get(&key).copied())
        });
        if !agrees {
            return false;
        }
    }
    true
}
