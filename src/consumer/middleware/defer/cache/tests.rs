//! Each live cache entry equals the store that it mirrors.

use super::{Cached, SharedCache};
use crate::Key;
use color_eyre::Result;
use color_eyre::eyre::OptionExt;
use futures::FutureExt;
use futures::future::pending;
use quickcheck_macros::quickcheck;
use std::cell::RefCell;
use std::collections::HashMap;
use std::time::{Duration, Instant};

/// Views that the trace uses at once.
const VIEWS: usize = 3;

/// Keys that the trace uses, so that the views write the same keys.
const KEYS: u8 = 6;

/// A capacity far above the entries of a trace, so that no entry is evicted.
const CAPACITY: usize = 1 << 16;

/// The store of one partition: the value of each key.
type Store = RefCell<HashMap<u8, u8>>;

/// One step of a trace: a view, a key, and a write or a reassignment.
type Step = (usize, u8, Option<(u8, u8)>);

/// After every step, each view reads the value of its own store, and each
/// cached entry equals that value.
///
/// Each view mirrors the store of its own partition. A step
/// `(view, key, Some((value, outcome)))` writes through the view:
/// - outcome 0 applies the write and succeeds;
/// - outcome 1 applies the write and then fails, as a timeout does;
/// - outcome 2 fails before the store applies the write;
/// - outcome 3 applies the write, and then the caller drops the future.
///
/// A step `(view, _, None)` replaces the view with the view of a new
/// assignment of the same partition, after another consumer cleared it.
///
/// Falsify: key the entries by `Key` alone, give a new assignment the number
/// of the last one, or keep the old entry while a write runs.
#[quickcheck]
fn entries_equal_their_store(trace: Vec<Step>) -> bool {
    let shared = SharedCache::new(CAPACITY);
    let mut views: Vec<_> = (0..VIEWS).map(|_| shared.assignment()).collect();
    let stores: Vec<Store> = (0..VIEWS).map(|_| Store::default()).collect();
    let keys: Vec<Key> = (0..KEYS).map(|key| Key::from(key.to_string())).collect();

    trace.into_iter().all(|(view, key, write)| {
        let view = view % VIEWS;
        let (index, store) = (key % KEYS, &stores[view]);
        match write {
            None => {
                views[view] = shared.assignment();
                store.borrow_mut().clear();
            }
            Some((value, outcome)) => {
                let write = async {
                    if outcome % 4 != 2 {
                        store.borrow_mut().insert(index, value);
                    }
                    match outcome % 4 {
                        0 => Ok(()),
                        3 => pending().await,
                        _ => Err(()),
                    }
                };
                let next = Cached::lasting(Some(value));
                let _ = views[view]
                    .write(&keys[usize::from(index)], next, write)
                    .now_or_never();
            }
        }

        views.iter().zip(&stores).all(|(cache, store)| {
            (0..KEYS).all(|key| {
                let expected = store.borrow().get(&key).copied();
                let key = &keys[usize::from(key)];
                let cached = cache.get(key).is_none_or(|cached| cached.value == expected);
                let read = async { Ok::<_, ()>(Cached::lasting(expected)) };
                let read = cache.read(key, read).now_or_never();
                cached && matches!(read, Some(Ok(cached)) if cached.value == expected)
            })
        })
    })
}

/// An entry expires with the earliest cell that it mirrors, and a later
/// write keeps that bound.
///
/// Falsify: ignore the expiry in `get`, or drop `self.expires` in `then`.
#[test]
fn entries_expire_with_their_cells() -> Result<()> {
    let view = SharedCache::new(CAPACITY).assignment();
    let key = Key::from("key");
    let past = Instant::now()
        .checked_sub(Duration::from_secs(10))
        .ok_or_eyre("the clock starts too late")?;

    let expired = Cached::read(1_u8, past, [Some(5_i32), None]);
    let _ = view
        .write(&key, expired.clone(), async { Ok::<_, ()>(()) })
        .now_or_never();
    assert!(
        view.get(&key).is_none(),
        "an expired entry must read as a miss"
    );

    let rewritten = expired.then(2_u8, 3_600);
    let _ = view
        .write(&key, rewritten, async { Ok::<_, ()>(()) })
        .now_or_never();
    assert!(
        view.get(&key).is_none(),
        "a write must keep the unchanged cells' expiry"
    );

    let live = Cached::read(3_u8, past, [Some(3_600_i32), None]);
    let _ = view
        .write(&key, live.then(4_u8, 0), async { Ok::<_, ()>(()) })
        .now_or_never();
    assert_eq!(
        view.get(&key).map(|cached| cached.value),
        Some(4_u8),
        "a live entry is a hit"
    );
    Ok(())
}
