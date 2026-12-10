//! Process-shared fjall database for the keyed-state test suites.
//!
//! Creating a fjall [`Database`] (a directory open) and each keyspace (a
//! directory `fsync`, ~128 ms on APFS) is the dominant cost in the fjall-backed
//! suites; fjall has no in-memory mode, so the only lever is to stop
//! *creating*. This module hands every test **one** process-wide database whose
//! keyspaces are opened once and reused across a property's iterations. Row
//! isolation comes from a fresh v4 segment per iteration (in the
//! [`CollectionId`](crate::state::CollectionId)), never the keyspace name, so a
//! reused keyspace grows but never aliases another test's rows.
//!
//! # Isolation contract
//!
//! * A **non-clearing** test ([`cache`], [`cache_with_clock`]) may share any
//!   keyspace name: distinct v4 segments keep its rows disjoint from every
//!   other test's, even in one keyspace under `cargo test`'s thread-per-test.
//! * A **clearing** test ([`cold_cache`]) MUST pass a keyspace name no other
//!   test uses — `clear` wipes the whole keyspace. Quickcheck runs a property's
//!   iterations sequentially, so a single clearing test never races itself.
//!
//! # Removal
//!
//! A static is never dropped, so a test database directory stays after its
//! process ends. Each such directory is a [`TestDir`] in the
//! `target/prosody-fjall-test` directory of the checkout. Its process holds a
//! lock on its `owner` file until the process ends, also after a crash. Each
//! new [`TestDir`] removes the directories whose lock it can get. Thus the
//! directory of an ended process stays only until the next test process
//! starts.

use super::client::keyspace_options;
use super::{CacheSlot, Clock, FjallCellCache, MarkerCheckSet};
use color_eyre::eyre::{Result, eyre};
use fjall::{Database, Keyspace};
use std::fs::{self, File, TryLockError};
use std::io::{self, ErrorKind};
use std::path::{Path, PathBuf};
use std::sync::LazyLock;
use tracing::warn;
use uuid::Uuid;

/// The directory that holds every [`TestDir`]. It is in the checkout, so each
/// user has a different one.
const PARENT: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/target/prosody-fjall-test");

/// Name of the file in a [`TestDir`] that its process keeps locked.
const OWNER: &str = "owner";

/// One fjall database shared by every test in the process, created once.
static SHARED_DB: LazyLock<Result<(Database, TestDir), String>> = LazyLock::new(|| {
    let dir = TestDir::new().map_err(|e| e.to_string())?;
    let database = Database::builder(dir.path())
        .open()
        .map_err(|e| e.to_string())?;
    Ok((database, dir))
});

/// A directory for a database that lives as long as its process.
///
/// A later [`TestDir::new`] in any process removes it after its process ends
/// (see the module docs).
pub struct TestDir {
    /// The `db` subdirectory. fjall creates it when it opens the database.
    path: PathBuf,
    /// The locked `owner` file. The lock marks the directory as live.
    _owner: File,
}

impl TestDir {
    /// Creates a new directory, then removes the directories of ended
    /// processes.
    ///
    /// The `owner` file gets its name only after it is locked, so no process
    /// removes a directory that is not yet ready. A failed removal logs a
    /// warning and does not fail this call. The file IO blocks, which is
    /// acceptable in test code.
    pub fn new() -> io::Result<Self> {
        let dir = Path::new(PARENT).join(Uuid::new_v4().simple().to_string());
        fs::create_dir_all(&dir)?;
        let unnamed = dir.join("owner.new");
        let owner = File::create(&unnamed)?;
        owner.lock()?;
        fs::rename(unnamed, dir.join(OWNER))?;

        for entry in fs::read_dir(PARENT)? {
            let removed = entry.and_then(|entry| remove_if_ended(&entry.path()));
            // `NotFound`: the `owner` file is not yet named, or another
            // process removed the directory first.
            if let Err(error) = removed
                && error.kind() != ErrorKind::NotFound
            {
                warn!(%error, "Cannot remove an old fjall test directory. The next test process tries again.");
            }
        }

        Ok(Self {
            path: dir.join("db"),
            _owner: owner,
        })
    }

    /// The directory for the database.
    pub fn path(&self) -> &Path {
        &self.path
    }
}

/// The process-shared [`Database`] (see the module docs).
fn shared_database() -> Result<Database> {
    match &*SHARED_DB {
        Ok((db, _)) => Ok(db.clone()),
        Err(e) => Err(eyre!("shared fjall database init failed: {e}")),
    }
}

/// The shared database plus the `name` keyspace, opened (get-or-create) and
/// reused. Prefer [`cache`]/[`cold_cache`]; use this only when a test needs the
/// raw [`Keyspace`] (e.g. to read a stored row byte-for-byte).
pub fn keyspace(name: &str) -> Result<(Database, Keyspace)> {
    let database = shared_database()?;
    let keyspace = database.keyspace(name, keyspace_options)?;
    Ok((database, keyspace))
}

/// A **warm-reuse** [`FjallCellCache`] over the `name` keyspace: created once
/// and reused across iterations (no clear); distinct v4 segments keep
/// iterations disjoint. The default for every non-crash test.
pub fn cache(name: &str) -> Result<FjallCellCache> {
    let (database, keyspace) = keyspace(name)?;
    Ok(FjallCellCache::new(database, keyspace, Clock::Wall))
}

/// Like [`cache`] but driven by a test-controlled [`Clock`].
pub fn cache_with_clock(name: &str, clock: Clock) -> Result<FjallCellCache> {
    let (database, keyspace) = keyspace(name)?;
    Ok(FjallCellCache::new(database, keyspace, clock))
}

/// Returns a cold marker-check set over a new, uniquely named keyspace.
///
/// Each call models a new assignment. The keyspace is never shared or cleared.
/// Creation costs one directory `fsync` (~128 ms on APFS).
pub fn cold_marker_checks() -> Result<MarkerCheckSet> {
    let name = format!("cassandra_cell_checks_{}", Uuid::new_v4().simple());
    Ok(MarkerCheckSet::from(CacheSlot::from(cache(&name)?)))
}

/// A **cold** [`FjallCellCache`]: get-or-create the `name` keyspace, then
/// [`clear`](Keyspace::clear) it — modeling a fresh assignment (a cold cache
/// over the same warm durable backing) without a keyspace-creation `fsync`.
/// Cache lookups key on `(segment, key, cell)`, never the keyspace name, so a
/// cleared reused keyspace is byte-for-byte a brand-new one. The caller MUST
/// own `name` exclusively (see the module's isolation contract).
pub fn cold_cache(name: &str) -> Result<FjallCellCache> {
    let (database, keyspace) = keyspace(name)?;
    keyspace.clear()?;
    Ok(FjallCellCache::new(database, keyspace, Clock::Wall))
}

/// Removes the [`TestDir`] at `dir` if its process has ended.
fn remove_if_ended(dir: &Path) -> io::Result<()> {
    let owner = File::open(dir.join(OWNER))?;
    match owner.try_lock() {
        Ok(()) => fs::remove_dir_all(dir),
        Err(TryLockError::WouldBlock) => Ok(()),
        Err(TryLockError::Error(error)) => Err(error),
    }
}
