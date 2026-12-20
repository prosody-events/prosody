//! The suite of decision stores: the memory contract, and the differential
//! proof that the Cassandra store is identical.

use super::MemoryDecisionStore;
use color_eyre::Result;
use quickcheck_macros::quickcheck;
use suite::{Trace, keys, run_trace};
use tokio::runtime::Builder;

mod suite;
mod twin;

/// The decision store contract over the memory store. Each owner, and the
/// owner after a restart, gets the same store. Paused time skips the retry
/// delays.
#[quickcheck]
fn prop_memory_decision_trace(trace: Trace) -> Result<()> {
    let runtime = Builder::new_current_thread()
        .enable_all()
        .start_paused(true)
        .build()?;
    let store = MemoryDecisionStore::default();
    runtime.block_on(run_trace(store.clone(), store, keys(), trace))
}
