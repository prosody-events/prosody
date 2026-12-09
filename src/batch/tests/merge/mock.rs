//! The mock check: in mock mode, each merger runs the group failure path, so a
//! `merge` that breaks its contract shows in a test.

use super::{LINGER, joined, shared};
use crate::batch::{Batch, BatchAccessError, BatchSettings, Merge, Signal, batch, register};
use crate::consumer::event_context::EventContext;
use color_eyre::eyre::{Result, ensure};
use futures::future::join_all;
use parking_lot::Mutex;
use std::convert::Infallible;
use std::future::ready;
use std::sync::Arc;

/// A batch whose `merge` copies the other object's records, or moves them
/// out when it `drains`. A draining merge breaks the `Merge` contract: its
/// members then flush nothing alone.
struct Drain {
    records: Mutex<Vec<usize>>,
    store: Arc<Mutex<Vec<usize>>>,
    drains: bool,
}

impl Batch for Drain {
    type Error = Infallible;

    fn flush(
        &mut self,
        _signal: Signal<'_>,
    ) -> impl Future<Output = Result<(), Infallible>> + Send {
        let records = self.records.get_mut().drain(..);
        self.store.lock().extend(records);
        ready(Ok(()))
    }
}

impl Merge for Drain {
    fn merge(&mut self, other: &Self) {
        let mut records = other.records.lock();
        let records = if self.drains {
            records.drain(..).collect()
        } else {
            records.clone()
        };
        self.records.get_mut().extend(records);
    }
}

/// In mock mode, every group aborts its group object and returns each
/// member's object. A wrong `merge` therefore loses the records that it moved
/// out, and each member of a right `merge` keeps its own record.
#[tokio::test(start_paused = true)]
async fn mock_check_runs_group_failure() -> Result<()> {
    let flushed = flushed_records(true).await?;
    ensure!(flushed == 0, "a draining merge flushed {flushed} records");
    let flushed = flushed_records(false).await?;
    ensure!(flushed == 2, "a copying merge flushed {flushed} records");
    Ok(())
}

/// Runs two attempts in mock mode, and returns the count of their records
/// that flushed.
async fn flushed_records(drains: bool) -> Result<usize> {
    let store = Arc::new(Mutex::new(Vec::new()));
    let factory = {
        let store = store.clone();
        move || Drain {
            records: Mutex::new(Vec::new()),
            store: store.clone(),
            drains,
        }
    };
    let settings = BatchSettings {
        mock: true,
        ..shared(2)
    };
    let definition = batch(factory).linger(LINGER);
    let (handle, tables, mergers) = register(definition, settings)?;
    let handle = &handle;
    let attempts = (0..2).map(|id| {
        joined(&tables, move |context| async move {
            let mut object = context.batch(handle)?;
            object.records.get_mut().push(id);
            Ok::<_, BatchAccessError>(())
        })
    });
    let ended = join_all(attempts).await;
    mergers.close().await;

    ensure!(ended.iter().all(Result::is_ok), "an attempt failed");
    Ok(store.lock().len())
}
