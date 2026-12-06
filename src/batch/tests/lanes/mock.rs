//! The mock check: in mock mode, each lane runs the group failure path, so a
//! `merge` that breaks its contract shows in a test.

use super::{LINGER, joined, shared};
use crate::batch::{Batch, HoldError, Layout, Merge, Signal, batch, register};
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

/// In mock mode, every flight aborts its group and returns each member's
/// object. So the records that a wrong `merge` moved out never land, and
/// each member of a right `merge` lands its own record.
#[tokio::test(start_paused = true)]
async fn mock_check_runs_group_failure() -> Result<()> {
    let landed = landed_records(true).await?;
    ensure!(landed == 0, "a draining merge landed {landed} records");
    let landed = landed_records(false).await?;
    ensure!(landed == 2, "a copying merge landed {landed} records");
    Ok(())
}

/// Runs two attempts in mock mode, and returns the count of their records
/// that landed.
async fn landed_records(drains: bool) -> Result<usize> {
    let store = Arc::new(Mutex::new(Vec::new()));
    let factory = {
        let store = store.clone();
        move || Drain {
            records: Mutex::new(Vec::new()),
            store: store.clone(),
            drains,
        }
    };
    let layout = Layout {
        mock: true,
        ..shared(2)
    };
    let definition = batch(factory).linger(LINGER);
    let (handle, tables, lanes) = register(definition, layout)?;
    let handle = &handle;
    let attempts = (0..2).map(|id| {
        joined(&tables, move |context| async move {
            let mut object = context.batch(handle)?;
            object.records.get_mut().push(id);
            Ok::<_, HoldError>(())
        })
    });
    let ended = join_all(attempts).await;
    lanes.close().await;

    ensure!(ended.iter().all(Result::is_ok), "an attempt failed");
    Ok(store.lock().len())
}
