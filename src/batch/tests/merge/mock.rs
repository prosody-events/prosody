//! The mock check: in mock mode, each merger runs the group failure path, so a
//! `merge` that breaks its contract shows in a test.

use super::{Context, MAX_WAIT, in_groups};
use crate::batch::erased::{BatchMethods, DynBatch, ErasedDefinition};
use crate::batch::tests;
use crate::batch::tests::erased::{Fake, Maker};
use crate::batch::{
    Batch, BatchSettings, CancelSignal, Measure, Merge, batch, erased_handles, erased_set, register,
};
use crate::consumer::event_context::{DynEventContext, EventContext};
use color_eyre::eyre::{Report, Result, ensure};
use futures::FutureExt;
use futures::future::join_all;
use parking_lot::Mutex;
use std::any::Any;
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
        _signal: CancelSignal<'_>,
    ) -> impl Future<Output = Result<(), Infallible>> + Send {
        let records = self.records.get_mut().drain(..);
        self.store.lock().extend(records);
        ready(Ok(()))
    }
}

impl Measure for Drain {
    fn size(&self) -> usize {
        0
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

/// The mock check through the batch of a language client. The abort of each
/// group object first runs the client merges. A draining client merge then
/// loses the records that it moved out, as a typed one does.
#[tokio::test(start_paused = true)]
async fn erased_mock_check_runs_client_merges() -> Result<()> {
    for (drains, expected) in [(true, 0), (false, 2)] {
        let flushed = erased_flushed_records(drains).await?;
        ensure!(
            flushed == expected,
            "a client merge that drains {drains} flushed {flushed} records"
        );
    }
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
        ..in_groups(2)
    };
    let definition = batch(factory).max_wait(MAX_WAIT);
    let (handle, tables, mergers) = register(definition, settings)?;
    let handle = &handle;
    let attempts = (0..2).map(|id| {
        tests::attempt(&tables, Context::new(), move |context| async move {
            EventContext::batch(&context, handle, |object| object.records.get_mut().push(id))
        })
    });
    let ended = join_all(attempts).await;
    mergers.close().await;

    ensure!(ended.iter().all(Result::is_ok), "an attempt failed");
    Ok(store.lock().len())
}

/// Runs two attempts in mock mode through client objects over [`Drain`], and
/// returns the count of their records that flushed.
async fn erased_flushed_records(drains: bool) -> Result<usize> {
    let store = Arc::new(Mutex::new(Vec::new()));
    let factory = Maker({
        let store = store.clone();
        move || {
            let drain = Drain {
                records: Mutex::new(Vec::new()),
                store: store.clone(),
                drains,
            };
            let methods = BatchMethods::FLUSH | BatchMethods::MERGE;
            let object: Box<dyn DynBatch> = Box::new(Fake::new(drain, methods));
            ready(Ok(object)).boxed()
        }
    });
    let keys = ["max_wait"];
    let max_wait = Some(MAX_WAIT);
    let definition =
        ErasedDefinition::new("drain", Box::new(factory), None, keys, max_wait, None, None)?;
    let settings = BatchSettings {
        mock: true,
        ..in_groups(2)
    };
    let (handles, tables, mergers) = register(erased_set(vec![definition])?, settings)?;
    let handle = &erased_handles(handles)[0];
    let attempts = (0..2).map(|id| {
        tests::attempt(&tables, Context::new(), move |context| async move {
            let lease = DynEventContext::batch(&context, handle).await?;
            let fake = (lease.object() as &dyn Any).downcast_ref::<Fake<Drain>>();
            let pushed = fake.and_then(|fake| fake.with(|drain| drain.records.get_mut().push(id)));
            ensure!(pushed.is_some(), "the client object was busy");
            Ok::<_, Report>(())
        })
    });
    let ended = join_all(attempts).await;
    mergers.close().await;

    ensure!(ended.iter().all(Result::is_ok), "an attempt failed");
    Ok(store.lock().len())
}
