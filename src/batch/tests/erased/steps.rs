//! The steps that Prosody runs through a client object: the make, the size,
//! and the flush.

use super::{Fake, Maker, boxed, definition};
use crate::batch::erased::{BatchMethods, DynBatch, ErasedDefinition};
use crate::batch::tests::probe::Probe;
use crate::batch::tests::{Call, Fault, Log, Make, PLAIN, ProbeError, attempt, context, drain};
use crate::batch::{
    AttemptError, BatchSettings, Factory, PhaseFailure, erased_handles, erased_set, register,
    run_call,
};
use crate::consumer::event_context::{DynEventContext, EventContext};
use crate::consumer::middleware::run::RunIds;
use crate::error::ErrorCategory;
use crate::state::descriptor::Registered;
use crate::state::session::sealed::StateLifecycle;
use crate::state::session::{LifecycleAccess, StageStatus};
use color_eyre::eyre::{Result, bail, ensure};
use futures::FutureExt;
use futures::future::ready;
use parking_lot::Mutex as SyncMutex;
use std::any::Any;
use std::sync::Arc;
use tokio::sync::{Notify, oneshot};

/// A failed flush of a client object names the definition, not the Rust
/// type that wraps every client object.
#[tokio::test]
async fn a_failed_flush_names_its_definition() -> Result<()> {
    let make = Make::new(0, PLAIN, &Log::default());
    let factory =
        Maker(move || ready(Ok(boxed(Fake::new(make.make(), BatchMethods::FLUSH)))).boxed());
    let (handles, tables, _mergers) = register(
        erased_set(vec![definition(Box::new(factory))?])?,
        BatchSettings::without_groups(1),
    )?;
    let handles = &erased_handles(handles);
    let failing = Fault {
        flush: Some(ErrorCategory::Permanent),
        ..Fault::default()
    };
    let result = attempt(&tables, context(StageStatus::Ready), |context| async move {
        let mut fail = |object: &dyn DynBatch| {
            let fake = (object as &dyn Any).downcast_ref::<Fake<Probe>>();
            fake.and_then(|fake| fake.with(|probe| probe.hold(0, failing)));
        };
        DynEventContext::batch_async(&context, &handles[0], &mut fail).await
    })
    .await;

    let Err(AttemptError::Phase {
        failure: PhaseFailure::Batch(failure),
        ..
    }) = result
    else {
        bail!("the flush did not fail the attempt");
    };
    ensure!(
        &*failure.batch == "rows",
        "the failure names {}",
        failure.batch
    );
    Ok(())
}

/// A failed size read counts the object as full, so the run ends after the
/// call. The same object with a working size stays below its limit.
#[tokio::test]
async fn a_failed_size_read_ends_the_run() -> Result<()> {
    for fails in [false, true] {
        let log = Log::default();
        let make = Make::new(0, PLAIN, &log);
        let methods = BatchMethods::FLUSH | BatchMethods::SIZE;
        let factory = Maker(move || {
            let fake = Fake::new(make.make(), methods);
            if fails {
                fake.fail_size();
            }
            ready(Ok(boxed(fake))).boxed()
        });
        let keys = ["max_size"];
        let definition =
            ErasedDefinition::new("rows", Box::new(factory), None, keys, None, Some(100), None)?;
        let (handles, tables, _mergers) = register(
            erased_set(vec![definition])?,
            BatchSettings::without_groups(1),
        )?;
        let handles = &erased_handles(handles);
        let context = context(StageStatus::Ready);
        context
            .state(Registered::new(LifecycleAccess))?
            .attempt_view()
            .run_view()
            .open_run(&RunIds::for_test());

        let called = run_call(&tables, &(), context.clone(), |holding| async move {
            let mut hold = |_: &dyn DynBatch| ();
            DynEventContext::batch_async(&holding, &handles[0], &mut hold)
                .await
                .map_err(|_| ProbeError(ErrorCategory::Transient))
        })
        .await;
        ensure!(called.is_ok(), "the call failed");
        let full = context
            .state(Registered::new(LifecycleAccess))?
            .attempt_view()
            .run_view()
            .at_limit();
        ensure!(
            full == fails,
            "a size that fails {fails} gave at limit {full}"
        );
    }
    Ok(())
}

/// An async access that drops while the client factory runs still ends the
/// object that the factory returns later. The client factory runs in its own
/// runtime, as in a language client, and does not stop when Prosody stops
/// waiting.
#[tokio::test]
async fn a_dropped_access_aborts_its_late_object() -> Result<()> {
    let log = Log::default();
    let make = Make::new(0, PLAIN, &log);
    let (released, client) = (Arc::new(Notify::new()), Arc::new(SyncMutex::new(None)));
    let factory = Maker({
        let (released, client) = (Arc::clone(&released), Arc::clone(&client));
        move || {
            let (sender, waiting) = oneshot::channel();
            let (make, released) = (make.clone(), Arc::clone(&released));
            let task = tokio::spawn(async move {
                released.notified().await;
                let fake = Fake::new(make.make(), BatchMethods::FLUSH | BatchMethods::ABORT);
                drop(sender.send(boxed(fake)));
            });
            *client.lock() = Some(task);
            async move { waiting.await.map_err(|_| super::gone()) }.boxed()
        }
    });
    let (handles, tables, _mergers) = register(
        erased_set(vec![definition(Box::new(factory))?])?,
        BatchSettings::without_groups(1),
    )?;
    let handle = &erased_handles(handles)[0];
    let ended = attempt(&tables, context(StageStatus::Ready), |context| async move {
        let mut none = |_: &dyn DynBatch| ();
        let mut access = DynEventContext::batch_async(&context, handle, &mut none).boxed();
        let waited = (&mut access).now_or_never().is_none();
        drop(access);
        Ok::<_, ProbeError>(waited)
    })
    .await;
    let Ok(flushed) = ended else {
        bail!("the attempt failed");
    };
    ensure!(
        flushed.into_parts().0,
        "the access did not wait for its factory"
    );

    released.notify_one();
    let Some(task) = client.lock().take() else {
        bail!("the factory never ran");
    };
    task.await?;
    drain(&log).await;
    let ended = [Call::Made, Call::Abort, Call::Dropped];
    ensure!(log.calls(0) == ended, "the object: {:?}", log.calls(0));
    Ok(())
}
