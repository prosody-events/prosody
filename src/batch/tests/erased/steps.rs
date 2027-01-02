//! The steps that Prosody runs through a client object: the make, the size,
//! and the flush.

use super::{Fake, Maker, boxed, definition};
use crate::batch::erased::{BatchMethods, ErasedBatchError, ErasedDefinition};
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
/// type that wraps every client object. The definition and the message of a
/// client error give a binding the same text.
#[tokio::test]
async fn a_failed_flush_names_its_definition() -> Result<()> {
    let make = Make::new(0, PLAIN, &Log::default());
    let factory =
        Maker(move || ready(Ok(boxed(Fake::new(make.make(), BatchMethods::FLUSH)))).boxed());
    let named = definition(Box::new(factory))?;
    ensure!(
        named.name() == "rows",
        "the definition names {}",
        named.name()
    );
    let error = super::gone();
    ensure!(error.message() == error.to_string(), "the message differs");
    let (handles, tables, _mergers) =
        register(erased_set(vec![named])?, BatchSettings::without_groups(1))?;
    let handles = &erased_handles(handles);
    let failing = Fault {
        flush: Some(ErrorCategory::Permanent),
        ..Fault::default()
    };
    let result = Box::pin(attempt(
        &tables,
        context(StageStatus::Ready),
        |context| async move {
            let lease = DynEventContext::batch(&context, &handles[0]).await?;
            let fake = (lease.object() as &dyn Any).downcast_ref::<Fake<Probe>>();
            fake.and_then(|fake| fake.with(|probe| probe.hold(0, failing)));
            Ok::<_, ErasedBatchError>(())
        },
    ))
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

        let called = Box::pin(run_call(
            &tables,
            &(),
            context.clone(),
            None,
            |holding| async move {
                DynEventContext::batch(&holding, &handles[0])
                    .await
                    .map(drop)
                    .map_err(|_| ProbeError(ErrorCategory::Transient))
            },
        ))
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

/// A lease that drops while the client factory runs still ends the object
/// that the factory returns later. The client factory runs in its own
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
    let ended = Box::pin(attempt(
        &tables,
        context(StageStatus::Ready),
        |context| async move {
            let mut access = DynEventContext::batch(&context, handle);
            let waited = (&mut access).now_or_never().is_none();
            drop(access);
            Ok::<_, ProbeError>(waited)
        },
    ))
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
