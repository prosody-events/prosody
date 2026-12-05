//! The hold gate: which accesses it allows, and the keyed-state commit that
//! a handler makes in the middle of its call.

use super::{Call, Log, Make, ProbeError, Steps, attempt, commit, context, subscribe};
use crate::batch::{
    ApplyError, AttemptError, Factory, Flushed, HoldError, Layout, OpenError, PhaseFailure,
    batch_async, register,
};
use crate::consumer::event_context::EventContext;
use crate::consumer::middleware::tests::test_support::{
    MockEventContext, cart, committed_json_value, recording_session,
};
use crate::error::{ClassifyError, ErrorCategory};
use crate::state::access::StateAccessError;
use crate::state::descriptor::{CellStateError, Registered};
use crate::state::registry::{CollectionDef, CollectionDefRegistry};
use crate::state::session::StageVote;
use crate::state::{EventRef, StateKey};
use color_eyre::eyre::{Result, bail, ensure};
use futures::future::join;
use serde_json::json;
use std::future::ready;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use tokio::task::yield_now;
use uuid::Uuid;

/// An object without a prepare.
const PLAIN: Steps = Steps {
    prepares: false,
    prepare: None,
    flush: None,
    late: false,
};

/// An object without a prepare, and an object with one.
pub(super) const STEPS: [Steps; 3] = [
    PLAIN,
    Steps {
        prepares: true,
        ..PLAIN
    },
    PLAIN,
];

/// A keyed-state `commit()` that finds a live guard fails `Busy`, writes
/// nothing, and fails the attempt.
#[tokio::test]
async fn busy_commit_writes_nothing() -> Result<()> {
    let log = Log::default();
    let ((a, ..), tables) = subscribe(STEPS, &log)?;
    let mut registry = CollectionDefRegistry::default();
    registry.register(&cart(), CollectionDef::new(None))?;
    let key = StateKey::new(Uuid::new_v4(), Arc::from("user-1"));
    let event = EventRef::Message {
        dedup_id: Uuid::new_v4(),
    };
    let (session, cells, _dirty, _recorded) = recording_session(registry, key.clone(), event);
    let context = MockEventContext::new().with_session(session);
    let result = Box::pin(attempt(&tables, context, |context| async move {
        let guard = context.batch(&a)?;
        let cart = context.state(Registered::new(cart()))?;
        cart.set(json!(1_u8)).await?;
        let committed = cart.commit().await.map(drop);
        drop(guard);
        Ok::<_, color_eyre::Report>(committed)
    }))
    .await;

    let Err(AttemptError::Phase {
        output,
        failure: PhaseFailure::Lent { .. },
    }) = result
    else {
        bail!("the attempt did not fail at the commit");
    };
    ensure!(matches!(
        output,
        Err(CellStateError::Access(StateAccessError::Apply(
            ApplyError::Busy { .. }
        )))
    ));
    let stored = committed_json_value(&cells, key, "cart").await?;
    ensure!(stored.is_none(), "a failed commit wrote {stored:?}");
    Ok(())
}

/// A keyed-state `commit()` holds the session gate from its flush to its
/// write. A change that another branch makes after the flush waits for the
/// write. So the commit never writes a change whose batch work did not flush.
#[tokio::test]
async fn commit_writes_no_change_after_its_flush() -> Result<()> {
    let log = Log::default();
    let ((a, ..), tables) = subscribe(STEPS, &log)?;
    let mut registry = CollectionDefRegistry::default();
    registry.register(&cart(), CollectionDef::new(None))?;
    let key = StateKey::new(Uuid::new_v4(), Arc::from("user-1"));
    let event = EventRef::Message {
        dedup_id: Uuid::new_v4(),
    };
    let (session, cells, _dirty, _recorded) = recording_session(registry, key.clone(), event);
    let (view, stored) = (&log, &cells);
    let context = MockEventContext::new().with_session(session);
    let result = Box::pin(attempt(&tables, context, |context| async move {
        let cart = context.state(Registered::new(cart()))?;
        let later = async {
            while !view.calls(0).contains(&Call::Flush) {
                yield_now().await;
            }
            while context.batch(&a).map(drop).is_err() {
                yield_now().await;
            }
            cart.set(json!(2_u8)).await
        };
        let first = async {
            drop(context.batch(&a)?);
            cart.set(json!(1_u8)).await?;
            cart.commit().await?;
            Ok::<_, color_eyre::Report>(())
        };
        let (later, first) = join(later, first).await;
        later?;
        first?;
        committed_json_value(stored, key, "cart").await
    }))
    .await;

    let written = output(result)?;
    ensure!(written == Some(json!(1_u8)), "the commit wrote {written:?}");
    Ok(())
}

/// A guard that is alive when the handler returns fails the attempt
/// `Transient`. The lent object ends by a drop with its guard, and the other
/// objects abort.
#[tokio::test]
async fn guard_alive_at_return_fails_the_attempt() -> Result<()> {
    let log = Log::default();
    let ((a, b, _), tables) = subscribe(STEPS, &log)?;
    let outer = context(StageVote::Ready);
    let mut kept = None;
    let (slot, view) = (&mut kept, &outer);
    let result = attempt(&tables, outer.clone(), |context| async move {
        drop(context.batch(&b)?);
        *slot = Some(view.batch(&a)?);
        Ok::<_, HoldError>(())
    })
    .await;
    drop(kept);

    let Err(error) = result else {
        bail!("the attempt succeeded");
    };
    ensure!(error.classify_error() == ErrorCategory::Transient);
    ensure!(matches!(
        error,
        AttemptError::Phase {
            failure: PhaseFailure::Lent { .. },
            ..
        }
    ));
    ensure!(log.calls(1) == [Call::Made, Call::Abort, Call::Dropped]);
    ensure!(log.calls(0) == [Call::Made, Call::Dropped]);
    Ok(())
}

/// An access after the handler call returned fails `Terminated`. An access
/// with the handle of another subscription, or on a context whose leaf has
/// no batch tables, fails `Unregistered`.
#[tokio::test]
async fn accesses_outside_the_attempt_fail() -> Result<()> {
    let log = Log::default();
    let ((a, ..), tables) = subscribe(STEPS, &log)?;
    let ((foreign, ..), _) = subscribe(STEPS, &log)?;
    let outer = context(StageVote::Ready);
    let inside = attempt(&tables, outer.clone(), |context| async move {
        Ok::<_, ProbeError>(context.batch(&foreign).map(drop))
    })
    .await;
    ensure!(output(inside)? == Err(HoldError::Unregistered));
    ensure!(outer.batch(&a).map(drop) == Err(HoldError::Terminated));

    let bare = context(StageVote::Ready);
    let unarmed = attempt(&(), bare, |context| async move {
        Ok::<_, ProbeError>(context.batch(&a).map(drop))
    })
    .await;
    ensure!(output(unarmed)? == Err(HoldError::Unregistered));
    ensure!(log.entries().is_empty());
    Ok(())
}

/// A failed flush during a commit fails the commit with the flush's
/// category, and the attempt with it. The object then aborts.
#[tokio::test]
async fn failed_commit_keeps_the_category() -> Result<()> {
    let log = Log::default();
    let mut steps = STEPS;
    steps[0].flush = Some(ErrorCategory::Permanent);
    let ((a, ..), tables) = subscribe(steps, &log)?;
    let result = attempt(&tables, context(StageVote::Ready), |context| async move {
        drop(context.batch(&a)?);
        Ok::<_, HoldError>(commit(&context).await)
    })
    .await;
    let Err(error) = result else {
        bail!("the attempt did not fail");
    };
    ensure!(error.classify_error() == ErrorCategory::Permanent);
    let AttemptError::Phase { output, failure } = error else {
        bail!("the handler failed");
    };
    ensure!(matches!(
        output,
        Err(StateAccessError::Apply(ApplyError::Batch {
            category: ErrorCategory::Permanent,
            ..
        }))
    ));
    ensure!(matches!(failure, PhaseFailure::Batch(_)));
    ensure!(log.calls(0).ends_with(&[Call::Abort, Call::Dropped]));
    Ok(())
}

/// An async factory opens the object at the first access that succeeds. A
/// failed open keeps its category, and a later access returns the same
/// object.
#[tokio::test]
async fn async_factory_opens_once() -> Result<()> {
    let log = Log::default();
    let make = Make {
        id: 0,
        steps: PLAIN,
        log: log.clone(),
    };
    let failed = AtomicBool::new(false);
    let open = move || {
        ready(if failed.swap(true, Ordering::Relaxed) {
            Ok(make.make())
        } else {
            Err(ProbeError(ErrorCategory::Transient))
        })
    };
    let (handle, tables, _lanes) = register(batch_async(open), Layout::alone(1))?;
    let result = attempt(&tables, context(StageVote::Ready), |context| async move {
        let first = context.batch_async(&handle).await.map(drop);
        let second = context.batch_async(&handle).await.map(drop);
        let third = context.batch_async(&handle).await.map(drop);
        Ok::<_, HoldError>((first, second.is_ok() && third.is_ok()))
    })
    .await;

    let (first, opened) = output(result)?;
    let Err(error @ OpenError::Open(_)) = first else {
        bail!("the first open did not fail in the factory");
    };
    ensure!(error.classify_error() == ErrorCategory::Transient);
    ensure!(opened, "a later access failed");
    ensure!(log.calls(0) == [Call::Made, Call::Flush, Call::Dropped]);
    Ok(())
}

/// The handler's output of an attempt that succeeded.
fn output<O, P, E, F>(result: Result<Flushed<O, P>, AttemptError<E, O, F>>) -> Result<O> {
    let Ok(flushed) = result else {
        bail!("the attempt failed");
    };
    Ok(flushed.into_parts().0)
}
