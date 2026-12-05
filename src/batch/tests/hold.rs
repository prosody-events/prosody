//! The hold gate: which accesses it allows, and the commit that a handler
//! asks for in the middle of its call.

use super::{Call, Context, Log, Make, ProbeError, Steps, context, subscribe};
use crate::batch::{
    ApplyError, AttemptError, Factory, Flushed, HoldError, OpenError, PhaseFailure, batch_async,
    register, run,
};
use crate::consumer::event_context::EventContext;
use crate::consumer::middleware::tests::test_support::{
    MockEventContext, cart, committed_json_value, recording_session,
};
use crate::error::{ClassifyError, ErrorCategory};
use crate::state::access::StateAccessError;
use crate::state::descriptor::{CellStateError, Registered};
use crate::state::registry::{CollectionDef, CollectionDefRegistry};
use crate::state::session::sealed::StateLifecycle;
use crate::state::session::{LifecycleAccess, StageVote};
use crate::state::tests::support::UnavailableState;
use crate::state::{EventRef, StateKey};
use color_eyre::eyre::{Result, bail, ensure};
use futures::future::join;
use futures::poll;
use serde_json::json;
use std::future::ready;
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::Poll;
use std::time::Duration;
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
const STEPS: [Steps; 3] = [
    PLAIN,
    Steps {
        prepares: true,
        ..PLAIN
    },
    PLAIN,
];

/// A mid-handler commit runs both phases on the objects used so far, before
/// it writes. The objects stay, so the end of the attempt flushes them again.
#[tokio::test]
async fn commit_flushes_the_used_objects_first() -> Result<()> {
    let log = Log::default();
    let ((a, b, _), tables) = subscribe(STEPS, &log);
    let view = &log;
    let result = run(&tables, context(StageVote::Ready), |context| async move {
        drop(context.batch(&a)?);
        drop(context.batch(&b)?);
        let applied = apply(&context).await;
        Ok::<_, HoldError>((applied, view.entries()))
    })
    .await;

    let (applied, during) = output(result)?;
    applied?;
    ensure!(
        during
            == [
                (0, Call::Made),
                (1, Call::Made),
                (0, Call::Flush),
                (1, Call::PreFlush),
                (1, Call::Flush),
            ],
        "the commit ran {during:?}"
    );
    let ended = [Call::Made, Call::Flush, Call::Flush, Call::Dropped];
    ensure!(log.calls(0) == ended);
    let ended = [
        Call::Made,
        Call::PreFlush,
        Call::Flush,
        Call::PreFlush,
        Call::Flush,
        Call::Dropped,
    ];
    ensure!(log.calls(1) == ended);
    Ok(())
}

/// A keyed-state `commit()` flushes the used objects before it writes. With
/// a live guard, the commit fails `Busy` and writes nothing.
#[tokio::test]
async fn keyed_state_commit_flushes_first() -> Result<()> {
    for guarded in [false, true] {
        let log = Log::default();
        let ((a, ..), tables) = subscribe(STEPS, &log);
        let mut registry = CollectionDefRegistry::default();
        registry.register(&cart(), CollectionDef::new(None))?;
        let key = StateKey::new(Uuid::new_v4(), Arc::from("user-1"));
        let event = EventRef::Message {
            dedup_id: Uuid::new_v4(),
        };
        let (session, cells, _dirty, _recorded) = recording_session(registry, key.clone(), event);
        let view = &log;
        let context = MockEventContext::new().with_session(session);
        let result = Box::pin(run(&tables, context, |context| async move {
            let guard = context.batch(&a)?;
            let guard = guarded.then_some(guard);
            let cart = context.state(Registered::new(cart()))?;
            cart.set(json!(1_u8)).await?;
            let committed = cart.commit().await.map(drop);
            drop(guard);
            Ok::<_, color_eyre::Report>((committed, view.calls(0)))
        }))
        .await;

        let (committed, during) = output(result)?;
        let stored = committed_json_value(&cells, key, "cart").await?;
        if guarded {
            ensure!(matches!(
                committed,
                Err(CellStateError::Access(StateAccessError::Apply(
                    ApplyError::Busy { .. }
                )))
            ));
            ensure!(during == [Call::Made], "the commit ran {during:?}");
            ensure!(stored.is_none(), "a failed commit wrote {stored:?}");
        } else {
            committed?;
            ensure!(
                during == [Call::Made, Call::Flush],
                "the commit ran {during:?}"
            );
            ensure!(stored == Some(json!(1_u8)), "the commit wrote {stored:?}");
        }
    }
    Ok(())
}

/// A keyed-state `commit()` holds the session gate from its flush to its
/// write. A change that another branch makes after the flush waits for the
/// write. So the commit never writes a change whose batch work did not flush.
#[tokio::test]
async fn commit_writes_no_change_after_its_flush() -> Result<()> {
    let log = Log::default();
    let ((a, ..), tables) = subscribe(STEPS, &log);
    let mut registry = CollectionDefRegistry::default();
    registry.register(&cart(), CollectionDef::new(None))?;
    let key = StateKey::new(Uuid::new_v4(), Arc::from("user-1"));
    let event = EventRef::Message {
        dedup_id: Uuid::new_v4(),
    };
    let (session, cells, _dirty, _recorded) = recording_session(registry, key.clone(), event);
    let (view, stored) = (&log, &cells);
    let context = MockEventContext::new().with_session(session);
    let result = Box::pin(run(&tables, context, |context| async move {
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

/// A commit fails `Busy` while a guard is alive. A second access fails `Busy`
/// too.
#[tokio::test]
async fn live_guard_fails_busy() -> Result<()> {
    let log = Log::default();
    let ((a, ..), tables) = subscribe(STEPS, &log);
    let result = run(&tables, context(StageVote::Ready), |context| async move {
        let guard = context.batch(&a)?;
        let second = context.batch(&a).map(drop);
        let applied = apply(&context).await;
        drop(guard);
        Ok::<_, HoldError>((second, applied))
    })
    .await;

    let (second, applied) = output(result)?;
    ensure!(second == Err(HoldError::Busy));
    ensure!(matches!(
        applied,
        Err(StateAccessError::Apply(ApplyError::Busy { .. }))
    ));
    ensure!(log.calls(0) == [Call::Made, Call::Flush, Call::Dropped]);
    Ok(())
}

/// A guard that is alive when the handler returns fails the attempt
/// `Transient`. The lent object ends by a drop with its guard, and the other
/// objects abort.
#[tokio::test]
async fn guard_alive_at_return_fails_the_attempt() -> Result<()> {
    let log = Log::default();
    let ((a, b, _), tables) = subscribe(STEPS, &log);
    let outer = context(StageVote::Ready);
    let mut kept = None;
    let (slot, view) = (&mut kept, &outer);
    let result = run(&tables, outer.clone(), |context| async move {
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
    let ((a, ..), tables) = subscribe(STEPS, &log);
    let ((foreign, ..), _) = subscribe(STEPS, &log);
    let outer = context(StageVote::Ready);
    let inside = run(&tables, outer.clone(), |context| async move {
        Ok::<_, ProbeError>(context.batch(&foreign).map(drop))
    })
    .await;
    ensure!(output(inside)? == Err(HoldError::Unregistered));
    ensure!(outer.batch(&a).map(drop) == Err(HoldError::Terminated));

    let bare = context(StageVote::Ready);
    let unarmed = run(&(), bare, |context| async move {
        Ok::<_, ProbeError>(context.batch(&a).map(drop))
    })
    .await;
    ensure!(output(unarmed)? == Err(HoldError::Unregistered));
    ensure!(log.entries().is_empty());
    Ok(())
}

/// A context of an earlier attempt epoch cannot reach the open attempt. Its
/// access and its commit fail `Terminated`, and its commit flushes nothing.
#[tokio::test]
async fn earlier_epoch_is_fenced() -> Result<()> {
    let log = Log::default();
    let ((a, ..), tables) = subscribe(STEPS, &log);
    let session = UnavailableState::new();
    let stale: Context = MockEventContext::new().with_session(session.clone());
    let current: Context = MockEventContext::new().with_session(session.next_attempt());
    let view = &log;
    let result = run(&tables, current, |context| async move {
        drop(context.batch(&a)?);
        let refused = stale.batch(&a).map(drop);
        let applied = apply(&stale).await;
        Ok::<_, HoldError>((refused, applied, view.entries()))
    })
    .await;

    let (refused, applied, during) = output(result)?;
    ensure!(refused == Err(HoldError::Terminated));
    ensure!(matches!(applied, Err(StateAccessError::Terminated)));
    ensure!(
        during == [(0, Call::Made)],
        "the stale commit ran {during:?}"
    );
    Ok(())
}

/// A failed flush during a commit fails the commit with the flush's
/// category, and the attempt with it. The object then aborts.
#[tokio::test]
async fn failed_commit_keeps_the_category() -> Result<()> {
    let log = Log::default();
    let mut steps = STEPS;
    steps[0].flush = Some(ErrorCategory::Permanent);
    let ((a, ..), tables) = subscribe(steps, &log);
    let result = run(&tables, context(StageVote::Ready), |context| async move {
        drop(context.batch(&a)?);
        Ok::<_, HoldError>(apply(&context).await)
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

/// A commit whose future drops during its serve leaves no answer behind. The
/// next commit runs the phases again and gets its own answer.
#[tokio::test]
async fn cancelled_commit_leaves_no_answer() -> Result<()> {
    let log = Log::default();
    let ((a, ..), tables) = subscribe(STEPS, &log);
    let view = &log;
    let result = run(&tables, context(StageVote::Ready), |context| async move {
        drop(context.batch(&a)?);
        {
            let mut first = pin!(apply(&context));
            while view.calls(0) != [Call::Made, Call::Flush] {
                if poll!(first.as_mut()).is_ready() {
                    return Ok(Err(StateAccessError::Terminated));
                }
                yield_now().await;
            }
        }
        let second = apply(&context).await;
        Ok::<_, HoldError>(second.map(|()| view.calls(0)))
    })
    .await;

    let during = output(result)??;
    ensure!(
        during == [Call::Made, Call::Flush, Call::Flush],
        "the commits ran {during:?}"
    );
    Ok(())
}

/// A commit from outside the handler call ends with the call. When the call
/// returns before the serve takes the commit, the commit gets `Terminated`.
/// When the serve took it first, the serve ends first and the commit
/// flushes.
#[tokio::test]
async fn outside_commit_ends_with_the_call() -> Result<()> {
    for served in [false, true] {
        let log = Log::default();
        let ((a, ..), tables) = subscribe(STEPS, &log);
        let outer = context(StageVote::Ready);
        let mut outside = pin!(apply(&outer));
        let pending = &mut outside;
        let result = run(&tables, outer.clone(), |context| async move {
            drop(context.batch(&a)?);
            let asked = poll!(pending.as_mut()).is_pending();
            if served {
                yield_now().await;
            }
            Ok::<_, HoldError>(asked)
        })
        .await;

        ensure!(output(result)?, "the outside commit did not wait");
        let Poll::Ready(answer) = poll!(outside.as_mut()) else {
            bail!("the outside commit outlived the call");
        };
        if served {
            answer?;
            ensure!(log.calls(0) == [Call::Made, Call::Flush, Call::Flush, Call::Dropped]);
        } else {
            ensure!(matches!(answer, Err(StateAccessError::Terminated)));
            ensure!(log.calls(0) == [Call::Made, Call::Flush, Call::Dropped]);
        }
    }
    Ok(())
}

/// A keyed-state commit that a leaked task starts after the handler returns
/// fails `Terminated` and writes nothing. The second commit takes the session
/// gate after the hold gate closes and before the seal, so only the closed
/// hold gate can stop it.
#[tokio::test]
async fn leaked_commit_after_the_call_fails() -> Result<()> {
    let log = Log::default();
    let ((a, ..), tables) = subscribe(STEPS, &log);
    let mut registry = CollectionDefRegistry::default();
    registry.register(&cart(), CollectionDef::new(None))?;
    let key = StateKey::new(Uuid::new_v4(), Arc::from("user-1"));
    let event = EventRef::Message {
        dedup_id: Uuid::new_v4(),
    };
    let (session, cells, _dirty, _recorded) = recording_session(registry, key.clone(), event);
    let outer = MockEventContext::new().with_session(session);
    let leaked = outer.state(Registered::new(cart()))?;
    let (set, queued) = (AtomicBool::new(false), AtomicBool::new(false));
    let flags = (&set, &queued);

    let attempt = Box::pin(run(&tables, outer.clone(), |context| async move {
        drop(context.batch(&a)?);
        context
            .state(Registered::new(cart()))?
            .set(json!(1_u8))
            .await?;
        flags.0.store(true, Ordering::Relaxed);
        while !flags.1.load(Ordering::Relaxed) {
            yield_now().await;
        }
        Ok::<_, color_eyre::Report>(())
    }));
    let commits = async {
        while !set.load(Ordering::Relaxed) {
            yield_now().await;
        }
        let mut both = pin!(join(leaked.commit(), leaked.commit()));
        ensure!(poll!(both.as_mut()).is_pending(), "a leaked commit ended");
        queued.store(true, Ordering::Relaxed);
        Ok::<_, color_eyre::Report>(both.await)
    };
    let (attempt, commits) = join(attempt, commits).await;

    output(attempt)?;
    let (first, second) = commits?;
    for committed in [first, second] {
        ensure!(matches!(
            committed,
            Err(CellStateError::Access(StateAccessError::Terminated))
        ));
    }
    let stored = committed_json_value(&cells, key, "cart").await?;
    ensure!(stored.is_none(), "a leaked commit wrote {stored:?}");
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
    let (handle, tables) = register(batch_async(open), 1, Duration::ZERO);
    let result = run(&tables, context(StageVote::Ready), |context| async move {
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

/// The first step of a mid-handler commit.
async fn apply<C: EventContext>(context: &C) -> Result<(), StateAccessError> {
    context
        .state(Registered::new(LifecycleAccess))?
        .holds()
        .apply()
        .await
}
