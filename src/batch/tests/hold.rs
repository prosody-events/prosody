//! The hold gate: which accesses it allows, and the commit that a handler
//! asks for in the middle of its call.

use super::{Call, Log, ProbeError, Steps, context, subscribe};
use crate::batch::{ApplyError, AttemptError, HoldError, PhaseFailure, run};
use crate::consumer::event_context::EventContext;
use crate::error::ErrorCategory;
use crate::state::access::StateAccessError;
use crate::state::descriptor::Registered;
use crate::state::session::sealed::StateLifecycle;
use crate::state::session::{LifecycleAccess, StageVote};
use color_eyre::eyre::{Result, bail, ensure};
use futures::poll;
use std::pin::pin;
use tokio::task::yield_now;

/// An object without a prepare, and an object with one.
const STEPS: [Steps; 3] = [
    Steps {
        prepares: false,
        prepare: None,
        flush: None,
    },
    Steps {
        prepares: true,
        prepare: None,
        flush: None,
    },
    Steps {
        prepares: false,
        prepare: None,
        flush: None,
    },
];

/// A mid-handler commit runs both phases on the objects used so far, before
/// it writes. The objects stay, so the end of the attempt flushes them again.
#[tokio::test]
async fn commit_flushes_the_used_objects_first() -> Result<()> {
    let log = Log::default();
    let ((a, b, _), tables) = subscribe(STEPS, &log, 1);
    let view = &log;
    let result = run(&tables, context(StageVote::Ready), |context| async move {
        drop(context.batch(&a)?);
        drop(context.batch(&b)?);
        let applied = commit(&context).await;
        Ok::<_, HoldError>((applied, view.entries()))
    })
    .await;

    let Ok(flushed) = result else {
        bail!("the attempt failed");
    };
    let (applied, during) = flushed.into_parts().0;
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

/// A commit fails `Busy` while a guard is alive, and writes nothing. A second
/// access fails `Busy` too.
#[tokio::test]
async fn live_guard_fails_busy() -> Result<()> {
    let log = Log::default();
    let ((a, ..), tables) = subscribe(STEPS, &log, 1);
    let result = run(&tables, context(StageVote::Ready), |context| async move {
        let guard = context.batch(&a)?;
        let second = context.batch(&a).map(drop);
        let applied = commit(&context).await;
        drop(guard);
        Ok::<_, HoldError>((second, applied))
    })
    .await;

    let Ok(flushed) = result else {
        bail!("the attempt failed");
    };
    let (second, applied) = flushed.into_parts().0;
    ensure!(second == Err(HoldError::Busy));
    ensure!(matches!(
        applied,
        Err(StateAccessError::Apply(ApplyError::Busy { .. }))
    ));
    ensure!(log.calls(0) == [Call::Made, Call::Flush, Call::Dropped]);
    Ok(())
}

/// A guard that is alive when the handler returns fails the attempt
/// `Transient`, and every object aborts.
#[tokio::test]
async fn guard_alive_at_return_fails_the_attempt() -> Result<()> {
    let log = Log::default();
    let ((a, b, _), tables) = subscribe(STEPS, &log, 1);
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

    ensure!(matches!(
        result,
        Err(AttemptError::Phase {
            failure: PhaseFailure::Lent { .. },
            ..
        })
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
    let ((a, ..), tables) = subscribe(STEPS, &log, 1);
    let ((foreign, ..), _) = subscribe(STEPS, &log, 1);
    let outer = context(StageVote::Ready);
    let inside = run(&tables, outer.clone(), |context| async move {
        Ok::<_, ProbeError>(context.batch(&foreign).map(drop))
    })
    .await;
    let Ok(inside) = inside else {
        bail!("the attempt failed");
    };
    ensure!(inside.into_parts().0 == Err(HoldError::Unregistered));
    ensure!(outer.batch(&a).map(drop) == Err(HoldError::Terminated));

    let bare = context(StageVote::Ready);
    let unarmed = run(&(), bare, |context| async move {
        Ok::<_, ProbeError>(context.batch(&a).map(drop))
    })
    .await;
    let Ok(unarmed) = unarmed else {
        bail!("the attempt failed");
    };
    ensure!(unarmed.into_parts().0 == Err(HoldError::Unregistered));
    ensure!(log.entries().is_empty());
    Ok(())
}

/// A failed flush during a commit fails the commit with the flush's
/// category.
#[tokio::test]
async fn failed_commit_keeps_the_category() -> Result<()> {
    let log = Log::default();
    let mut steps = STEPS;
    steps[0].flush = Some(ErrorCategory::Permanent);
    let ((a, ..), tables) = subscribe(steps, &log, 1);
    let result = run(&tables, context(StageVote::Ready), |context| async move {
        drop(context.batch(&a)?);
        Ok::<_, HoldError>(commit(&context).await)
    })
    .await;
    let Err(AttemptError::Phase { output, failure }) = result else {
        bail!("the attempt did not fail");
    };
    ensure!(matches!(
        output,
        Err(StateAccessError::Apply(ApplyError::Batch {
            category: ErrorCategory::Permanent,
            ..
        }))
    ));
    ensure!(matches!(failure, PhaseFailure::Batch(_)));
    Ok(())
}

/// A commit whose future drops during its serve leaves no answer behind. The
/// next commit runs the phases again and gets its own answer.
#[tokio::test]
async fn cancelled_commit_leaves_no_answer() -> Result<()> {
    let log = Log::default();
    let ((a, ..), tables) = subscribe(STEPS, &log, 1);
    let view = &log;
    let result = run(&tables, context(StageVote::Ready), |context| async move {
        drop(context.batch(&a)?);
        {
            let mut first = pin!(commit(&context));
            while view.calls(0) != [Call::Made, Call::Flush] {
                if poll!(first.as_mut()).is_ready() {
                    return Ok(Err(StateAccessError::Terminated));
                }
                yield_now().await;
            }
        }
        let second = commit(&context).await;
        Ok::<_, HoldError>(second.map(|()| view.calls(0)))
    })
    .await;

    let Ok(flushed) = result else {
        bail!("the attempt failed");
    };
    let during = flushed.into_parts().0?;
    ensure!(
        during == [Call::Made, Call::Flush, Call::Flush],
        "the commits ran {during:?}"
    );
    Ok(())
}

/// The first step of a mid-handler commit.
async fn commit<C: EventContext>(context: &C) -> Result<(), StateAccessError> {
    context
        .state(Registered::new(LifecycleAccess))?
        .holds()
        .apply()
        .await
}
