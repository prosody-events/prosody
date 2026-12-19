//! The attempt gate: which accesses it allows, and the keyed-state commit that
//! a handler makes in the middle of its call.

use super::erased::Erased;
use super::subject::{Subject, Typed};
use super::{
    Call, Context, Fault, Log, Make, OBJECTS, PLAIN, ProbeError, SCRIPTS, attempt, context,
    guarded, output, paused, subscribe,
};
use crate::batch::{
    AttemptError, AttemptGate, BatchAccessError, BatchAsyncError, BatchSettings, EarlierCalls,
    Factory, FlushError, HoldingContext, PhaseFailure, RunView, batch_async, discard_call,
    register, run_call, with_run_view,
};
use crate::consumer::event_context::EventContext;
use crate::consumer::middleware::tests::test_support::{
    MockEventContext, RecordingSession, cart, committed_json_value, recording_session,
};
use crate::consumer::middleware::{next_attempt, next_call};
use crate::error::{ClassifyError, ErrorCategory};
use crate::state::access::StateAccessError;
use crate::state::descriptor::{CellStateError, Registered};
use crate::state::marker::LaterIds;
use crate::state::memory::MemoryCellStore;
use crate::state::registry::{CollectionDef, CollectionDefRegistry};
use crate::state::session::sealed::{MessageMarker, StateLifecycle};
use crate::state::session::{LifecycleAccess, StageStatus};
use crate::state::tests::support::UnavailableState;
use crate::state::{EventRef, StateKey};
use color_eyre::eyre::{Report, Result, bail, ensure, eyre};
use futures::future::join;
use quickcheck::{QuickCheck, TestResult};
use serde_json::{Value, json};
use std::future::ready;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use tokio::sync::oneshot;
use tokio::time::sleep;
use uuid::Uuid;

/// A keyed-state `commit()` flushes its batch work before its write, and
/// holds the session gate from its flush to its write. A change that waits
/// for the gate during the flush gets it only after the write. The commit
/// therefore never writes a change whose batch work did not flush.
#[tokio::test(start_paused = true)]
async fn commit_writes_no_change_after_its_flush() -> Result<()> {
    let log = Log::default();
    let ((a, ..), tables) = subscribe(SCRIPTS, &log)?;
    let (context, cells, key) = cart_context()?;
    let (view, stored) = (&log, &cells);
    let result = guarded(attempt(&tables, context, |context| async move {
        let cart = context.state(Registered::new(cart()))?;
        let later = async {
            view.called(0, Call::Flush).await;
            let early = committed_json_value(stored, key.clone(), "cart").await?;
            cart.set(json!(2_u8)).await?;
            Ok::<_, Report>(early)
        };
        let first = async {
            context.batch(&a, |_| ())?;
            cart.set(json!(1_u8)).await?;
            cart.commit().await?;
            Ok::<_, Report>(())
        };
        let (early, first) = join(later, first).await;
        first?;
        Ok::<_, Report>((early?, committed_json_value(stored, key, "cart").await?))
    }))
    .await?;

    let (early, written) = output(result)?;
    ensure!(
        early.is_none(),
        "the commit wrote {early:?} before its flush"
    );
    ensure!(written == Some(json!(1_u8)), "the commit wrote {written:?}");
    Ok(())
}

/// A commit takes the access locks of the attempt before the session gate.
/// An async access whose closure writes keyed state, and a collection commit
/// beside it, therefore both end. The commit flushes the work of that access,
/// and writes its change.
///
/// A commit that takes the session gate first waits for the access, which
/// waits for the gate. The hang guard then fires.
#[tokio::test(start_paused = true)]
async fn a_commit_waits_for_an_access_that_writes_state() -> Result<()> {
    let log = Log::default();
    let ((.., c), tables) = subscribe(SCRIPTS, &log)?;
    let (context, cells, key) = cart_context()?;
    let result = guarded(attempt(&tables, context, |context| async move {
        let cart = context.state(Registered::new(cart()))?;
        let access = context.batch_async(&c, async |probe| {
            sleep(Duration::from_millis(10)).await;
            probe.hold(0, Fault::default());
            cart.set(json!(1_u8)).await
        });
        let (accessed, committed) = join(access, cart.commit()).await;
        accessed??;
        committed?;
        committed_json_value(&cells, key, "cart").await
    }))
    .await?;

    let written = output(result)?;
    ensure!(written == Some(json!(1_u8)), "the commit wrote {written:?}");
    let ran = log.calls(2);
    ensure!(
        ran.starts_with(&[Call::Made, Call::Flush]),
        "the object ran {ran:?}"
    );
    Ok(())
}

/// An access after the handler call has returned fails `Terminated`, also
/// after a reset opens a later attempt that no call started yet. An access
/// with the handle of another subscription, or on a context whose leaf has
/// no batch tables, fails `Unregistered`. No refused access makes an object.
#[tokio::test(start_paused = true)]
async fn accesses_outside_the_attempt_fail() -> Result<()> {
    guarded(outside::<Typed>()).await?
}

/// [`accesses_outside_the_attempt_fail`] through the batch of a language
/// client.
#[tokio::test(start_paused = true)]
async fn erased_accesses_outside_the_attempt_fail() -> Result<()> {
    guarded(outside::<Erased>()).await?
}

/// A handler call that returns during the serve of a commit ends at once, and
/// then the serve ends. While the serve flush still runs, the waiting commit
/// fails `Terminated`. A batch use and a keyed-state write through the
/// handles of the call also fail `Terminated`.
///
/// Red-proven by two changes. Without the `drop(live)` in `serve`, the commit
/// waits for the held flush, and the hang guard fires. Without the wake in the
/// drop of `LiveCall`, the commit never wakes, and the hang guard fires.
#[tokio::test(start_paused = true)]
async fn a_return_during_a_serve_ends_the_call_at_once() -> Result<()> {
    let log = Log::default();
    let ((a, ..), tables) = subscribe(SCRIPTS, &log)?;
    let (context, ..) = cart_context()?;
    let (kept_tx, kept_rx) = oneshot::channel();
    let (view, a, outer) = (&log, &a, context.clone());
    let late = Fault {
        late: true,
        ..Fault::default()
    };
    let handler = attempt(&tables, context, |holding| async move {
        holding.batch(a, |probe| probe.hold(0, late))?;
        let cart = holding.state(Registered::new(cart()))?;
        cart.set(json!(1_u8)).await?;
        let kept = (holding, cart);
        kept_tx.send(kept).map_err(|_| eyre!("the check dropped"))?;
        view.called(0, Call::Flush).await;
        Ok::<_, Report>(())
    });
    let check = async {
        let (kept, cart) = kept_rx.await?;
        let committed = cart.commit().await.map(drop);
        ensure!(
            matches!(
                committed,
                Err(CellStateError::Access(StateAccessError::Terminated))
            ),
            "the commit gave {committed:?}"
        );
        let used = kept.batch(a, |_| ());
        ensure!(
            used == Err(BatchAccessError::Terminated),
            "the batch use gave {used:?}"
        );
        let set = cart.set(json!(2_u8)).await.map(drop);
        ensure!(
            matches!(
                set,
                Err(CellStateError::Access(StateAccessError::Terminated))
            ),
            "the set gave {set:?}"
        );
        outer.cancel();
        Ok::<_, Report>(())
    };
    let (result, checked) = guarded(join(handler, check)).await?;
    checked?;
    output(result)
}

/// A failed flush during a commit fails the commit with the flush's
/// category, and the attempt with it. The commit writes nothing, and the
/// object then aborts.
#[tokio::test(start_paused = true)]
async fn failed_commit_keeps_the_category() -> Result<()> {
    let log = Log::default();
    let ((a, ..), tables) = subscribe(SCRIPTS, &log)?;
    let (context, cells, key) = cart_context()?;
    let result = guarded(attempt(&tables, context, |context| async move {
        let fault = Fault {
            flush: Some(ErrorCategory::Permanent),
            ..Fault::default()
        };
        context.batch(&a, |probe| probe.hold(0, fault))?;
        let cart = context.state(Registered::new(cart()))?;
        cart.set(json!(1_u8)).await?;
        Ok::<_, Report>(cart.commit().await.map(drop))
    }))
    .await?;

    let Err(AttemptError::Phase { output, failure }) = result else {
        bail!("the attempt did not fail in a phase");
    };
    ensure!(failure.classify_error() == ErrorCategory::Permanent);
    ensure!(matches!(
        output,
        Err(CellStateError::Access(StateAccessError::Flush(
            FlushError::Batch {
                category: ErrorCategory::Permanent,
                ..
            }
        )))
    ));
    ensure!(matches!(failure, PhaseFailure::Batch(_)));
    ensure!(log.calls(0).ends_with(&[Call::Abort, Call::Dropped]));
    let stored = committed_json_value(&cells, key, "cart").await?;
    ensure!(stored.is_none(), "a failed commit wrote {stored:?}");
    Ok(())
}

/// An async factory makes the object at the first access that succeeds. A
/// failed make keeps its category, and a later access gets the same object.
#[tokio::test(start_paused = true)]
async fn async_factory_makes_once() -> Result<()> {
    let log = Log::default();
    let make = Make::new(0, PLAIN, &log);
    let failed = AtomicBool::new(false);
    let factory = move || {
        ready(if failed.swap(true, Ordering::Relaxed) {
            Ok(make.make())
        } else {
            Err(ProbeError(ErrorCategory::Transient))
        })
    };
    let (handle, tables, _mergers) =
        register(batch_async(factory), BatchSettings::without_groups(1))?;
    let result = guarded(attempt(
        &tables,
        context(StageStatus::Ready),
        |context| async move {
            let first = context.batch_async(&handle, async |_| ()).await;
            let second = context.batch_async(&handle, async |_| ()).await;
            let third = context.batch_async(&handle, async |_| ()).await;
            Ok::<_, BatchAccessError>((first, second.is_ok() && third.is_ok()))
        },
    ))
    .await?;

    let (first, later) = output(result)?;
    let Err(error @ BatchAsyncError::Make(_)) = first else {
        bail!("the first make did not fail in the factory");
    };
    ensure!(error.classify_error() == ErrorCategory::Transient);
    ensure!(later, "a later access failed");
    ensure!(log.calls(0) == [Call::Made, Call::Flush, Call::Dropped]);
    Ok(())
}

/// The calls of a run keep half of the handler timeout for the end. The first
/// call gets the whole timeout. A later call starts only if the time spent
/// plus the longest call so far stays under half the timeout. It then gets the
/// time left of that half.
///
/// Do not fold this into `prop_merger_isolation`: the timeout of a run does
/// not depend on mergers.
#[test]
fn prop_run_budget_keeps_half_for_the_end() {
    fn property(timeout: u16, calls: Vec<u16>) -> Result<bool> {
        let timeout = Duration::from_millis(u64::from(timeout) + 1);
        let half = timeout / 2;
        let gate = AttemptGate::default();
        let run = gate.run_view();
        run.open_run();

        let (mut spent, mut longest) = (Duration::ZERO, Duration::ZERO);
        for (index, call) in calls.into_iter().enumerate() {
            let admits = index == 0 || spent + longest < half;
            ensure!(run.admits_call() == admits, "call {index}: admits differs");
            if !admits {
                break;
            }
            let allowance = run.call_allowance(timeout);
            let expected = if index == 0 {
                timeout
            } else {
                half.saturating_sub(spent)
            };
            ensure!(
                allowance == expected && allowance > Duration::ZERO,
                "call {index}: allowance {allowance:?}, model {expected:?}"
            );
            let elapsed = Duration::from_millis(u64::from(call)).min(allowance);
            run.record_call(elapsed);
            spent += elapsed;
            longest = longest.max(elapsed);
        }
        ensure!(run.end_allowance(timeout) == timeout.saturating_sub(spent));
        Ok(true)
    }
    QuickCheck::new().quickcheck(property as fn(u16, Vec<u16>) -> Result<bool>);
}

/// The stage and each whole checkpoint of a run name one dedup id for each
/// call that returned `Ok`, in offset order, and the gate holds exactly those
/// ids. A failed call k, for k of 2 or more, ends the run: the leaf discards
/// it, and the end names calls 1 to k − 1. A checkpoint in call k names calls
/// 1 to k − 1, never the running call.
#[test]
fn prop_run_evidence_names_the_calls_that_ran() {
    let property = |calls| paused(evidence(calls));
    QuickCheck::new().quickcheck(property as fn(Vec<(bool, bool)>) -> TestResult);
}

/// Runs one run whose call k checkpoints and fails as `calls[k]` says, and
/// checks the ids that each checkpoint and the end name.
async fn evidence(calls: Vec<(bool, bool)>) -> Result<()> {
    let ids: Vec<_> = (0..=calls.len() as u128).map(Uuid::from_u128).collect();
    let context = context(StageStatus::Ready);
    with_run_view(&context, |run: RunView<'_>| {
        run.open_run();
    });
    let holds = |index: usize| with_run_view(&context, |run| run.holds(ids[index]));

    let mut ran = 0;
    for (index, &(checkpoint, fails)) in calls.iter().enumerate() {
        if index > 0 {
            next_call(&context).await;
        }
        let id = ids[index];
        let called = run_call(&(), &(), context.clone(), id, |holding| async move {
            let named = if checkpoint {
                let named = earlier(&holding).await;
                Some(named.map_err(|_| ProbeError(ErrorCategory::Terminal))?)
            } else {
                None
            };
            if fails {
                return Err(ProbeError(ErrorCategory::Transient));
            }
            Ok(named)
        })
        .await;
        ensure!(
            holds(index) == Some(called.is_ok()),
            "the gate holds the id of call {index} only when the call returned"
        );
        let Ok(flushed) = called else {
            if index > 0 {
                ensure!(discard_call(&context).await.is_some(), "call {index} stays");
            }
            break;
        };
        if let Some(named) = flushed.into_parts().0 {
            let model = (index > 0).then(|| (ids[0], &ids[1..index]));
            let named = named.as_ref().map(|(head, later)| (head, later.ids()));
            let same = match (named, model) {
                (None, None) => true,
                (Some((head, later)), Some((id, ids))) => {
                    *head == MessageMarker::new(id) && later.eq(ids.iter().copied())
                }
                _ => false,
            };
            ensure!(same, "the checkpoint of call {index} named other calls");
        }
        ran += 1;
    }

    if ran > 0 {
        let session = context.state(Registered::new(LifecycleAccess))?;
        let later = session.attempt_view().run_view().later();
        let model = ids.get(1..ran).unwrap_or_default();
        ensure!(
            later.ids().eq(model.iter().copied()),
            "the end of {ran} calls named other calls"
        );
    }
    Ok(())
}

/// Flushes the running call of `context` as a whole checkpoint does, and
/// returns the ids of the earlier calls that the checkpoint names.
async fn earlier<C>(context: &C) -> Result<Option<(MessageMarker, LaterIds)>, StateAccessError>
where
    C: EventContext<State = UnavailableState<Value>>,
{
    let session = context.state(Registered::new(LifecycleAccess))?;
    let access = session.attempt_view().lock_accesses().await;
    let permit = session.gate().lock().await;
    let emptied = session.attempt_view().flush(access, &permit).await?;
    Ok(emptied.returned.as_ref().map(EarlierCalls::evidence))
}

/// Checks [`accesses_outside_the_attempt_fail`] for subject `S`, through the
/// sync definition 0 and the async definition 2.
async fn outside<S: Subject>() -> Result<()> {
    let log = Log::default();
    let (handles, tables) = S::subscribe([PLAIN; OBJECTS], &log)?;
    let (other, _) = S::subscribe([PLAIN; OBJECTS], &log)?;
    let refused = |context: &HoldingContext<Context, ()>, handles: &S::Handles| {
        [0, 2].map(|id| S::refusal(context, handles, id))
    };
    let (handles, other) = (&handles, &other);
    let unregistered = [Some(BatchAccessError::Unregistered); 2];

    let bare = attempt(&(), context(StageStatus::Ready), |holding| async move {
        Ok::<_, ProbeError>(refused(&holding, handles))
    });
    let bare = output(bare.await)?;
    ensure!(bare == unregistered, "the bare accesses gave {bare:?}");

    let outer = context(StageStatus::Ready);
    let inside = attempt(&tables, outer.clone(), |holding| async move {
        let inside = refused(&holding, other);
        Ok::<_, ProbeError>((holding, inside))
    });
    let (kept, inside) = output(inside.await)?;
    ensure!(inside == unregistered, "the accesses gave {inside:?}");
    let late = refused(&kept, handles);
    let terminated = [Some(BatchAccessError::Terminated); 2];
    ensure!(late == terminated, "the late accesses gave {late:?}");
    drop(next_attempt(outer).await);
    let stale = refused(&kept, handles);
    ensure!(stale == terminated, "the stale accesses gave {stale:?}");
    ensure!(log.entries().is_empty(), "an access made an object");
    Ok(())
}

/// Returns a context over a real session with the `cart` collection, the cell
/// store of that session, and its state key.
fn cart_context() -> Result<(
    MockEventContext<Value, RecordingSession>,
    MemoryCellStore,
    StateKey,
)> {
    let mut registry = CollectionDefRegistry::default();
    registry.register(&cart(), CollectionDef::new(None))?;
    let key = StateKey::new(Uuid::new_v4(), Arc::from("user-1"));
    let event = EventRef::Message {
        dedup_id: Uuid::new_v4(),
    };
    let (session, cells, _dirty, _recorded) = recording_session(registry, key.clone(), event);
    Ok((MockEventContext::new().with_session(session), cells, key))
}
