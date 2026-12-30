//! The attempt gate: which accesses it allows, and the keyed-state commit that
//! a handler makes in the middle of its call.

use super::erased::Erased;
use super::subject::{Subject, Typed};
use super::{
    Call, Context, Fault, Log, Make, OBJECTS, PLAIN, ProbeError, SCRIPTS, attempt, context,
    guarded, output, subscribe,
};
use crate::batch::{
    AttemptError, AttemptGate, BatchAccessError, BatchAsyncError, BatchSettings, Factory,
    FlushError, HoldingContext, PhaseFailure, batch_async, register,
};
use crate::consumer::event_context::EventContext;
use crate::consumer::middleware::next_attempt;
use crate::consumer::middleware::run::RunIds;
use crate::consumer::middleware::tests::test_support::{
    MockEventContext, RecordingSession, cart, committed_json_value, recording_session,
};
use crate::error::{ClassifyError, ErrorCategory};
use crate::state::access::StateAccessError;
use crate::state::descriptor::{CellStateError, Registered};
use crate::state::memory::MemoryCellStore;
use crate::state::registry::{CollectionDef, CollectionDefRegistry};
use crate::state::session::StageStatus;
use crate::state::{EventRef, StateKey};
use color_eyre::eyre::{Report, Result, bail, ensure, eyre};
use futures::future::join;
use quickcheck::QuickCheck;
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
        run.open_run(&RunIds::for_test());

        let (mut spent, mut longest) = (Duration::ZERO, Duration::ZERO);
        for (index, call) in calls.into_iter().enumerate() {
            let admits = index == 0 || spent + longest < half;
            ensure!(
                run.admission_budget().is_zero() != admits,
                "call {index}: admits differs"
            );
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

/// A send can arrive after a collection asks to flush a timer. The collection
/// must leave both for the whole commit or the end of the attempt.
#[tokio::test]
async fn a_collection_commit_leaves_work_held_when_a_send_arrives_before_service() -> Result<()> {
    use crate::batch::{CommitKind, Record};
    use crate::decision::limits::TRANSACTION;
    use crate::record::RecordId;
    use crate::state::session::SessionGate;
    use crate::timers::TimerChange;
    use futures::{FutureExt, poll};
    use std::pin::pin;

    let (gate, scope) = AttemptGate::with_scope();
    let _call = gate.start_call(&(), Uuid::nil()).await;
    let view = gate.attempt_view(scope);
    view.held_work(|work| work.hold_timer(TimerChange::clear))?;
    let access = view.lock_accesses().await;
    let session = SessionGate::new();
    let permit = session.lock().await;
    let mut commit = pin!(view.flush(access, &permit, CommitKind::Collection));
    ensure!(poll!(&mut commit).is_pending());

    let send = Record::new("out".into(), "key", None, RecordId::fresh());
    let bytes = send.bytes("source");
    view.held_work(|work| work.push(send, Some((TRANSACTION.into(), bytes))))??;
    ensure!(
        gate.serve_view().asked().now_or_never().is_none(),
        "the collection took the timer and send"
    );
    ensure!(matches!(
        commit.now_or_never(),
        Some(Err(StateAccessError::Flush(FlushError::Batch {
            category: ErrorCategory::Transient,
            ..
        })))
    ));
    ensure!(view.held_work(|work| !work.is_empty())?);
    Ok(())
}

/// The abort and the end of the handler can run on different workers.
/// Only a stage rejection that wins the gate before the return is permanent.
#[tokio::test]
async fn an_abort_after_the_call_returns_cannot_skip_the_message() -> Result<()> {
    use crate::batch::unpublished;
    use ErrorCategory::{Permanent, Terminal, Transient};

    for (before_return, cause, expected) in [
        (true, Permanent, Permanent),
        (false, Permanent, Transient),
        (false, Terminal, Terminal),
    ] {
        let (gate, scope) = AttemptGate::with_scope();
        let live = gate.start_call(&(), Uuid::nil()).await;
        let abort = || gate.attempt_view(scope).abort_commit(cause, None);
        if before_return {
            abort();
            drop(live);
        } else {
            drop(live);
            abort();
        }
        let failed = gate.serve_view().left(Some(Transient), None);
        ensure!(
            failed == Some(unpublished(expected, None)),
            "abort with {cause:?} gave {failed:?}, expected {expected:?}"
        );
    }
    Ok(())
}
