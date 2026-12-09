//! The lifecycle of batch objects across the calls of a run.
//!
//! The calls of a run share one slot for each object. The end of the run
//! flushes each used object once. A split aborts each one once. A dropped run
//! drops each one.
//!
//! A call that leaves an object with work at its limit cuts the run before its
//! next call. An object without its own size counts the calls of the run.
//!
//! A `commit()` in a call flushes each object that the run used so far. A
//! handle of one call fails `Terminated` once the call returns.
//!
//! Each check runs for a Rust batch and for the batch of a language client.
//! A dropped run aborts a client object only when an access came after the
//! last `commit()` that flushed it.

use super::erased::Erased;
use super::probe::{Script as Def, weight};
use super::subject::{Subject, Typed};
use super::{Call, Fault, Log, OBJECTS, PLAIN, ProbeError, commit, context, drain, paused};
use crate::batch::tables::Tables;
use crate::batch::{BatchAccessError, abort_run, clear_run, end_run, run_call};
use crate::consumer::event_context::EventContext;
use crate::consumer::middleware::next_call;
use crate::consumer::middleware::run::RunIds;
use crate::error::ErrorCategory;
use crate::state::descriptor::Registered;
use crate::state::marker::LaterIds;
use crate::state::session::LifecycleAccess;
use crate::state::session::StageStatus;
use crate::state::session::sealed::StateLifecycle;
use color_eyre::eyre::{Result, bail, ensure};
use quickcheck::{Arbitrary, Gen, QuickCheck, TestResult};
use std::array::from_fn;
use std::iter::repeat_n;
use std::num::NonZeroUsize;
use std::time::Duration;

/// How a run of calls closes.
#[derive(Clone, Copy, Debug)]
enum Close {
    /// The run ends, and its objects flush.
    End,
    /// The run splits, and its objects abort.
    Abort,
    /// The future of the run drops.
    Drop,
}

/// A script of one run. Each call names the objects that it uses and whether it
/// commits. Each definition has a limit and a flag for its own size. The
/// script names how the run closes.
#[derive(Clone, Debug)]
struct Script {
    calls: Vec<([bool; OBJECTS], bool)>,
    limits: [(Option<NonZeroUsize>, bool); OBJECTS],
    close: Close,
}

impl Arbitrary for Script {
    fn arbitrary(g: &mut Gen) -> Self {
        let len = usize::arbitrary(g) % 6 + 1;
        Self {
            limits: from_fn(|_| {
                let limit = NonZeroUsize::new(usize::from(u8::arbitrary(g) % 6));
                (limit, bool::arbitrary(g))
            }),
            calls: (0..len)
                .map(|_| (from_fn(|_| bool::arbitrary(g)), bool::arbitrary(g)))
                .collect(),
            close: *g
                .choose(&[Close::End, Close::Abort, Close::Drop])
                .unwrap_or(&Close::End),
        }
    }
}

/// Each object that a run used ends exactly once. Each `commit()` flushes it
/// once more after its first use. The end flushes it once and aborts nothing.
/// A split aborts it once. A dropped run only drops it.
///
/// After each call, the run is at its limit exactly when the model says so. A
/// handle that a call keeps fails `Terminated` after the call returns and in
/// the next call.
///
/// Do not fold this into `prop_batch_lifecycle`: that generator has no oracle
/// for run limits.
#[test]
fn prop_run_ends_each_object_once() {
    QuickCheck::new()
        .quickcheck((|script| paused(run::<Typed>(script))) as fn(Script) -> TestResult);
}

/// [`prop_run_ends_each_object_once`] through the batch of a language
/// client. An absent method gets no call. A dropped run aborts each object
/// with `abort` that an access touched after its last `commit()`, and no
/// other object.
#[test]
fn prop_erased_run_ends_each_object_once() {
    QuickCheck::new()
        .quickcheck((|script| paused(run::<Erased>(script))) as fn(Script) -> TestResult);
}

/// The run of `script` through subject `S`, against its model.
async fn run<S: Subject>(script: Script) -> Result<()> {
    let script = &script;
    let log = Log::default();
    let defs = script.limits.map(|(limit, sized)| Def {
        limit,
        sized,
        ..PLAIN
    });
    let (handles, tables) = S::subscribe(defs, &log)?;
    let context = context(StageStatus::Ready);
    context
        .state(Registered::new(LifecycleAccess))?
        .attempt_view()
        .run_view()
        .open_run(&RunIds::for_test());

    let mut leaked = None;
    for (index, &(used, checkpoint)) in script.calls.iter().enumerate() {
        if index > 0 {
            next_call(&context).await;
        }
        let (earlier, mut stale) = (leaked.take(), None);
        let (handles, kept, during) = (&handles, &mut leaked, &mut stale);
        let called = run_call(&tables, &(), context.clone(), |holding| async move {
            *during = earlier.map(|earlier| S::refusal(&earlier, handles, 0));
            *kept = Some(holding.clone());
            for id in (0..OBJECTS).filter(|&id| used[id]) {
                S::hold(&holding, handles, id, index, Fault::default()).await?;
            }
            if checkpoint {
                commit(&holding)
                    .await
                    .map_err(|_| ProbeError(ErrorCategory::Terminal))?;
            }
            Ok::<_, ProbeError>(())
        })
        .await;
        ensure!(called.is_ok(), "call {index} failed");
        if let Some(access) = stale {
            ensure!(
                access == Some(BatchAccessError::Terminated),
                "a handle of call {} gave {access:?} in call {index}",
                index - 1
            );
        }
        if let Some(kept) = &leaked {
            let access = S::refusal(kept, handles, 0);
            ensure!(
                access == Some(BatchAccessError::Terminated),
                "a handle of call {index} gave {access:?} after it returned"
            );
        }

        let full = context
            .state(Registered::new(LifecycleAccess))?
            .attempt_view()
            .run_view()
            .at_limit();
        let model = reached(script, index + 1);
        ensure!(
            full == model,
            "call {index}: at limit {full}, model {model}"
        );
    }

    match script.close {
        Close::End => {
            let flushed = end_run::<_, _, _, (), ProbeError>(
                &tables,
                &(),
                Duration::ZERO,
                false,
                context,
                LaterIds::default(),
                (),
            )
            .await;
            let Ok(flushed) = flushed else {
                bail!("the end failed");
            };
            S::Tables::post_flush(flushed.into_parts().1).await;
        }
        Close::Abort => abort_run(&tables, &context).await,
        Close::Drop => clear_run(&tables, &context),
    }
    drain(&log).await;

    for id in 0..OBJECTS {
        let (calls, expected) = (log.calls(id), expected::<S>(script, id));
        ensure!(
            calls == expected,
            "object {id}: {calls:?}, model {expected:?}"
        );
    }
    Ok(())
}

/// Returns the calls that the log of object `id` must show after `script`. An
/// unused object shows none. A used object is made, flushes once for each
/// `commit()` from its first use on, and then closes. A dropped run of a
/// subject whose drop aborts also aborts an object that an access touched
/// after its last `commit()`. The result omits calls that subject `S` lacks.
fn expected<S: Subject>(script: &Script, id: usize) -> Vec<Call> {
    // An access marks a client object as needing an abort. A commit flush
    // clears the mark. The accesses of a call come before its commit.
    let unflushed = (script.calls.iter().rev())
        .take_while(|(_, checkpoint)| !checkpoint)
        .any(|(uses, _)| uses[id]);
    let close: &[Call] = match script.close {
        Close::End => &[Call::Flush, Call::PostFlush, Call::Dropped],
        Close::Abort => &[Call::Abort, Call::Dropped],
        Close::Drop if S::DROP_ABORTS && unflushed => &[Call::Abort, Call::Dropped],
        Close::Drop => &[Call::Dropped],
    };
    let Some(first) = script.calls.iter().position(|(uses, _)| uses[id]) else {
        return Vec::new();
    };
    let checkpoints = script.calls[first..]
        .iter()
        .filter(|(_, checkpoint)| *checkpoint);
    let made = [Call::Made].into_iter();
    let flushes = repeat_n(Call::Flush, checkpoints.count());
    let calls = made.chain(flushes).chain(close.iter().copied());
    calls.filter(|&call| S::has(id, call)).collect()
}

/// Whether an object that the first `ran` calls of `script` used is at its
/// limit. An object with its own size adds the [`weight`] of each record,
/// and each call holds the record of its index. An object without its own
/// size counts the calls of the run.
fn reached(script: &Script, ran: usize) -> bool {
    (0..OBJECTS).any(|id| {
        let (limit, sized) = script.limits[id];
        let mut used = (0..ran).filter(|&call| script.calls[call].0[id]).peekable();
        let size = match (used.peek(), sized) {
            (None, _) => return false,
            (Some(_), true) => used.map(weight).sum(),
            (Some(_), false) => ran,
        };
        limit.is_some_and(|limit| size >= limit.get())
    })
}
