//! The lifecycle of batch objects across the calls of a run.
//!
//! The calls of a run share one slot for each object. The end of the run
//! flushes each used object once, a split aborts each one once, and a dropped
//! run drops each one. A call that leaves a used object at its limit makes
//! the run cut before its next call. An object without its own size counts
//! the calls of the run. A checkpoint in a call flushes each object that the
//! run used so far. A handle of one call fails `Terminated` once the call
//! returns.
//!
//! Each check runs for a Rust batch and for the batch of a language client.
//! A dropped run aborts a client object only when an access came after the
//! last checkpoint that flushed it.

use super::foreign::Erased;
use super::probe::{Script as Def, weight};
use super::subject::{Subject, Typed};
use super::{Call, Fault, Log, OBJECTS, PLAIN, ProbeError, commit, context, drain, paused};
use crate::batch::tables::Tables;
use crate::batch::{HoldError, abort, call, clear, end};
use crate::consumer::event_context::EventContext;
use crate::consumer::middleware::next_call;
use crate::consumer::middleware::run::RunIds;
use crate::error::ErrorCategory;
use crate::state::descriptor::Registered;
use crate::state::marker::RunList;
use crate::state::session::LifecycleAccess;
use crate::state::session::StageVote;
use crate::state::session::sealed::StateLifecycle;
use color_eyre::eyre::{Result, bail, ensure};
use quickcheck::{Arbitrary, Gen, QuickCheck, TestResult};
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

/// The objects that each call of a run uses and whether the call checkpoints,
/// the limit of each definition and whether its objects give their own size,
/// and how the run closes.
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
            limits: [(); OBJECTS].map(|()| {
                let limit = NonZeroUsize::new(usize::from(u8::arbitrary(g) % 6));
                (limit, bool::arbitrary(g))
            }),
            calls: (0..len)
                .map(|_| {
                    (
                        [(); OBJECTS].map(|()| bool::arbitrary(g)),
                        bool::arbitrary(g),
                    )
                })
                .collect(),
            close: *g
                .choose(&[Close::End, Close::Abort, Close::Drop])
                .unwrap_or(&Close::End),
        }
    }
}

/// Each object that a run used ends exactly once. Each checkpoint flushes it
/// once more after its first use. The end flushes it once and aborts nothing,
/// a split aborts it once, and a dropped run only drops it. After each call,
/// the run is at its limit exactly when the model says so. A handle that a
/// call keeps fails `Terminated` after the call returns and in the next call.
///
/// This property stays apart from `prop_batch_lifecycle`. A run step in that
/// generator needs its own oracle for the calls, the limit, and the handles
/// of earlier calls, so a fold removes only the test wrapper.
#[test]
fn prop_run_ends_each_object_once() {
    QuickCheck::new()
        .quickcheck((|script| paused(run::<Typed>(script))) as fn(Script) -> TestResult);
}

/// [`prop_run_ends_each_object_once`] through the batch of a language
/// client. An absent method gets no call. A dropped run aborts each object
/// with `abort` that an access touched after its last checkpoint, and no
/// other object.
#[test]
fn prop_foreign_run_ends_each_object_once() {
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
    let mut context = context(StageVote::Ready);
    context
        .state(Registered::new(LifecycleAccess))?
        .holds()
        .run_gate()
        .open_run(&RunIds::for_test());

    let mut leaked = None;
    for (index, &(used, checkpoint)) in script.calls.iter().enumerate() {
        if index > 0 {
            context = next_call(context).await;
        }
        if let Some(earlier) = leaked.take() {
            let access = S::refusal(&earlier, &handles, 0);
            ensure!(
                access == Some(HoldError::Terminated),
                "a handle of call {} gave {access:?} in call {index}",
                index - 1
            );
        }
        let (handles, kept) = (&handles, &mut leaked);
        let called = call(&tables, &(), context.clone(), |holding| async move {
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
        if let Some(kept) = &leaked {
            let access = S::refusal(kept, handles, 0);
            ensure!(
                access == Some(HoldError::Terminated),
                "a handle of call {index} gave {access:?} after it returned"
            );
        }

        let full = context
            .state(Registered::new(LifecycleAccess))?
            .holds()
            .run_gate()
            .at_limit();
        let model = reached(script, index + 1);
        ensure!(
            full == model,
            "call {index}: at limit {full}, model {model}"
        );
    }

    match script.close {
        Close::End => {
            let flushed = end::<_, _, _, (), ProbeError>(
                &tables,
                &(),
                Duration::ZERO,
                false,
                context,
                RunList::default(),
                (),
            )
            .await;
            let Ok(flushed) = flushed else {
                bail!("the end failed");
            };
            S::Tables::post_flush(flushed.into_parts().1).await;
        }
        Close::Abort => abort(&tables, &context).await,
        Close::Drop => clear(&tables, &context),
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

/// The calls that the log of object `id` of subject `S` holds after
/// `script`: none for an unused object. A used object is made, flushes once
/// for each checkpoint from its first use on, and then closes. A dropped run
/// of a subject whose drop aborts also aborts an object that an access
/// touched after its last checkpoint. The calls that subject `S` lacks are
/// left out.
fn expected<S: Subject>(script: &Script, id: usize) -> Vec<Call> {
    // An access marks a client object as owing its abort, and a checkpoint
    // flush clears the mark. A call's accesses come before its checkpoint.
    let owes = (script.calls.iter().rev())
        .take_while(|(_, checkpoint)| !checkpoint)
        .any(|(uses, _)| uses[id]);
    let close: &[Call] = match script.close {
        Close::End => &[Call::Flush, Call::PostFlush, Call::Dropped],
        Close::Abort => &[Call::Abort, Call::Dropped],
        Close::Drop if S::DROP_ABORTS && owes => &[Call::Abort, Call::Dropped],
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
