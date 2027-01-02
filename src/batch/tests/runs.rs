//! The lifecycle of batch objects across the calls of a run.
//!
//! The calls of a run share one slot for each definition. A `commit()` in a
//! call flushes the current object of each definition, and retires it. The
//! next access makes a fresh object. The end of the run flushes each current
//! object, and each object gets its `post_flush` once. A split aborts each
//! current object and drops each retired one. A dropped run drops each
//! object.
//!
//! A call that leaves a current object at its limit cuts the run before its
//! next call. A `max_messages` counts the calls since the make of the object.
//!
//! A handle of one call fails `Terminated` once the call returns.
//!
//! Each check runs for a Rust batch and for the batch of a language client.
//! A dropped run aborts the current client object, because the access that
//! made it came after the last `commit()`.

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
use futures::poll;
use quickcheck::{Arbitrary, Gen, QuickCheck, TestResult};
use std::array::from_fn;
use std::num::NonZeroUsize;
use std::pin::pin;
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

/// How a call of a run commits.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Commit {
    /// The call does not commit.
    No,
    /// The call commits.
    Yes,
    /// The call starts a commit, and returns while the commit waits for its
    /// serve. The commit then fails, and it changes no object.
    Left,
}

/// A script of one run. Each call names the definitions that it uses and
/// how it commits. Each definition has a `max_size` and a `max_messages`.
/// The script names how the run closes.
#[derive(Clone, Debug)]
struct Script {
    calls: Vec<([bool; OBJECTS], Commit)>,
    limits: [(Option<NonZeroUsize>, Option<NonZeroUsize>); OBJECTS],
    close: Close,
}

impl Arbitrary for Script {
    fn arbitrary(g: &mut Gen) -> Self {
        let len = usize::arbitrary(g) % 6 + 1;
        Self {
            limits: from_fn(|_| {
                let mut limit = || NonZeroUsize::new(usize::from(u8::arbitrary(g) % 6));
                (limit(), limit())
            }),
            calls: (0..len)
                .map(|_| {
                    let commits = [Commit::No, Commit::Yes, Commit::Left];
                    let commit = *g.choose(&commits).unwrap_or(&Commit::No);
                    (from_fn(|_| bool::arbitrary(g)), commit)
                })
                .collect(),
            close: *g
                .choose(&[Close::End, Close::Abort, Close::Drop])
                .unwrap_or(&Close::End),
        }
    }
}

/// Each object of a run ends exactly once, as the model says. A `commit()`
/// flushes the current object once and retires it. An object never flushes
/// twice, and a flushed object never aborts. In a run that ends, each object
/// flushes exactly once and then gets its `post_flush`. A split aborts only
/// the current objects, and drops the retired ones. A dropped run drops each
/// object.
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
/// client. An absent method gets no call. A dropped run aborts the current
/// object of each definition with `abort`, and no retired object.
#[test]
fn prop_erased_run_ends_each_object_once() {
    QuickCheck::new()
        .quickcheck((|script| paused(run::<Erased>(script))) as fn(Script) -> TestResult);
}

/// The run of `script` through subject `S`, against its model.
async fn run<S: Subject>(script: Script) -> Result<()> {
    let script = &script;
    let log = Log::default();
    let defs = script.limits.map(|(max_size, max_messages)| Def {
        max_size,
        max_messages,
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
    for (index, &(used, how)) in script.calls.iter().enumerate() {
        if index > 0 {
            next_call(&context).await;
        }
        let (earlier, mut stale) = (leaked.take(), None);
        let (handles, kept, during) = (&handles, &mut leaked, &mut stale);
        let called = run_call(&tables, &(), context.clone(), None, |holding| async move {
            *during = earlier.map(|earlier| S::refusal(&earlier, handles, 0));
            *kept = Some(holding.clone());
            for id in (0..OBJECTS).filter(|&id| used[id]) {
                S::hold(&holding, handles, id, index, Fault::default()).await?;
            }
            match how {
                Commit::No => {}
                Commit::Yes => commit(&holding)
                    .await
                    .map_err(|_| ProbeError(ErrorCategory::Terminal))?,
                Commit::Left => drop(poll!(pin!(commit(&holding)))),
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
            tables.post_flush(flushed.into_parts().1).await;
        }
        Close::Abort => abort_run(&tables, &context).await,
        Close::Drop => clear_run(&tables, &context),
    }
    drain(&log).await;

    for id in 0..OBJECTS {
        let (calls, expected) = (log.objects(id), expected::<S>(script, id));
        ensure!(
            calls == expected,
            "definition {id}: {calls:?}, model {expected:?}"
        );
    }
    Ok(())
}

/// The objects of definition `id` in `script`, in the order of their make.
/// Each holds the index of the call that made it, and whether a `commit()`
/// retired it. An access makes an object when the slot has none. A commit
/// retires the current object. The accesses of a call come before its commit.
fn objects(script: &Script, id: usize, ran: usize) -> Vec<(usize, bool)> {
    let mut objects: Vec<(usize, bool)> = Vec::new();
    for (index, (uses, how)) in script.calls[..ran].iter().enumerate() {
        let current = objects.last_mut().filter(|(_, retired)| !retired);
        let checkpoint = &(*how == Commit::Yes);
        match current {
            Some(object) if *checkpoint => object.1 = true,
            None if uses[id] => objects.push((index, *checkpoint)),
            _ => {}
        }
    }
    objects
}

/// Returns the calls on each object of definition `id` after `script`, in the
/// order of their make. A retired object flushed at its commit. At the close,
/// it gets its `post_flush` after an end, and drops after a split or a drop.
/// The current object flushes and gets its `post_flush` after an end, and
/// aborts after a split. A dropped run drops it, and also aborts it in a
/// subject whose drop aborts. The result omits calls that subject `S` lacks.
fn expected<S: Subject>(script: &Script, id: usize) -> Vec<Vec<Call>> {
    let objects = objects(script, id, script.calls.len());
    let calls = |retired| -> &[Call] {
        match (script.close, retired) {
            (Close::End, _) => &[Call::Made, Call::Flush, Call::PostFlush, Call::Dropped],
            (Close::Abort | Close::Drop, true) => &[Call::Made, Call::Flush, Call::Dropped],
            (Close::Abort, false) => &[Call::Made, Call::Abort, Call::Dropped],
            (Close::Drop, false) if S::DROP_ABORTS => &[Call::Made, Call::Abort, Call::Dropped],
            (Close::Drop, false) => &[Call::Made, Call::Dropped],
        }
    };
    let only = |calls: &[Call]| {
        calls
            .iter()
            .copied()
            .filter(|&call| S::has(id, call))
            .collect()
    };
    objects
        .into_iter()
        .map(|(_, retired)| only(calls(retired)))
        .collect()
}

/// Whether the run of `script` is at a limit after its first `ran` calls.
/// The run reaches it when a call leaves a current object at a limit, and
/// stays there. A `max_size` adds the [`weight`] of each record, and each call
/// holds the record of its index. A `max_messages` counts the calls since the
/// object's make.
fn reached(script: &Script, ran: usize) -> bool {
    let at = |limit: Option<NonZeroUsize>, load: usize| limit.is_some_and(|l| load >= l.get());
    (1..=ran).any(|ran| {
        (0..OBJECTS).any(|id| {
            let (max_size, max_messages) = script.limits[id];
            let Some(&(made, false)) = objects(script, id, ran).last() else {
                return false;
            };
            let used = (made..ran).filter(|&call| script.calls[call].0[id]);
            at(max_size, used.map(weight).sum()) || at(max_messages, ran - made)
        })
    })
}
