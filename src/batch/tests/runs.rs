//! The lifecycle of batch objects across the calls of a run.
//!
//! The calls of a run share one slot for each object. The end of the run
//! flushes each used object once, a split aborts each one once, and a dropped
//! run drops each one. A call that leaves a used object at its limit makes
//! the run cut before its next call. An object without its own size counts
//! the calls of the run. A handle of one call fails `Terminated` in the next
//! call.

use super::probe::{Script as Def, weight};
use super::{Call, Fault, Log, PLAIN, ProbeError, Tables, context, subscribe};
use crate::batch::{HoldError, Holding, Tables as _, abort, call, clear, end};
use crate::consumer::event_context::EventContext;
use crate::consumer::middleware::next_call;
use crate::error::ErrorCategory;
use crate::state::descriptor::Registered;
use crate::state::marker::RunList;
use crate::state::session::LifecycleAccess;
use crate::state::session::StageVote;
use crate::state::session::sealed::StateLifecycle;
use crate::test_util::TEST_RUNTIME;
use color_eyre::eyre::{Result, bail, ensure};
use quickcheck::{Arbitrary, Gen, QuickCheck};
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

/// The objects that each call of a run uses, the limit of each definition
/// and whether its objects give their own size, and how the run closes.
#[derive(Clone, Debug)]
struct Script {
    calls: Vec<[bool; 2]>,
    limits: [(Option<NonZeroUsize>, bool); 2],
    close: Close,
}

impl Arbitrary for Script {
    fn arbitrary(g: &mut Gen) -> Self {
        let len = usize::arbitrary(g) % 6 + 1;
        let mut limit = || {
            let limit = NonZeroUsize::new(usize::from(u8::arbitrary(g) % 6));
            (limit, bool::arbitrary(g))
        };
        Self {
            limits: [limit(), limit()],
            calls: (0..len)
                .map(|_| [bool::arbitrary(g), bool::arbitrary(g)])
                .collect(),
            close: *g
                .choose(&[Close::End, Close::Abort, Close::Drop])
                .unwrap_or(&Close::End),
        }
    }
}

/// Each object that a run used ends exactly once. The end flushes it once and
/// aborts nothing, a split aborts it once and flushes nothing, and a dropped
/// run only drops it. After each call, the run is at its limit exactly when
/// the model says so. A handle that a call keeps fails `Terminated` in the
/// next call.
///
/// This property stays apart from `prop_batch_lifecycle`. A run step in that
/// generator needs its own oracle for the calls, the limit, and the handles
/// of earlier calls, so a fold removes only the test wrapper.
#[test]
fn prop_run_ends_each_object_once() {
    fn property(script: Script) -> Result<bool> {
        TEST_RUNTIME.block_on(run(script))?;
        Ok(true)
    }
    QuickCheck::new().quickcheck(property as fn(Script) -> Result<bool>);
}

async fn run(script: Script) -> Result<()> {
    let script = &script;
    let log = Log::default();
    let [first, second] = script.limits.map(|(limit, sized)| Def {
        limit,
        sized,
        ..PLAIN
    });
    let ((a, b, _), tables) = subscribe([first, second, PLAIN], &log)?;
    let mut context = context(StageVote::Ready);
    context
        .state(Registered::new(LifecycleAccess))?
        .holds()
        .run_gate()
        .open_run(RunList::default());

    let mut leaked = None;
    for (index, used) in script.calls.iter().enumerate() {
        if index > 0 {
            context = next_call(context).await;
        }
        if let Some(earlier) = leaked.take() {
            let access = Holding::batch(&earlier, &a).map(drop);
            ensure!(
                access == Err(HoldError::Terminated),
                "a handle of call {} gave {access:?} in call {index}",
                index - 1
            );
        }
        let used = *used;
        let (a, b, kept) = (&a, &b, &mut leaked);
        let called = call(&tables, &(), context.clone(), |holding| async move {
            *kept = Some(holding.clone());
            for (handle, used) in [a, b].into_iter().zip(used) {
                if used {
                    let mut object = holding
                        .batch(handle)
                        .map_err(|_| ProbeError(ErrorCategory::Terminal))?;
                    object.hold(index, Fault::default());
                }
            }
            Ok::<_, ProbeError>(())
        })
        .await;
        ensure!(called.is_ok(), "call {index} failed");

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

    let used = [0, 1].map(|id| script.calls.iter().any(|call| call[id]));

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
            Tables::post_flush(flushed.into_parts().1).await;
        }
        Close::Abort => abort(&tables, &context).await,
        Close::Drop => clear(&tables, &context),
    }

    for (id, used) in used.into_iter().enumerate() {
        let calls = log.calls(id);
        let expected: &[Call] = match (used, script.close) {
            (false, _) => &[],
            (true, Close::End) => &[Call::Made, Call::Flush, Call::PostFlush, Call::Dropped],
            (true, Close::Abort) => &[Call::Made, Call::Abort, Call::Dropped],
            (true, Close::Drop) => &[Call::Made, Call::Dropped],
        };
        ensure!(
            calls == expected,
            "object {id}: {calls:?}, model {expected:?}"
        );
    }
    Ok(())
}

/// Whether an object that the first `ran` calls of `script` used is at its
/// limit. An object with its own size adds the [`weight`] of each record,
/// and each call holds the record of its index. An object without its own
/// size counts the calls of the run.
fn reached(script: &Script, ran: usize) -> bool {
    (0..2).any(|id| {
        let (limit, sized) = script.limits[id];
        let mut used = (0..ran).filter(|&call| script.calls[call][id]).peekable();
        let size = match (used.peek(), sized) {
            (None, _) => return false,
            (Some(_), true) => used.map(weight).sum(),
            (Some(_), false) => ran,
        };
        limit.is_some_and(|limit| size >= limit.get())
    })
}
