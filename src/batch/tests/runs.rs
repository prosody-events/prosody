//! The lifecycle of batch objects across the calls of a run.
//!
//! The calls of a run share one slot for each object. The end of the run
//! flushes each used object once, a split aborts each one once, and a dropped
//! run drops each one. A call that leaves a used object asking to flush makes
//! the run cut before its next call. A handle of one call fails `Terminated`
//! in the next call.

use super::probe::Script as Def;
use super::{Call, Log, PLAIN, ProbeError, Tables, context, subscribe};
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

/// The objects that each call of a run uses, their answers to
/// `should_flush`, and how the run closes.
#[derive(Clone, Debug)]
struct Script {
    calls: Vec<[bool; 2]>,
    full: [bool; 2],
    close: Close,
}

impl Arbitrary for Script {
    fn arbitrary(g: &mut Gen) -> Self {
        let len = usize::arbitrary(g) % 4 + 1;
        Self {
            calls: (0..len)
                .map(|_| [bool::arbitrary(g), bool::arbitrary(g)])
                .collect(),
            full: [bool::arbitrary(g), bool::arbitrary(g)],
            close: *g
                .choose(&[Close::End, Close::Abort, Close::Drop])
                .unwrap_or(&Close::End),
        }
    }
}

/// Each object that a run used ends exactly once. The end flushes it once and
/// aborts nothing, a split aborts it once and flushes nothing, and a dropped
/// run only drops it. The run asks to flush exactly when a used object asks.
/// A handle that a call keeps fails `Terminated` in the next call.
///
/// This property stays apart from `prop_batch_lifecycle`. A run step in that
/// generator needs its own oracle for the calls, the flush request, and the
/// handles of earlier calls, so a fold removes only the test wrapper.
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
    let [first, second] = script.full.map(|full| Def {
        threshold: if full { 0 } else { usize::MAX },
        ..PLAIN
    });
    let ((a, b, _), tables) = subscribe([first, second, PLAIN], &log)?;
    let mut context = context(StageVote::Ready);
    context
        .state(Registered::new(LifecycleAccess))?
        .holds()
        .run_gate()
        .open_run();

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
                    drop(
                        holding
                            .batch(handle)
                            .map_err(|_| ProbeError(ErrorCategory::Terminal))?,
                    );
                }
            }
            Ok::<_, ProbeError>(())
        })
        .await;
        ensure!(called.is_ok(), "call {index} failed");
    }

    let used = [0, 1].map(|id| script.calls.iter().any(|call| call[id]));
    let asks = (0..2).any(|id| used[id] && script.full[id]);
    let due = context
        .state(Registered::new(LifecycleAccess))?
        .holds()
        .run_gate()
        .flush_due();
    ensure!(due == asks, "flush due {due}, model {asks}");

    match script.close {
        Close::End => {
            let flushed = end::<_, _, _, (), ProbeError>(
                &tables,
                &(),
                Duration::ZERO,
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
