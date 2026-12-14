//! The discard of a failed call of a run.
//!
//! The calls of a run send records, hold answers, make application timer
//! calls, use probe objects, and commit. The last call fails, and the leaf
//! discards it. The run then ends, and it must flush the same work as a twin
//! run. In the twin, the last call stops after its last commit and succeeds.

use super::super::probe::Fault;
use super::super::{
    Call as Logged, Context, Handles, Log, Probe, SCRIPTS, Tables, commit, drain, paused, subscribe,
};
use super::model::{Model, Reply, answer};
use super::{Held, KEY, TOPIC, payload, stored};
use crate::batch::tables::Tables as _;
use crate::batch::{abort_run, discard_call, end_run, hold_answer, run_call};
use crate::consumer::event_context::EventContext;
use crate::consumer::middleware::next_call;
use crate::consumer::middleware::run::RunIds;
use crate::consumer::middleware::tests::test_support::MockEventContext;
use crate::state::descriptor::Registered;
use crate::state::marker::LaterIds;
use crate::state::session::LifecycleAccess;
use crate::state::session::sealed::StateLifecycle;
use crate::state::tests::support::UnavailableState;
use crate::timers::change::tests::{Call, TIMES, instants, issue};
use crate::timers::datetime::CompactDateTime;
use color_eyre::eyre::{Report, Result, bail, ensure, eyre};
use quickcheck::{Arbitrary, Gen, QuickCheck, TestResult};
use std::cell::Cell;
use std::time::Duration;

/// The error of the scripted failure of the last call.
const SCRIPTED: &str = "scripted failure";

/// One step of a call of a run.
#[derive(Clone, Copy, Debug)]
enum Op {
    Send,
    Answer,
    Timer(Call),
    /// A use of the probe object of definition 0 or 1.
    Use(bool),
    Commit,
}

/// The calls of one run, two or more, and the replies of the producer.
#[derive(Clone, Debug)]
struct Script {
    calls: Vec<Vec<Op>>,
    replies: Vec<Reply>,
}

/// What a run flushed: whether its end succeeded, the confirmed records, the
/// delivered answers, the stored timers, and the calls on each probe object.
type Flushed = (
    bool,
    Vec<u8>,
    Vec<u8>,
    Vec<CompactDateTime>,
    [Vec<Vec<Logged>>; 2],
);

impl Arbitrary for Op {
    fn arbitrary(g: &mut Gen) -> Self {
        match u8::arbitrary(g) % 6 {
            0 => Self::Answer,
            1 => Self::Timer(Call::arbitrary(g)),
            2 => Self::Use(bool::arbitrary(g)),
            3 => Self::Commit,
            _ => Self::Send,
        }
    }
}

impl Arbitrary for Script {
    fn arbitrary(g: &mut Gen) -> Self {
        let calls = 2 + usize::arbitrary(g) % 3;
        let ops = |g: &mut Gen| {
            (0..usize::arbitrary(g) % 7)
                .map(|_| Op::arbitrary(g))
                .collect()
        };
        Self {
            calls: (0..calls).map(|_| ops(g)).collect(),
            replies: (0..usize::arbitrary(g) % 4)
                .map(|_| Reply::arbitrary(g))
                .collect(),
        }
    }

    fn shrink(&self) -> Box<dyn Iterator<Item = Self>> {
        let replies = self.replies.clone();
        let calls = self.calls.shrink().filter(|calls| calls.len() >= 2);
        let fewer = calls.map(move |calls| Self {
            calls,
            replies: replies.clone(),
        });
        let calls = self.calls.clone();
        let replies = self.replies.shrink().map(move |replies| Self {
            calls: calls.clone(),
            replies,
        });
        Box::new(fewer.chain(replies))
    }
}

/// The leaf discards a failed call of a run exactly when no probe object
/// can hold work of the call and no commit of the run failed. A call that
/// used an object after its last commit holds work in that object.
///
/// After a discard, the end of the run flushes the same work as the twin
/// run: the same records, answers, timers, and object calls. So a discard
/// drops each held send, answer, and timer call of the failed call since its
/// last commit, and nothing else.
#[test]
fn prop_discard_drops_the_failed_call() {
    QuickCheck::new().quickcheck((|script| paused(check(script))) as fn(Script) -> TestResult);
}

/// Runs `script` with a failed last call and a discard, and then the twin
/// run when the leaf discarded the call.
async fn check(script: Script) -> Result<()> {
    // Both runs share the timer times, which a read of the clock makes.
    let instants = instants()?;
    let run = Run::new(&script, instants)?;
    let Some(called) = run.calls(&script, false).await? else {
        bail!("no call failed");
    };
    if called == 0 {
        // A failed first call splits the run, so no discard follows.
        abort_run(&run.tables, &run.context).await;
        return Ok(());
    }
    let ops = &script.calls[called];
    let after = ops.iter().rposition(|op| matches!(op, Op::Commit));
    let used = ops[after.map_or(0, |at| at + 1)..]
        .iter()
        .any(|op| matches!(op, Op::Use(_)));
    let failed = run.failed.get();

    let discarded = discard_call(&run.context).await.is_some();
    let model = !used && !failed;
    ensure!(
        discarded == model,
        "call {called}: discarded {discarded}, model {model} (used {used}, failed {failed})"
    );
    if !discarded {
        abort_run(&run.tables, &run.context).await;
        return Ok(());
    }
    ensure!(called == script.calls.len() - 1, "call {called} failed");
    let ended = run.end().await?;

    let twin = Run::new(&script, instants)?;
    let called = twin.calls(&script, true).await?;
    ensure!(called.is_none(), "call {called:?} of the twin failed");
    let expected = twin.end().await?;
    ensure!(
        ended == expected,
        "the run flushed {ended:?}, the twin {expected:?}"
    );
    Ok(())
}

/// One run: its probe objects, producer, context, and timer times. `failed`
/// records a failed commit.
struct Run {
    instants: [CompactDateTime; TIMES],
    log: Log,
    handles: Handles,
    tables: Tables,
    model: Model,
    context: Context,
    failed: Cell<bool>,
}

impl Run {
    /// A run whose session has an open run.
    fn new(script: &Script, instants: [CompactDateTime; TIMES]) -> Result<Self> {
        let log = Log::default();
        let (handles, tables) = subscribe(SCRIPTS, &log)?;
        let context = MockEventContext::new().with_session(UnavailableState::new());
        (context.state(Registered::new(LifecycleAccess))?)
            .attempt_view()
            .run_view()
            .open_run(&RunIds::for_test());
        Ok(Self {
            instants,
            log,
            handles,
            tables,
            model: Model::new(&script.replies, None),
            context,
            failed: Cell::new(false),
        })
    }

    /// Runs the calls of `script` until one fails. The last call fails at
    /// its end. In the `twin`, it stops after its last commit and succeeds.
    /// Returns the index of the failed call.
    async fn calls(&self, script: &Script, twin: bool) -> Result<Option<usize>> {
        let last = script.calls.len() - 1;
        for (index, ops) in script.calls.iter().enumerate() {
            if index > 0 {
                next_call(&self.context).await;
            }
            let ops = match ops.iter().rposition(|op| matches!(op, Op::Commit)) {
                _ if !twin || index < last => &ops[..],
                Some(at) => &ops[..=at],
                None => &[],
            };
            let fails = !twin && index == last;
            let call = |holding| self.call(holding, index, ops, fails);
            let called = run_call(&self.tables, &self.model, self.context.clone(), call).await;
            if called.is_err() {
                return Ok(Some(index));
            }
        }
        Ok(None)
    }

    /// Runs `ops` as call `index` through `holding`, and fails at the end
    /// when the call `fails`.
    async fn call(&self, holding: Held, index: usize, ops: &[Op], fails: bool) -> Result<()> {
        let (a, b, _) = &self.handles;
        let hold = |probe: &mut Probe| probe.hold(0, Fault::default());
        for (at, op) in ops.iter().enumerate() {
            let tag = u8::try_from(index * 8 + at)?;
            match *op {
                Op::Send => (holding.send(TOPIC.into(), KEY, payload(tag, None)))
                    .map_err(|error| eyre!("{error}"))?,
                Op::Answer => hold_answer(&holding, answer(tag)?)?,
                Op::Timer(call) => issue(&holding, &self.instants, call).await?,
                Op::Use(true) => holding.batch(a, hold)?,
                Op::Use(false) => holding.batch(b, hold)?,
                Op::Commit => {
                    if commit(&holding).await.is_err() {
                        self.failed.set(true);
                        bail!("a commit failed");
                    }
                }
            }
        }
        ensure!(!fails, SCRIPTED);
        Ok(())
    }

    /// Ends the run, and returns what it flushed.
    async fn end(self) -> Result<Flushed> {
        let flushed = end_run::<_, _, _, (), Report>(
            &self.tables,
            &self.model,
            Duration::ZERO,
            false,
            self.context.clone(),
            LaterIds::default(),
            (),
        )
        .await;
        let ended = match flushed {
            Ok(flushed) => {
                self.tables.post_flush(flushed.into_parts().1).await;
                true
            }
            Err(_) => false,
        };
        drain(&self.log).await;
        let objects = [self.log.objects(0), self.log.objects(1)];
        let (confirmed, answered) = (self.model.confirmed(), self.model.answered());
        Ok((ended, confirmed, answered, stored(&self.context), objects))
    }
}
