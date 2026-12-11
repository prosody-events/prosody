//! Scoped accesses that run at the same time in one attempt, and the commits
//! between them.

use super::probe::Entry;
use super::{
    Call, Context, Fault, Handles, Log, Probe, SCRIPTS, attempt, context, guarded, output, paused,
    subscribe,
};
use crate::batch::tables::Tables as _;
use crate::batch::{BatchAccessError, BatchAsyncError, FlushError, HoldingContext};
use crate::consumer::event_context::EventContext;
use crate::state::access::StateAccessError;
use crate::state::session::StageStatus;
use color_eyre::eyre::{Report, Result, bail, ensure, eyre};
use futures::FutureExt;
use futures::future::{join, try_join_all};
use parking_lot::Mutex;
use quickcheck::{Arbitrary, Gen, QuickCheck, TestResult};
use std::collections::BTreeSet;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;
use tokio::sync::{Notify, oneshot};
use tokio::task::yield_now;
use tokio::time::sleep;

/// One operation of a task.
#[derive(Clone, Copy, Debug)]
enum Op {
    /// A sync access of definition 0 or 1.
    Sync { def: usize, nested: bool },
    /// An async access of definition 2 whose closure waits `wait` steps of
    /// 10 ms.
    Async { wait: u8, nested: bool },
    /// A commit.
    Commit,
}

/// The tasks of one attempt. Each task runs its operations in order, and the
/// tasks run at the same time.
#[derive(Clone, Debug)]
struct Script {
    tasks: Vec<Vec<Op>>,
}

/// What the tasks share: the handles, the log, the next record, the records
/// whose access returned, and whether an async closure runs.
struct Shared<'a> {
    handles: &'a Handles,
    log: &'a Log,
    record: AtomicUsize,
    done: Mutex<Vec<usize>>,
    inside: AtomicBool,
}

impl Arbitrary for Op {
    fn arbitrary(g: &mut Gen) -> Self {
        match u8::arbitrary(g) % 3 {
            0 => Self::Sync {
                def: usize::from(bool::arbitrary(g)),
                nested: u8::arbitrary(g) % 4 == 0,
            },
            1 => Self::Async {
                wait: u8::arbitrary(g) % 3,
                nested: u8::arbitrary(g) % 4 == 0,
            },
            _ => Self::Commit,
        }
    }
}

impl Arbitrary for Script {
    fn arbitrary(g: &mut Gen) -> Self {
        let tasks = usize::arbitrary(g) % 3 + 1;
        let ops = |g: &mut Gen| {
            (0..usize::arbitrary(g) % 6)
                .map(|_| Op::arbitrary(g))
                .collect()
        };
        Self {
            tasks: (0..tasks).map(|_| ops(g)).collect(),
        }
    }

    fn shrink(&self) -> Box<dyn Iterator<Item = Self>> {
        let tasks = self.tasks.shrink().filter(|tasks| !tasks.is_empty());
        Box::new(tasks.map(|tasks| Self { tasks }))
    }
}

impl Shared<'_> {
    /// Runs `op` through `context`.
    async fn run(&self, context: &HoldingContext<Context, ()>, op: Op) -> Result<()> {
        let (a, b, c) = self.handles;
        let record = self.record.fetch_add(1, Ordering::Relaxed);
        let hold = |probe: &mut Probe| probe.hold(record, Fault::default());
        match op {
            Op::Sync { def, nested } => {
                let handle = if def == 0 { a } else { b };
                let inner = context.batch(handle, |probe| {
                    hold(probe);
                    nested.then(|| {
                        (
                            context.batch(handle, |_| ()),
                            context.commit().now_or_never(),
                        )
                    })
                })?;
                if let Some((access, commit)) = inner {
                    reentered(access, commit.as_ref())?;
                }
            }
            Op::Async { wait, nested } => {
                let inner = context.batch_async(c, async |probe| {
                    let alone = !self.inside.swap(true, Ordering::Relaxed);
                    sleep(Duration::from_millis(10 * u64::from(wait))).await;
                    hold(probe);
                    let inner = nested.then(|| {
                        let other = context.batch(a, |_| ());
                        let access = context.batch_async(c, async |_| ()).now_or_never();
                        (other, access, context.commit().now_or_never())
                    });
                    self.inside.store(false, Ordering::Relaxed);
                    (alone, inner)
                });
                let (alone, inner) = inner.await?;
                ensure!(alone, "two async accesses of one batch ran at once");
                if let Some((other, access, commit)) = inner {
                    ensure!(other.is_ok(), "an access of another batch gave {other:?}");
                    let Some(Err(BatchAsyncError::Access(access))) = access else {
                        bail!("a nested async access did not fail at once");
                    };
                    reentered(Err(access), commit.as_ref())?;
                }
            }
            Op::Commit => {
                let earlier = self.done.lock().clone();
                context.commit().await?;
                let flushed: BTreeSet<usize> = (self.log.entries().into_iter())
                    .filter(Entry::ok_flush)
                    .flat_map(|entry| entry.records)
                    .collect();
                let missed: Vec<_> = earlier
                    .iter()
                    .filter(|record| !flushed.contains(record))
                    .collect();
                ensure!(missed.is_empty(), "a commit did not flush {missed:?}");
                return Ok(());
            }
        }
        self.done.lock().push(record);
        Ok(())
    }
}

/// Async accesses of one batch never run at the same time, and a commit
/// waits for each async access that runs. A commit flushes the work of each
/// access that returned before the commit started. Each object flushes
/// exactly once, never aborts, and gets its `post_flush` at the end.
///
/// Inside an access closure, an access of the same batch fails `Reentered` at
/// once, and so does a commit. An access of another batch succeeds. No
/// operation hangs.
#[test]
fn prop_accesses_exclude_each_other() {
    QuickCheck::new().quickcheck((|script| paused(run(script))) as fn(Script) -> TestResult);
}

/// A commit holds its access locks until its serve takes the objects. An
/// access that starts after the commit then joins the next flush, and the
/// serve still flushes the work of the access before the commit. This case
/// is a shrunk failure of the property above.
#[tokio::test(start_paused = true)]
async fn a_commit_keeps_its_locks_until_its_serve_takes_the_objects() -> Result<()> {
    let access = |wait| Op::Async {
        wait,
        nested: false,
    };
    let script = Script {
        tasks: vec![vec![access(1), Op::Commit], vec![access(1), access(2)]],
    };
    guarded(run(script)).await?
}

/// Runs the tasks of `script` in one attempt.
async fn run(script: Script) -> Result<()> {
    let log = Log::default();
    let (handles, tables) = subscribe(SCRIPTS, &log)?;
    let shared = Shared {
        handles: &handles,
        log: &log,
        record: AtomicUsize::new(0),
        done: Mutex::default(),
        inside: AtomicBool::new(false),
    };
    let (shared, tasks) = (&shared, &script.tasks);
    let result = attempt(&tables, context(StageStatus::Ready), |context| async move {
        let context = &context;
        let tasks = tasks.iter().map(|ops| async move {
            for &op in ops {
                shared.run(context, op).await?;
            }
            Ok::<_, Report>(())
        });
        try_join_all(tasks).await.map(drop)
    })
    .await;
    let flushed = match result {
        Ok(flushed) => flushed,
        Err(error) => bail!("the attempt failed: {error:?}"),
    };
    tables.post_flush(flushed.into_parts().1).await;

    for def in 0..SCRIPTS.len() {
        let once = log.flushes_once(def, true);
        ensure!(once.is_ok(), "{once:?}");
        for calls in log.objects(def) {
            let ended = calls.ends_with(&[Call::Flush, Call::PostFlush, Call::Dropped]);
            ensure!(ended, "definition {def}: an object ran {calls:?}");
        }
    }
    Ok(())
}

/// An async access that waits for the access lock past the end of its
/// attempt never runs its closure. The handler returns while one access holds
/// the object and a second one waits. The end waits for the first access. The
/// second access then fails `Terminated`, and the end flushes the object.
#[tokio::test(start_paused = true)]
async fn a_wait_past_the_attempt_fails() -> Result<()> {
    let log = Log::default();
    let ((.., c), tables) = subscribe(SCRIPTS, &log)?;
    let (released, ran) = (Notify::new(), AtomicBool::new(false));
    let (kept_tx, kept_rx) = oneshot::channel();
    let (c, released, ran) = (&c, &released, &ran);
    let handler = attempt(&tables, context(StageStatus::Ready), |context| async move {
        let (first, second) = (context.clone(), context);
        let mut holder = Box::pin(async move {
            let hold = async |probe: &mut Probe| {
                released.notified().await;
                probe.hold(0, Fault::default());
            };
            first.batch_async(c, hold).await
        });
        let mut waiter = Box::pin(async move {
            let run = async |_: &mut Probe| ran.store(true, Ordering::Relaxed);
            second.batch_async(c, run).await
        });
        let waits =
            (&mut holder).now_or_never().is_none() && (&mut waiter).now_or_never().is_none();
        kept_tx
            .send((holder, waiter))
            .map_err(|_| eyre!("the check dropped"))?;
        Ok::<_, Report>(waits)
    });
    let check = async {
        let (holder, waiter) = kept_rx.await?;
        yield_now().await;
        released.notify_one();
        holder.await?;
        let late = waiter.await;
        let terminated = matches!(
            late,
            Err(BatchAsyncError::Access(BatchAccessError::Terminated))
        );
        ensure!(terminated, "a late access gave {late:?}");
        Ok::<_, Report>(())
    };
    let (result, checked) = join(handler, check).await;
    checked?;
    ensure!(output(result)?, "an access did not wait");
    ensure!(
        !ran.load(Ordering::Relaxed),
        "a late access ran its closure"
    );
    ensure!(log.calls(2) == [Call::Made, Call::Flush, Call::Dropped]);
    Ok(())
}

/// Checks that an `access` and a `commit` inside a closure of the same batch
/// failed `Reentered` at once.
fn reentered(
    access: Result<(), BatchAccessError>,
    commit: Option<&Result<(), StateAccessError>>,
) -> Result<()> {
    ensure!(
        access == Err(BatchAccessError::Reentered),
        "a nested access gave {access:?}"
    );
    let Some(Err(StateAccessError::Flush(FlushError::Reentered))) = commit else {
        bail!("a nested commit gave {commit:?}");
    };
    Ok(())
}
