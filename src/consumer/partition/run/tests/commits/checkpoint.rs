//! A commit inside a run of one key publishes the held sends of the run.
//!
//! A whole context commit at call k completes calls 1 to k − 1 and never call
//! k. It publishes every record that the run held, and returns after the
//! broker confirmed them. On a partition that sends transactionally, it first
//! saves a decision that names only calls 1 to k − 1. Call k can run again,
//! and each later call of it can publish its record again.
//!
//! A collection commit completes no call. On an ordinary partition it
//! publishes the held records too. On a partition that sends transactionally,
//! it fails before it takes work, and the end of the attempt publishes them.
//!
//! On a partition that sends transactionally, a whole commit can also fail
//! before its decision, or its call can leave it before it returns. Its
//! attempt then fails, publishes nothing, and settles no call.

use std::future::pending;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use color_eyre::eyre::{Result, bail, ensure};
use quickcheck::{Arbitrary, Gen, QuickCheck};
use tokio::select;
use tokio::sync::{Notify, watch};
use tokio::time::timeout;
use uuid::Uuid;

use super::super::crash::{owner, redeliver};
use super::super::leaf::{Script, Step};
use super::super::{Adapter, drain, events, tracker};
use super::selected::{self, Decisions, check_commit_run, check_log};
use super::{Commit, Expect, Leave, Plan, Publisher, Tally, filter};
use crate::consumer::middleware::deduplication::{DeduplicationStore, MemoryDeduplicationStore};
use crate::consumer::middleware::tests::test_support::faults::retry;
use crate::consumer::middleware::tests::test_support::paused;
use crate::consumer::partition::dispatch::Services;
use crate::consumer::partition::keyed::Runs;
use crate::consumer::partition::{ShutdownPhase, Stop};
use crate::error::ErrorCategory;
use crate::state::memory::{MemoryCellStore, MemoryCells};
use crate::tests::transactional::broker::Broker;
use crate::timers::TimerManager;
use crate::timers::test_support::setup_timer_manager;

/// The delivery delay of the broker in a case that `delays`.
const DELIVERY: Duration = Duration::from_millis(1);

/// A run of `length` messages of one key, and the plan of its committing
/// call.
#[derive(Clone, Copy, Debug)]
struct Case {
    length: usize,
    plan: Plan,
    /// Whether the partition sends transactionally.
    selected: bool,
    /// With a crash of a whole commit, the index of an earlier message whose
    /// dedup record never finishes. The commit then never returns.
    stalls: Option<usize>,
    /// On a selected partition, whether the store rejects the first stage, so
    /// the first whole commit aborts after it takes the transaction.
    rejects: bool,
    /// Whether the broker delivers each record after a delay, so a serve is
    /// still open when a call leaves its commit.
    delays: bool,
}

/// The dedup store of the first owner. The insert of the id `stalls`
/// notifies `crashed` and then never finishes, as at a crash inside a whole
/// commit. `crash::Stalled` has no signal, so this store does not reuse it.
#[derive(Clone)]
struct Stalling {
    inner: MemoryDeduplicationStore,
    stalls: Option<Uuid>,
    crashed: Arc<Notify>,
}

impl DeduplicationStore for Stalling {
    type Error = <MemoryDeduplicationStore as DeduplicationStore>::Error;

    async fn exists(&self, id: Uuid) -> Result<bool, Self::Error> {
        self.inner.exists(id).await
    }

    async fn insert(&self, id: Uuid) -> Result<(), Self::Error> {
        if self.stalls == Some(id) {
            self.crashed.notify_one();
            pending::<()>().await;
        }
        self.inner.insert(id).await
    }
}

impl Case {
    /// The broker of the case.
    fn broker(&self) -> Broker {
        Broker::delayed(if self.delays {
            DELIVERY
        } else {
            Duration::ZERO
        })
    }
}

impl Arbitrary for Case {
    fn arbitrary(g: &mut Gen) -> Self {
        let length = usize::from(u8::arbitrary(g) % 6 + 1);
        let commit = match u8::arbitrary(g) % 4 {
            0 => Commit::Whole,
            1 => Commit::Collection,
            2 => Commit::Left(Leave::Serve),
            _ => Commit::Left(Leave::Abort),
        };
        let crash = matches!(commit, Commit::Whole | Commit::Collection) && bool::arbitrary(g);
        let plan = Plan {
            at: usize::arbitrary(g) % length,
            commit,
            heals: if crash {
                1
            } else {
                usize::from(u8::arbitrary(g) % 3 + 1)
            },
            crash,
        };
        let stalls = (crash && plan.commit == Commit::Whole && plan.at > 0 && bool::arbitrary(g))
            .then(|| usize::arbitrary(g) % plan.at);
        let selected = bool::arbitrary(g);
        // A run of one message is a single attempt, which a permanent failure
        // settles without a retry. A call that leaves fails as `Transient`.
        let aborts = match commit {
            Commit::Whole => !crash && length > 1,
            Commit::Left(leave) => leave == Leave::Abort,
            Commit::Collection => false,
        };
        let rejects = selected && aborts && bool::arbitrary(g);
        Self {
            length,
            plan,
            selected,
            stalls,
            rejects,
            delays: bool::arbitrary(g),
        }
    }
}

/// A run of messages that each count and send one record, where one call
/// commits after its send. A run of one message processes alone. Without a
/// crash, the run settles, and the committing call fails until its attempt
/// `heals`. With a crash, its first attempt never returns, after its commit
/// or inside it. The next owner then gets every message again, alone.
///
/// - A whole commit returns after the dedup records of exactly the earlier
///   calls of its run. A collection commit retires no call in its run.
/// - Each commit that succeeds returns after the broker confirmed the records
///   of the earlier calls. It also waits for one copy of its own record for
///   each of its attempts.
/// - On a selected partition, a whole commit saves one decision. It names the
///   dedup ids of exactly the earlier calls of its run, also an empty list, and
///   the records that it publishes. A collection commit fails and publishes
///   nothing. Each decision comes before the promotion of its stage, each Kafka
///   commit has its decision, and each Kafka transaction holds a record.
/// - On a selected partition, a whole commit whose stage the store rejects, or
///   that its call leaves before its decision, fails its attempt. The call
///   leaves before the commit takes the transaction, or while the commit aborts
///   it. The attempt publishes nothing and settles no call, even when the call
///   returns `Ok`. The earlier calls run again, and the call then runs alone.
/// - After a crash, the next owner calls no message that a whole commit
///   completed. A stalled record leaves the admission of the key to record its
///   id from the Committed row. On a selected partition, the stalled record
///   keeps the decision of the commit for recovery.
/// - Each event has its expected calls and its expected copies. A retry of the
///   current call adds a call. Only a call adds a copy, so a flush never
///   publishes twice and recovery resends nothing.
/// - Every copy of a message's record has the identity that its dedup id
///   derives.
///
/// Each crash point notifies the tally. The timeout only stops a hang.
#[test]
fn prop_a_commit_in_a_run_publishes_the_held_sends() {
    QuickCheck::new().quickcheck((|case| paused(commit_in_run(case))) as fn(Case) -> Result<()>);
}

async fn commit_in_run(case: Case) -> Result<()> {
    let Case {
        length,
        plan,
        selected,
        stalls,
        ..
    } = case;
    let raw = MemoryCellStore::new(MemoryCells::new());
    let cells = selected::cells(&raw, case.rejects)?;
    let dedup = MemoryDeduplicationStore::new();
    let segment = Uuid::new_v4();
    let script = Arc::new(Script::one_key(&vec![Step::Count; length], length));
    let first = tracker(length);
    let ([queue, ..], ids) = events(&script, &first).await?;
    let ids: Arc<[Uuid]> = Arc::from(ids);
    let tally = Tally {
        broker: case.broker(),
        ..Tally::default()
    };
    let stalling = Stalling {
        inner: dedup.clone(),
        stalls: stalls.map(|index| ids[index]),
        crashed: tally.crashed.clone(),
    };
    let publisher = Publisher {
        plan,
        ids: ids.clone(),
        dedup: dedup.clone(),
        tally: tally.clone(),
    };
    let decisions = Decisions::new(&cells, tally.decisions.clone()).await?;

    let (_stream, timers, shutdown) = setup_timer_manager().await?;
    let shared = Shared {
        timers,
        shutdown_rx: shutdown.subscribe(),
        stop: Stop::new("test-topic".into(), 0),
    };
    let handler = retry(filter(publisher.clone(), stalling.clone()))?;
    let runs = Runs::new(length);
    if selected {
        let manager = selected::owner(&cells, stalling, segment, &tally.broker, decisions.clone());
        let manager = manager.await?;
        let process = drain(queue, runs, &handler, shared.services(&manager));
        until_crash(process, &tally, plan).await?;
    } else {
        let manager = owner(&raw, stalling, segment)?;
        let process = drain(queue, runs, &handler, shared.services(&manager));
        until_crash(process, &tally, plan).await?;
    }

    if plan.crash && restarts(&case) {
        let interrupted = tally.calls.lock().len();
        let healed = Publisher {
            plan: Plan {
                crash: false,
                ..plan
            },
            ..publisher
        };
        let handler = retry(filter(healed, dedup.clone()))?;
        if selected {
            let next = selected::owner(
                &cells,
                dedup.clone(),
                segment,
                &tally.broker,
                decisions.clone(),
            );
            let next = next.await?;
            redeliver(&script, None, &handler, shared.services(&next)).await?;
        } else {
            let next = owner(&raw, dedup.clone(), segment)?;
            redeliver(&script, None, &handler, shared.services(&next)).await?;
        }
        let retired = |index| plan.commit == Commit::Whole && index < plan.at;
        let again = &tally.calls.lock()[interrupted..];
        ensure!(
            !again.iter().copied().any(retired),
            "the next owner called a retired message: {again:?}"
        );
    }
    // A Kafka transaction that the run left can stop the run, so this check
    // comes first.
    if selected {
        check_log(&tally.decisions, &tally.broker)?;
    }
    if !plan.crash {
        ensure!(
            first.shutdown().await == Some(i64::try_from(length)? - 1),
            "an offset never committed"
        );
    }
    shutdown.send_replace(ShutdownPhase::Cancelling);
    check_case(&case, &tally, &ids, &decisions).await
}

/// Whether a next owner processes the messages again after a crash. A
/// stalled record of a selected partition keeps the decision of the commit.
/// Recovery of a saved decision comes with #168.
fn restarts(case: &Case) -> bool {
    !(case.selected && case.stalls.is_some())
}

/// Checks what the commits of `case` saw, and the calls and the copies of
/// each message.
async fn check_case(case: &Case, tally: &Tally, ids: &[Uuid], decisions: &Decisions) -> Result<()> {
    let Case {
        length,
        plan,
        selected,
        stalls,
        rejects,
        ..
    } = *case;
    let at = plan.at;
    // An ordinary partition has no serve to leave, so its call waits.
    let whole = matches!(plan.commit, Commit::Whole | Commit::Left(_));
    let refused = selected && plan.commit == Commit::Collection;
    // The first attempt of the committing call fails, and publishes nothing.
    let aborted = selected && (plan.commit == Commit::Left(Leave::Serve) || rejects);
    let commits = match (plan.crash, stalls, restarts(case)) {
        (false, ..) if aborted => plan.heals.max(2),
        (false, ..) => plan.heals,
        (true, None, _) => 2,
        (true, Some(_), true) => 1,
        (true, Some(_), false) => 0,
    };
    // The store rejects the stage of a commit that the call awaits as
    // `Permanent`. A collection commit with held sends fails as `Transient`.
    let first = match plan.commit {
        Commit::Left(_) => Err(None),
        _ => Err(Some(ErrorCategory::Permanent)),
    };
    tally.check_commits(at, commits, ids, |attempt| match (aborted, attempt) {
        (true, 1) => Expect {
            outcome: first,
            retired: Vec::new(),
            own: 0,
            earlier: false,
            decision: None,
        },
        // The earlier calls ran again first, and the call runs alone.
        (true, _) => Expect {
            outcome: Ok(()),
            retired: (0..at).collect(),
            own: attempt - 1,
            earlier: true,
            decision: Some((0..0, 1)),
        },
        (false, _) => {
            let earlier = whole || attempt > 1;
            // Only the first attempt runs in the run. A later one runs alone.
            let decision = (selected && whole).then(|| match attempt {
                1 => (0..at, at + 1),
                _ => (0..0, 1),
            });
            Expect {
                outcome: if refused {
                    Err(Some(ErrorCategory::Transient))
                } else {
                    Ok(())
                },
                retired: (0..at).filter(|_| earlier).collect(),
                own: if refused { 0 } else { attempt },
                earlier: !refused || attempt > 1,
                decision,
            }
        }
    })?;
    if !restarts(case) {
        let Some(saved) = decisions.saved().await? else {
            bail!("the stalled commit left no decision for recovery");
        };
        let [run] = saved.runs() else {
            bail!("the saved decision is {saved:?}");
        };
        check_commit_run(run, ids, 0..at, at + 1)?;
        let first = |index: usize| usize::from(index <= at);
        return tally.check(
            length,
            |index| (first(index), first(index)),
            |index| ids[index],
        );
    }

    let calls = |index: usize| match (plan.crash, whole) {
        (false, _) if aborted && index < at => 2,
        (false, _) if aborted && index == at => plan.heals.max(2),
        (false, _) if index == at => plan.heals,
        (false, _) => 1,
        (true, true) => 1 + usize::from(index == at),
        (true, false) => 1 + usize::from(index <= at),
    };
    // A refused commit publishes nothing, so only the attempt that ends
    // publishes its records. An aborted first attempt publishes nothing.
    let copies = |index| match (refused, aborted && index == at) {
        (true, _) => 1,
        (false, true) => calls(index) - 1,
        (false, false) if aborted => 1,
        (false, false) => calls(index),
    };
    tally.check(
        length,
        |index| (calls(index), copies(index)),
        |index| ids[index],
    )
}

/// The timers, the shutdown signal and the partition stop that each owner
/// of the partition shares.
struct Shared {
    timers: TimerManager<Adapter>,
    shutdown_rx: watch::Receiver<ShutdownPhase>,
    stop: Stop,
}

impl Shared {
    /// The services of an owner whose state manager is `manager`.
    fn services<'a, M>(&'a self, manager: &'a M) -> Services<'a, Adapter, M> {
        Services {
            shutdown_rx: &self.shutdown_rx,
            timer_manager: &self.timers,
            state_manager: manager,
            stop: &self.stop,
        }
    }
}

/// Drives the first owner until `process` ends or the committing call
/// reaches its crash point. Checks that it crashed only by `plan`, and that
/// it did not hang.
async fn until_crash(process: impl Future<Output = ()>, tally: &Tally, plan: Plan) -> Result<()> {
    let crashed = timeout(Duration::from_secs(600), async {
        select! {
            () = process => false,
            () = tally.crashed.notified() => true,
        }
    })
    .await;
    ensure!(
        !tally.runaway.load(Ordering::SeqCst),
        "the committing call ran more than {} times, so a commit failed each attempt",
        plan.heals.max(2)
    );
    ensure!(
        crashed == Ok(plan.crash),
        "the first owner ended with {crashed:?}, expected Ok({}). An error is a hang",
        plan.crash
    );
    Ok(())
}
