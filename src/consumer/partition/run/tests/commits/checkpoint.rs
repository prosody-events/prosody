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

use color_eyre::eyre::{Result, ensure};
use quickcheck::{Arbitrary, Gen, QuickCheck};
use tokio::select;
use tokio::sync::Notify;
use tokio::time::timeout;
use uuid::Uuid;

use super::super::crash::owner;
use super::super::leaf::{Script, Step};
use super::super::{drain, events, tracker};
use super::resume::resume;
use super::selected::{self, Decisions, Stall, check_log};
use super::{Commit, Expect, GUARD, Leave, Plan, Publisher, Shared, Tally, filter};
use crate::batch::CallLimitError;
use crate::consumer::middleware::deduplication::{DeduplicationStore, MemoryDeduplicationStore};
use crate::consumer::middleware::tests::test_support::faults::retry;
use crate::consumer::middleware::tests::test_support::paused;
use crate::consumer::partition::keyed::Runs;
use crate::consumer::partition::{ShutdownPhase, Stop};
use crate::decision::limits::TRANSACTION;
use crate::error::ErrorCategory;
use crate::state::manager::PartitionStateManager;
use crate::state::memory::{MemoryCellStore, MemoryCells};
use crate::tests::transactional::broker::Broker;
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
    /// With a crash of a whole commit, the point inside the commit where its
    /// first attempt stops. The commit then never returns.
    stalls: Option<Point>,
    /// On a selected partition, whether the store rejects the first stage, so
    /// the first whole commit aborts after it takes the transaction.
    rejects: bool,
    /// Whether the broker delivers each record after a delay, so a serve is
    /// still open when a call leaves its commit.
    delays: bool,
}

/// Where the first attempt of a whole commit stops, as at a crash.
#[derive(Clone, Copy, Debug)]
enum Point {
    /// At the dedup record of the earlier message at this index.
    Record(usize),
    /// On a selected partition, after the coordinator saved the decision.
    /// Its Kafka transaction stays open, and Kafka aborts it at the restart.
    Decision,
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
            overflows: false,
        };
        let selected = bool::arbitrary(g);
        let stalls = if crash && plan.commit == Commit::Whole {
            match u8::arbitrary(g) % 3 {
                1 if plan.at > 0 => Some(Point::Record(usize::arbitrary(g) % plan.at)),
                2 if selected => Some(Point::Decision),
                _ => None,
            }
        } else {
            None
        };
        // A run of one message is a single attempt, which a permanent failure
        // settles without a retry. A call that leaves fails as `Transient`.
        let aborts = match commit {
            Commit::Whole => !crash && length > 1,
            Commit::Left(leave) => leave == Leave::Abort,
            Commit::Collection => false,
        };
        let rejects = selected && aborts && bool::arbitrary(g);
        // Only a partition that sends transactionally has a call limit. The
        // overflow follows a commit that succeeded.
        let overflows = selected && commit == Commit::Whole && !crash && !rejects;
        let plan = Plan {
            overflows: overflows && plan.heals > 1 && bool::arbitrary(g),
            ..plan
        };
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
///   id from the Committed row. On a selected partition, the next owner
///   recovers the saved decision of the commit first: it records the ids of the
///   decision and clears the row, and it resends nothing that Kafka committed.
///   A crash after the decision write leaves its Kafka transaction open, and
///   Kafka aborts it. Recovery then sends its records again. After recovery,
///   each event of a whole commit has exactly one visible copy. The last owner
///   leaves the row idle.
/// - On a selected partition, an attempt that fails after a whole commit can
///   first send [`TRANSACTION`] more records. The record that the commit
///   published counts, so the call limit refuses exactly the last send. The
///   earlier copies stay visible.
/// - Each event has its expected calls and its expected copies. A retry of the
///   current call adds a call. Only a call adds a visible copy, so a flush
///   never publishes twice and recovery resends only what Kafka aborted.
/// - Every copy of a message's record has the identity that its dedup id
///   derives.
/// - Only the end of a run commits the source offsets of its messages. The
///   first owner commits every offset when it does not crash. After a crash, it
///   has committed no offset, so the next owner gets every message. The next
///   owner then commits no offset before it dispatches, and each offset after
///   the dedup record of its message and of every earlier message. At the end,
///   it is at the last message, as the run without a crash is.
///
/// Each crash point notifies the tally. The timeout only stops a hang.
#[test]
fn prop_a_commit_in_a_run_publishes_the_held_sends() {
    QuickCheck::new().quickcheck((|case| paused(commit_in_run(case))) as fn(Case) -> Result<()>);
}

/// One fixed case of the property: call 2 of a run of two messages commits,
/// then sends over the call limit, and succeeds in its second attempt. Each
/// run of this case sends over the limit after a commit.
#[test]
fn a_send_over_the_limit_after_a_commit_keeps_the_commit() -> Result<()> {
    let plan = Plan {
        at: 1,
        commit: Commit::Whole,
        heals: 2,
        crash: false,
        overflows: true,
    };
    paused(commit_in_run(Case {
        length: 2,
        plan,
        selected: true,
        stalls: None,
        rejects: false,
        delays: false,
    }))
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
        stalls: match stalls {
            Some(Point::Record(index)) => Some(ids[index]),
            Some(Point::Decision) | None => None,
        },
        crashed: tally.crashed.clone(),
    };
    let publisher = Publisher {
        plan,
        writes: true,
        reschedule: false,
        ids: ids.clone(),
        shapes: Arc::from([]),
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
        let store = match stalls {
            Some(Point::Decision) => decisions.stalling(Stall::Decided, tally.crashed.clone()),
            Some(Point::Record(_)) | None => decisions.clone(),
        };
        let manager = selected::owner(&cells, stalling, segment, &tally.broker, store)?;
        let process = drain(queue, runs, &handler, shared.services(&manager));
        until_crash(process, &tally, plan).await?;
    } else {
        let manager = owner(&raw, stalling, segment)?;
        let process = drain(queue, runs, &handler, shared.services(&manager));
        until_crash(process, &tally, plan).await?;
    }

    if plan.crash {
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
            let broker = tally.broker.restarted();
            broker.expire();
            let next = selected::owner(&cells, dedup.clone(), segment, &broker, decisions.clone())?;
            timeout(GUARD, next.recover(&shared.timers)).await??;
            check_recovered(&case, &tally, &ids)?;
            resume(&script, &ids, &dedup, &handler, shared.services(&next)).await?;
        } else {
            let next = owner(&raw, dedup.clone(), segment)?;
            resume(&script, &ids, &dedup, &handler, shared.services(&next)).await?;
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
    // Only the end of a run settles its sources, so a crash commits no offset
    // of the first owner. The next owner then gets every message.
    let progress = timeout(GUARD, first.shutdown()).await?;
    let settled = (!plan.crash).then_some(i64::try_from(length)? - 1);
    ensure!(
        progress == settled,
        "the first owner committed the offsets up to {progress:?}, expected {settled:?}"
    );
    shutdown.send_replace(ShutdownPhase::Cancelling);
    check_case(&case, &tally, &ids, &decisions).await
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
    let commits = match (plan.crash, stalls) {
        (false, _) if aborted => plan.heals.max(2),
        (false, _) => plan.heals,
        (true, None) => 2,
        (true, Some(_)) => 1,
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
    // The record that each commit published counts toward the call limit.
    let over = CallLimitError::Records {
        required: TRANSACTION.records + 1,
        available: TRANSACTION.records,
    };
    let overflows = if plan.overflows { plan.heals - 1 } else { 0 };
    let expected = vec![(at, over.to_string()); overflows];
    let limited = tally.refused.lock().clone();
    ensure!(
        limited == expected,
        "after its commits, the call limit refused {limited:?}, expected {expected:?}"
    );
    // Recovery of a stalled commit clears its decision before the next owner
    // admits a key, and each later decision clears after its commit.
    let saved = decisions.saved().await?;
    ensure!(
        saved.is_none(),
        "the last owner left the decision {saved:?}"
    );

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

/// Checks the calls and the copies of a selected `case` after the next owner
/// recovered and before it dispatches. The first owner called each event up
/// to the committing call once. A whole commit leaves exactly one visible copy
/// of each of their records: Kafka committed it, or recovery sent it again
/// after an abort. A refused collection commit leaves none.
fn check_recovered(case: &Case, tally: &Tally, ids: &[Uuid]) -> Result<()> {
    let refused = case.plan.commit == Commit::Collection;
    let calls = |index| usize::from(index <= case.plan.at);
    tally.check(
        case.length,
        |index| (calls(index), if refused { 0 } else { calls(index) }),
        |index| ids[index],
    )
}

/// Drives the first owner until `process` ends or the committing call
/// reaches its crash point. Checks that it crashed only by `plan`, and that
/// it did not hang.
async fn until_crash(process: impl Future<Output = ()>, tally: &Tally, plan: Plan) -> Result<()> {
    let crashed = timeout(GUARD, async {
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
