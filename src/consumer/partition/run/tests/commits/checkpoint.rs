//! A commit inside a run of one key publishes the held sends of the run.
//!
//! A whole context commit at call k completes calls 1 to k − 1 and never call
//! k. A collection commit completes no call. Either commit publishes every
//! record that the run held, and returns after the broker confirmed them.
//! Call k can run again, and each later call of it can publish its record
//! again.

use std::future::pending;
use std::sync::Arc;
use std::time::Duration;

use color_eyre::eyre::{Result, ensure};
use quickcheck::{Arbitrary, Gen, QuickCheck};
use tokio::select;
use tokio::sync::Notify;
use tokio::time::timeout;
use uuid::Uuid;

use super::super::crash::{owner, redeliver};
use super::super::leaf::{Script, Step};
use super::super::{drain, events, tracker};
use super::{Commit, Plan, Publisher, Tally, filter};
use crate::consumer::middleware::deduplication::{DeduplicationStore, MemoryDeduplicationStore};
use crate::consumer::middleware::tests::test_support::faults::retry;
use crate::consumer::middleware::tests::test_support::paused;
use crate::consumer::partition::ShutdownPhase;
use crate::consumer::partition::dispatch::Services;
use crate::consumer::partition::keyed::Runs;
use crate::state::memory::{MemoryCellStore, MemoryCells};
use crate::timers::test_support::setup_timer_manager;

/// A run of `length` messages of one key, and the plan of its committing
/// call.
#[derive(Clone, Copy, Debug)]
struct Case {
    length: usize,
    plan: Plan,
    /// With a crash of a whole commit, the index of an earlier message whose
    /// dedup record never finishes. The commit then never returns.
    stalls: Option<usize>,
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

impl Arbitrary for Case {
    fn arbitrary(g: &mut Gen) -> Self {
        let length = usize::from(u8::arbitrary(g) % 6 + 1);
        let crash = bool::arbitrary(g);
        let plan = Plan {
            at: usize::arbitrary(g) % length,
            commit: if bool::arbitrary(g) {
                Commit::Whole
            } else {
                Commit::Collection
            },
            heals: if crash {
                1
            } else {
                usize::from(u8::arbitrary(g) % 3 + 1)
            },
            crash,
        };
        let stalls = (crash && plan.commit == Commit::Whole && plan.at > 0 && bool::arbitrary(g))
            .then(|| usize::arbitrary(g) % plan.at);
        Self {
            length,
            plan,
            stalls,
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
/// - Each commit returns after the broker confirmed the records of the earlier
///   calls. It also waits for one copy of its own record for each of its
///   attempts.
/// - After a crash, the next owner calls no message that a whole commit
///   completed. A stalled record leaves the admission of the key to record its
///   id from the Committed row.
/// - No copy of a record lacks a handler call, so recovery resends nothing.
/// - The committing call's record gets one retry duplicate for each later call
///   of it. After a crash, so does each message that the next owner processes
///   again.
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
        stalls,
    } = case;
    let raw = MemoryCellStore::new(MemoryCells::new());
    let dedup = MemoryDeduplicationStore::new();
    let segment = Uuid::new_v4();
    let script = Arc::new(Script::one_key(&vec![Step::Count; length], length));
    let first = tracker(length);
    let ([queue, ..], ids) = events(&script, &first).await?;
    let ids: Arc<[Uuid]> = Arc::from(ids);
    let tally = Tally::default();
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

    let manager = owner(&raw, stalling.clone(), segment)?;
    let (_stream, timers, shutdown) = setup_timer_manager().await?;
    let shutdown_rx = shutdown.subscribe();
    let services = Services {
        shutdown_rx: &shutdown_rx,
        timer_manager: &timers,
        state_manager: &manager,
    };
    let handler = retry(filter(publisher.clone(), stalling))?;
    let process = drain(queue, Runs::new(length), &handler, services);
    let crashed = timeout(Duration::from_secs(600), async {
        select! {
            () = process => false,
            () = tally.crashed.notified() => true,
        }
    })
    .await;
    ensure!(
        crashed.as_ref().ok() == Some(&plan.crash),
        "the first owner ended with {crashed:?}, expected Ok({}). An error is a hang",
        plan.crash
    );
    if plan.crash {
        let interrupted = tally.calls.lock().len();
        let next = owner(&raw, dedup.clone(), segment)?;
        let services = Services {
            shutdown_rx: &shutdown_rx,
            timer_manager: &timers,
            state_manager: &next,
        };
        let healed = Publisher {
            plan: Plan {
                crash: false,
                ..plan
            },
            ..publisher
        };
        let handler = retry(filter(healed, dedup.clone()))?;
        redeliver(&script, None, &handler, services).await?;
        let retired = |index| plan.commit == Commit::Whole && index < plan.at;
        let again = &tally.calls.lock()[interrupted..];
        ensure!(
            !again.iter().copied().any(retired),
            "the next owner called a retired message: {again:?}"
        );
    } else {
        ensure!(
            first.shutdown().await == Some(i64::try_from(length)? - 1),
            "an offset never committed"
        );
    }
    shutdown.send_replace(ShutdownPhase::Cancelling);

    let commits = match (plan.crash, stalls) {
        (false, _) => plan.heals,
        (true, None) => 2,
        (true, Some(_)) => 1,
    };
    tally.check_commits(plan.at, commits, |attempt| {
        let earlier = plan.commit == Commit::Whole || attempt > 1;
        (0..plan.at).filter(|_| earlier).collect()
    })?;
    let retries = |index: usize| match (plan.crash, plan.commit) {
        (false, _) => {
            if index == plan.at {
                plan.heals - 1
            } else {
                0
            }
        }
        (true, Commit::Whole) => usize::from(index == plan.at),
        (true, Commit::Collection) => usize::from(index <= plan.at),
    };
    tally.check(length, retries, |index| ids[index])
}
