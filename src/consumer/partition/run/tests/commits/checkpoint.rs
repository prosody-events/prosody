//! A commit inside a run of one key publishes the held sends of the run.
//!
//! A whole context commit at call k completes calls 1 to k − 1 and never call
//! k. A collection commit completes no call. Either commit publishes every
//! record that the run held, and returns after the broker confirmed them.
//! Call k can run again, and each later call of it can publish its record
//! again.

use std::collections::VecDeque;
use std::sync::Arc;

use color_eyre::eyre::{Result, bail, ensure};
use quickcheck::{Arbitrary, Gen, QuickCheck};
use serde_json::{Value, json};
use tokio::select;
use tokio::sync::watch;
use uuid::Uuid;

use super::super::leaf::{Script, Step};
use super::super::{Adapter, COUNT, IDENTITY, drain, events, one_run, registry, tracker};
use super::{Commit, Plan, Publisher, Tally, filter};
use crate::Key;
use crate::consumer::middleware::deduplication::MemoryDeduplicationStore;
use crate::consumer::middleware::tests::test_support::faults::retry;
use crate::consumer::middleware::tests::test_support::{committed_json_value, paused};
use crate::consumer::partition::ShutdownPhase;
use crate::consumer::partition::dispatch::Services;
use crate::consumer::partition::run::process_run;
use crate::error::RetryAlert;
use crate::loader::{MemoryLoader, MessageLoader};
use crate::state::StateKey;
use crate::state::manager::{Admission, PartitionStateManager, test_manager};
use crate::state::memory::{MemoryCellStore, MemoryCells};
use crate::state::session::EventSession;
use crate::timers::TimerManager;
use crate::timers::test_support::setup_timer_manager;

/// A run of `length` messages of one key, and the plan of its committing
/// call.
#[derive(Clone, Copy, Debug)]
struct Case {
    length: usize,
    plan: Plan,
}

/// The durable stores of the partition. Every owner gets the same stores.
#[derive(Clone)]
struct Stores {
    cells: MemoryCellStore,
    dedup: MemoryDeduplicationStore,
    segment: Uuid,
}

impl Arbitrary for Case {
    fn arbitrary(g: &mut Gen) -> Self {
        let length = usize::from(u8::arbitrary(g) % 5 + 2);
        let crash = bool::arbitrary(g);
        let plan = Plan {
            at: usize::arbitrary(g) % length,
            commit: *g
                .choose(&[Commit::Whole, Commit::Collection])
                .unwrap_or(&Commit::Whole),
            heals: if crash {
                1
            } else {
                usize::from(u8::arbitrary(g) % 3 + 1)
            },
            crash,
        };
        Self { length, plan }
    }
}

impl Stores {
    fn new() -> Self {
        Self {
            cells: MemoryCellStore::new(MemoryCells::new()),
            dedup: MemoryDeduplicationStore::new(),
            segment: Uuid::new_v4(),
        }
    }

    /// The state manager of one owner of the partition.
    fn owner(
        &self,
    ) -> Result<
        impl PartitionStateManager<Session: EventSession<Loader: MessageLoader<Payload = Value>>>,
    > {
        Ok(test_manager(
            self.cells.clone(),
            self.dedup.clone(),
            registry()?,
            self.segment,
            (),
            MemoryLoader::<Value>::new(),
        ))
    }
}

/// A run of messages that each count and send one record, where one call
/// commits after its send. Without a crash, the run settles, and the
/// committing call fails until its attempt `heals`. With a crash, its first
/// attempt never returns, and the next owner gets every message again, alone.
///
/// - A whole commit returns after the dedup records of exactly the earlier
///   calls of its run. A collection commit retires no call in its run.
/// - Each commit returns after the broker confirmed the records of its call
///   and of the earlier calls.
/// - After a crash, the next owner calls no message that a whole commit
///   retired.
/// - No copy of a record lacks a handler call, so recovery resends nothing.
///   The committing call's record gets one retry duplicate for each later
///   call of it. After a crash, so does each message that the next owner
///   processes again. Every copy of a message's record has the identity that
///   its dedup id derives.
#[test]
fn prop_a_commit_in_a_run_publishes_the_held_sends() {
    QuickCheck::new().quickcheck((|case| paused(commit_in_run(case))) as fn(Case) -> Result<()>);
}

/// A collection commit with a held send succeeds and publishes the send. The
/// end of the attempt then publishes nothing more.
#[test]
fn a_collection_commit_publishes_its_held_send() -> Result<()> {
    paused(collection_commit(Refusal::Publishes))
}

/// A collection commit with a held send of a selected input fails before it
/// stages or flushes anything. The call keeps its held send and its write,
/// and the end of the attempt publishes the record once and commits the
/// write.
#[test]
#[ignore = "needs the selection of transactional inputs and the decision coordinator"]
fn a_selected_collection_commit_with_held_sends_fails_before_it_takes_work() -> Result<()> {
    paused(collection_commit(Refusal::Refuses))
}

/// What a collection commit with a held send does.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Refusal {
    /// It flushes the send, as for an ordinary input.
    Publishes,
    /// It fails before it takes work, as for a selected input.
    Refuses,
}

async fn commit_in_run(case: Case) -> Result<()> {
    let Case { length, plan } = case;
    let stores = Stores::new();
    let script = Arc::new(Script::one_key(&vec![Step::Count; length], length));
    let first = tracker(length);
    let ([queue, ..], ids) = events(&script, &first).await?;
    let ids: Arc<[Uuid]> = Arc::from(ids);
    let tally = Tally::default();
    let publisher = Publisher {
        plan,
        ids: ids.clone(),
        dedup: stores.dedup.clone(),
        tally: tally.clone(),
    };

    let manager = stores.owner()?;
    let (_stream, timers, shutdown) = setup_timer_manager().await?;
    let shutdown_rx = shutdown.subscribe();
    let services = Services {
        shutdown_rx: &shutdown_rx,
        timer_manager: &timers,
        state_manager: &manager,
    };
    let handler = retry(filter(publisher.clone(), stores.dedup.clone()))?;
    let alert = RetryAlert::default();
    let run = one_run(queue, length)?;
    let process = Box::pin(process_run(run, &handler, services, IDENTITY, &alert));
    if plan.crash {
        select! {
            () = process => bail!("the run returned after its crash"),
            () = tally.crashed.notified() => {}
        }
        let interrupted = tally.calls.lock().len();
        next_owner(
            &stores,
            &script,
            Publisher {
                plan: Plan {
                    crash: false,
                    ..plan
                },
                ..publisher
            },
        )
        .await?;
        let retired = |index| plan.commit == Commit::Whole && index < plan.at;
        let again = &tally.calls.lock()[interrupted..];
        ensure!(
            !again.iter().copied().any(retired),
            "the next owner called a retired message: {again:?}"
        );
    } else {
        process.await;
        ensure!(
            first.shutdown().await == Some(i64::try_from(length)? - 1),
            "an offset never committed"
        );
    }
    shutdown.send_replace(ShutdownPhase::Cancelling);

    for seen in tally.seen.lock().iter() {
        ensure!(seen.committed, "a commit failed: {seen:?}");
        let earlier = plan.commit == Commit::Whole || seen.attempt > 1;
        let expected: Vec<usize> = (0..plan.at).filter(|_| earlier).collect();
        ensure!(
            seen.retired == expected,
            "a commit returned with the retired calls {:?}, expected {expected:?}",
            seen.retired
        );
        for index in 0..=plan.at {
            ensure!(
                seen.published.contains(&u8::try_from(index)?),
                "a commit returned before the record of message {index}: {seen:?}"
            );
        }
    }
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
    tally.check(length, retries, |index| ids[index])?;
    let attempts = if plan.crash { 2 } else { plan.heals };
    ensure!(
        tally.calls(plan.at) == attempts,
        "the committing call ran {} times, expected {attempts}",
        tally.calls(plan.at)
    );
    Ok(())
}

/// Hands the stores to a next owner, recovers the partition, and delivers
/// every message of `script` again, alone.
async fn next_owner(
    stores: &Stores,
    script: &Arc<Script>,
    publisher: Publisher<MemoryDeduplicationStore>,
) -> Result<()> {
    let manager = stores.owner()?;
    let (_stream, timers, shutdown) = setup_timer_manager().await?;
    let shutdown_rx = shutdown.subscribe();
    recover(&manager, &timers, &shutdown_rx).await?;

    let total = script.messages.len();
    let tracker = tracker(total);
    let ([queue, ..], _ids) = events(script, &tracker).await?;
    let services = Services {
        shutdown_rx: &shutdown_rx,
        timer_manager: &timers,
        state_manager: &manager,
    };
    let handler = retry(filter(publisher, stores.dedup.clone()))?;
    drain(queue, None, &handler, services).await;
    ensure!(
        tracker.shutdown().await == Some(i64::try_from(total)? - 1),
        "the next owner left an offset uncommitted"
    );
    shutdown.send_replace(ShutdownPhase::Cancelling);
    Ok(())
}

/// Recovers the partition for its next owner, before any dispatch. Today the
/// admission of the key resolves the stage of an interrupted commit. A saved
/// decision adds its replay here.
async fn recover<M: PartitionStateManager>(
    manager: &M,
    timers: &TimerManager<Adapter>,
    shutdown: &watch::Receiver<ShutdownPhase>,
) -> Result<()> {
    let admitted = manager.admit(Key::from("k0"), timers, shutdown).await;
    ensure!(admitted == Admission::Fresh, "admission: {admitted:?}");
    Ok(())
}

/// One message writes the count, sends one record, and commits the count
/// collection. Checks the commit against `refusal`, and then the published
/// record and the committed count.
async fn collection_commit(refusal: Refusal) -> Result<()> {
    let stores = Stores::new();
    let script = Arc::new(Script::one_key(&[Step::Count], 1));
    let tracker = tracker(1);
    let ([queue, ..], ids) = events(&script, &tracker).await?;
    let tally = Tally::default();
    let plan = Plan {
        at: 0,
        commit: Commit::Collection,
        heals: 1,
        crash: false,
    };
    let publisher = Publisher {
        plan,
        ids: Arc::from(ids.clone()),
        dedup: stores.dedup.clone(),
        tally: tally.clone(),
    };
    let manager = stores.owner()?;
    let (_stream, timers, shutdown) = setup_timer_manager().await?;
    let shutdown_rx = shutdown.subscribe();
    let services = Services {
        shutdown_rx: &shutdown_rx,
        timer_manager: &timers,
        state_manager: &manager,
    };
    let handler = retry(filter(publisher, stores.dedup.clone()))?;
    drain(VecDeque::from_iter(queue), None, &handler, services).await;
    shutdown.send_replace(ShutdownPhase::Cancelling);

    let seen = tally.seen.lock().clone();
    let [seen] = seen.as_slice() else {
        bail!("the commit ran {} times", seen.len());
    };
    let (committed, flushes, confirmed) = match refusal {
        Refusal::Publishes => (true, 1, vec![0]),
        Refusal::Refuses => (false, 0, vec![]),
    };
    ensure!(
        seen.committed == committed && seen.flushes == flushes && seen.published == confirmed,
        "the commit saw {seen:?}"
    );
    let state = StateKey::new(stores.segment, Key::from("k0"));
    let count = committed_json_value(&stores.cells, state, COUNT).await?;
    ensure!(count == Some(json!(0_u8)), "the count is {count:?}");
    tally.check(1, |_| 0, |index| ids[index])
}
