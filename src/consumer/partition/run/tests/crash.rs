//! A run whose settle stops in its records keeps every message's id.
//!
//! The first owner settles a run. The record of one id stalls, and then the
//! run's future drops, as at a crash. A drain can cut the run first.
//!
//! A clean run records its ids in offset order, so it stops at the stalled id
//! and leaves a prefix. A run that promoted records its ids concurrently, so
//! every other id of its calls succeeds.
//!
//! The next owner admits the key, or its first run admits it. After a
//! promote, the Committed row lists the ids of the calls, so admission records
//! each of them, and the run's writes stay committed. A clean run has no
//! Committed row, so its prefix stays. The next owner then gets every message
//! again, and processes them without runs or in runs.
//!
//! A crash after a checkpoint's promote keeps its writes. In a run, a whole
//! checkpoint at message k completes messages 1 to k − 1 and never the
//! current message. The record of one completed id can stall. Admission then
//! records it from the Committed row.

use std::collections::VecDeque;
use std::future::pending;
use std::sync::Arc;
use std::time::Duration;

use color_eyre::eyre::{Result, ensure};
use quickcheck::QuickCheck;
use serde_json::{Value, from_value, json};
use tokio::sync::watch;
use tokio::time::timeout;
use uuid::Uuid;

use super::leaf::fire_time;
use super::shutdown::Signal;
use super::{
    Adapter, COUNT, Event, IDENTITY, Leaf, Script, Step, drain, events, one_run, registry, stack,
    tracker,
};
use crate::Key;
use crate::consumer::EventHandler;
use crate::consumer::message::{ConsumerMessage, UncommittedEvent};
use crate::consumer::middleware::deduplication::{DeduplicationStore, MemoryDeduplicationStore};
use crate::consumer::middleware::run::RunHandler;
use crate::consumer::middleware::tests::test_support::{committed_json_value, paused};
use crate::consumer::partition::ShutdownPhase;
use crate::consumer::partition::Stop;
use crate::consumer::partition::dispatch::Services;
use crate::consumer::partition::keyed::Runs;
use crate::consumer::partition::run::process_run;
use crate::error::RetryAlert;
use crate::loader::{MemoryLoader, MessageLoader};
use crate::state::StateKey;
use crate::state::manager::{Admission, PartitionStateManager, test_manager};
use crate::state::memory::{MemoryCellStore, MemoryCells};
use crate::state::session::EventSession;
use crate::timers::TimerType;
use crate::timers::test_support::setup_timer_manager;

/// A dedup store whose insert of the `blocked` id never finishes.
#[derive(Clone)]
struct Stalled {
    inner: MemoryDeduplicationStore,
    blocked: Uuid,
}

impl DeduplicationStore for Stalled {
    type Error = <MemoryDeduplicationStore as DeduplicationStore>::Error;

    async fn exists(&self, id: Uuid) -> Result<bool, Self::Error> {
        self.inner.exists(id).await
    }

    async fn insert(&self, id: Uuid) -> Result<(), Self::Error> {
        if id == self.blocked {
            pending::<()>().await;
        }
        self.inner.insert(id).await
    }
}

/// A run of `length` messages drains at call `ran`, and the record of id
/// `recorded` stalls. Before admission, a clean run holds the ids before the
/// stalled one, and a run that wrote holds every other id of its calls.
///
/// After the next owner's admission, the id of each call of a run that wrote
/// is in the dedup store, and no other id is. A clean run keeps its recorded
/// prefix. A second admission changes nothing. After the next owner processes
/// the messages again, with `runs` or without, every id has a record and each
/// message counted once. Without `admits`, the next owner's first dispatch
/// admits the key.
#[test]
fn prop_crashed_run_records_every_id() {
    fn property(length: u8, ran: u8, recorded: u8, flags: [bool; 3]) -> Result<()> {
        let length = usize::from(length % 7 + 2);
        let ran = usize::from(ran) % length + 1;
        let recorded = usize::from(recorded) % ran;
        paused(crash(length, ran, recorded, flags))
    }
    QuickCheck::new().quickcheck(property as fn(u8, u8, u8, [bool; 3]) -> Result<()>);
}

async fn crash(
    length: usize,
    ran: usize,
    recorded: usize,
    [clean, runs, admits]: [bool; 3],
) -> Result<()> {
    let raw = MemoryCellStore::new(MemoryCells::new());
    let dedup = MemoryDeduplicationStore::new();
    let segment = Uuid::new_v4();
    let step = if clean { Step::Pass } else { Step::Count };
    let script = Arc::new(Script::one_key(&vec![step; length], length));
    let tracker = tracker(length);
    let ([queue, ..], ids) = events(&script, &tracker).await?;
    let stalled = Stalled {
        inner: dedup.clone(),
        blocked: ids[recorded],
    };
    let first = owner(&raw, stalled.clone(), segment)?;
    let (_stream, timers, shutdown) = setup_timer_manager().await?;
    let shutdown = Arc::new(shutdown);
    let shutdown_rx = shutdown.subscribe();
    let signal = Signal {
        at: ran,
        phase: ShutdownPhase::Draining,
        shutdown: shutdown.clone(),
    };
    let handler = stack(Leaf::new(script.clone(), Some(signal)), stalled)?;
    let run = one_run(queue, length)?;
    let services = Services {
        shutdown_rx: &shutdown_rx,
        timer_manager: &timers,
        state_manager: &first,
        stop: &Stop::new("test-topic".into(), 0),
    };
    let alert = RetryAlert::default();
    let process = Box::pin(process_run(run, &handler, services, IDENTITY, &alert));
    let stalled = timeout(Duration::from_secs(600), process).await.is_err();
    ensure!(stalled, "the run settled through a stalled record");

    let next = owner(&raw, dedup.clone(), segment)?;
    // A clean run promoted nothing, so admission keeps the recorded prefix.
    let (kept, expected) = (
        if clean { recorded } else { ran },
        (!clean).then(|| json!((0..ran).collect::<Vec<_>>())),
    );
    let before = |index| index < kept && index != recorded;
    check_ids(&dedup, &ids, before, "before admission").await?;
    let state = StateKey::new(segment, Arc::from("k0"));
    let (_running, next_rx) = watch::channel(ShutdownPhase::Running);
    for admission in (0..2_u8).filter(|_| admits) {
        let admitted = next.admit(Arc::from("k0"), &timers, &next_rx).await;
        ensure!(
            admitted == Admission::Fresh,
            "admission {admission}: {admitted:?}"
        );
        let after = |index| index < kept;
        check_ids(&dedup, &ids, after, &format!("admission {admission}")).await?;
        let count = committed_json_value(&raw, state.clone(), COUNT).await?;
        ensure!(
            count == expected,
            "admission {admission}: count {count:?}, expected {expected:?}"
        );
    }

    let services = Services {
        shutdown_rx: &next_rx,
        timer_manager: &timers,
        state_manager: &next,
        stop: &Stop::new("test-topic".into(), 0),
    };
    let limit = Runs::new(length).filter(|_| runs);
    let handler = stack(Leaf::new(script.clone(), None), dedup.clone())?;
    redeliver(&script, limit, &handler, services).await?;
    check_ids(&dedup, &ids, |index| index < length, "the next owner").await?;
    let count = committed_json_value(&raw, state, COUNT).await?;
    ensure!(
        count == (!clean).then(|| json!((0..length).collect::<Vec<_>>())),
        "the next owner: count {count:?}"
    );
    shutdown.send_replace(ShutdownPhase::Cancelling);
    Ok(())
}

/// Message `crash` of one key checkpoints its count, or with `whole` its
/// attempt, and then never returns. With `runs`, all messages form one run,
/// and the record of the id of message `stalled` never finishes. Without
/// `runs`, each message processes alone.
///
/// Before admission, the count lists the messages up to the crash, and the
/// key holds the timer that the crashed message scheduled. Without `runs`,
/// the earlier messages settled. In a run, a whole checkpoint recorded the ids
/// of the earlier calls except the stalled one, and a collection checkpoint
/// recorded none.
///
/// Admission records the stalled id, and never the id of the crashed message
/// or a later one. A second admission changes nothing. After the next owner
/// processes the messages again, every id has a record. A message that the
/// next owner processes again counts twice only when its write is committed.
/// Without `runs`, `stalled` has no effect. The crash releases the permit
/// of each message that it dispatched, though a clone of the message lives.
#[test]
fn prop_crashed_checkpoint_keeps_its_writes() {
    fn property(length: u8, crash: u8, stalled: u8, flags: [bool; 3]) -> Result<()> {
        let [_, runs, _] = flags;
        let length = usize::from(length % 7 + if runs { 2 } else { 1 });
        let crash = usize::from(crash) % length;
        let stalled = usize::from(stalled) % (crash + 1);
        paused(crash_checkpoint(length, crash, stalled, flags))
    }
    QuickCheck::new().quickcheck(property as fn(u8, u8, u8, [bool; 3]) -> Result<()>);
}

async fn crash_checkpoint(
    length: usize,
    crash: usize,
    stalled: usize,
    [whole, runs, admits]: [bool; 3],
) -> Result<()> {
    let raw = MemoryCellStore::new(MemoryCells::new());
    let dedup = MemoryDeduplicationStore::new();
    let segment = Uuid::new_v4();
    let mut steps = vec![Step::Count; length];
    steps[crash] = Step::Crash { whole };
    let script = Arc::new(Script::one_key(&steps, length));
    let tracker = tracker(length);
    let ([queue, ..], ids) = events(&script, &tracker).await?;
    let clones = messages(&queue);
    let blocking = Stalled {
        inner: dedup.clone(),
        blocked: if runs { ids[stalled] } else { Uuid::nil() },
    };
    let first = owner(&raw, blocking.clone(), segment)?;
    let (_stream, timers, shutdown) = setup_timer_manager().await?;
    let handler = stack(Leaf::new(script.clone(), None), blocking)?;
    let services = Services {
        shutdown_rx: &shutdown.subscribe(),
        timer_manager: &timers,
        state_manager: &first,
        stop: &Stop::new("test-topic".into(), 0),
    };
    let alert = RetryAlert::default();
    let process = async {
        if runs {
            let run = one_run(queue, length)?;
            Box::pin(process_run(run, &handler, services, IDENTITY, &alert)).await;
        } else {
            drain(queue, None, &handler, services).await;
        }
        Ok::<_, color_eyre::Report>(())
    };
    let crashed = timeout(Duration::from_secs(600), process).await.is_err();
    ensure!(crashed, "the crashed message returned");
    // A run dispatches every message. Without `runs`, the messages after the
    // crash wait in the queue.
    for (index, clone) in clones.iter().enumerate() {
        let dispatched = runs || index <= crash;
        ensure!(
            !dispatched || clone.is_released(),
            "message {index} kept its permit after the crash"
        );
    }

    let name: Key = Arc::from("k0");
    let state = StateKey::new(segment, name.clone());
    let checkpointed: Vec<usize> = (0..=crash).collect();
    let count = listed(&raw, &state).await?;
    ensure!(count == checkpointed, "after the crash: count {count:?}");
    let scheduled = timers
        .scheduled_times(&name, TimerType::Application)
        .await?;
    ensure!(
        scheduled.contains(&fire_time(crash)),
        "the timers after the crash lack the checkpoint's timer: {scheduled:?}"
    );
    // Without `runs`, the earlier messages settled. In a run, only a whole
    // checkpoint records ids.
    let recorded = !runs || whole;
    let before = |index| recorded && index < crash && (!runs || index != stalled);
    check_ids(&dedup, &ids, before, "before admission").await?;

    let next = owner(&raw, dedup.clone(), segment)?;
    let (_running, next_rx) = watch::channel(ShutdownPhase::Running);
    for admission in (0..2_u8).filter(|_| admits) {
        let admitted = next.admit(name.clone(), &timers, &next_rx).await;
        ensure!(
            admitted == Admission::Fresh,
            "admission {admission}: {admitted:?}"
        );
        let after = |index| recorded && index < crash;
        check_ids(&dedup, &ids, after, &format!("admission {admission}")).await?;
        let count = listed(&raw, &state).await?;
        ensure!(
            count == checkpointed,
            "admission {admission}: count {count:?}"
        );
    }

    let services = Services {
        shutdown_rx: &next_rx,
        timer_manager: &timers,
        state_manager: &next,
        stop: &Stop::new("test-topic".into(), 0),
    };
    let counting = Arc::new(Script::one_key(&vec![Step::Count; length], length));
    let limit = Runs::new(length).filter(|_| runs);
    let handler = stack(Leaf::new(counting.clone(), None), dedup.clone())?;
    redeliver(&counting, limit, &handler, services).await?;
    check_ids(&dedup, &ids, |index| index < length, "the next owner").await?;
    // The next owner processes again each message without a record, on the
    // checkpointed writes. With records, only the crashed message counts
    // twice. Without them, every message up to the crash does.
    let again = if recorded { crash } else { 0 };
    let mut expected: Vec<usize> = (0..=crash).chain(again..length).collect();
    expected.sort_unstable();
    let count = listed(&raw, &state).await?;
    ensure!(
        count == expected,
        "the next owner: count {count:?}, expected {expected:?}"
    );
    shutdown.send_replace(ShutdownPhase::Cancelling);
    Ok(())
}

/// The state manager of one owner of the partition `segment`, over the cells
/// of `raw`, which outlive each owner.
pub(super) fn owner<D: DeduplicationStore>(
    raw: &MemoryCellStore,
    dedup: D,
    segment: Uuid,
) -> Result<impl PartitionStateManager<Session: EventSession<Loader: MessageLoader<Payload = Value>>>>
{
    let loader = MemoryLoader::<Value>::new();
    Ok(test_manager(
        raw.clone(),
        dedup,
        registry()?,
        segment,
        (),
        loader,
    ))
}

/// A clone of the message of each message event of `queue`. A clone shares
/// the permit of its event, so it shows when the event released it.
fn messages(queue: &VecDeque<Event>) -> Vec<ConsumerMessage<Value>> {
    queue
        .iter()
        .filter_map(|event| match event {
            UncommittedEvent::Message(message) => Some(message.message().clone()),
            _ => None,
        })
        .collect()
}

/// The sorted indices that the count of `state` lists.
async fn listed(raw: &MemoryCellStore, state: &StateKey) -> Result<Vec<usize>> {
    let count = committed_json_value(raw, state.clone(), COUNT).await?;
    let mut listed: Vec<usize> = count.map(from_value).transpose()?.unwrap_or_default();
    listed.sort_unstable();
    Ok(listed)
}

/// Delivers every message of `script` again through `handler` to the owner
/// of `services`, as after a crash before any offset commit. It processes
/// them alone, or in runs up to `runs`, so a run can be the key's first
/// dispatch. Checks that every offset commits.
pub(super) async fn redeliver<T, M>(
    script: &Arc<Script>,
    runs: Option<Runs>,
    handler: &T,
    services: Services<'_, Adapter, M>,
) -> Result<()>
where
    T: RunHandler<Payload = Value> + EventHandler<Payload = Value>,
    M: PartitionStateManager<Session: EventSession<Loader: MessageLoader<Payload = Value>>>,
{
    let total = script.messages.len();
    let tracker = tracker(total);
    let ([queue, ..], _ids) = events(script, &tracker).await?;
    drain(queue, runs, handler, services).await;
    ensure!(
        tracker.shutdown().await == Some(i64::try_from(total)? - 1),
        "the next owner left an offset uncommitted"
    );
    Ok(())
}

/// Checks that `dedup` holds exactly the ids of `ids` whose index satisfies
/// `kept`.
async fn check_ids(
    dedup: &MemoryDeduplicationStore,
    ids: &[Uuid],
    kept: impl Fn(usize) -> bool,
    when: &str,
) -> Result<()> {
    for (index, id) in ids.iter().enumerate() {
        ensure!(
            dedup.exists(*id).await? == kept(index),
            "{when}: id {index} differs from the expected set"
        );
    }
    Ok(())
}
