//! A run settles as its messages settle alone.
//!
//! The harness drives the dispatch of each key the way a key manager does:
//! the first message alone, then each unit that `Runs` takes from the queue.
//! The stack is retry, the dedup filter with its fold, and the leaf adapter
//! with one probe batch definition.
//! The model processes each message alone, in offset order.

use std::collections::{HashSet, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use color_eyre::eyre::{Result, bail, ensure};
use crossbeam_utils::CachePadded;
use quickcheck::QuickCheck;
use serde_json::{Value, json};
use tokio::sync::watch;
use uuid::Uuid;

use super::{Alerts, process_run};
use crate::Key;
use crate::batch::tests::probe::{Log, Make, PLAIN, ProbeTables, limited};
use crate::batch::{Layout, batch, register};
use crate::codec::JsonCodec;
use crate::consumer::EventHandler;
use crate::consumer::message::{ConsumerMessageValue, UncommittedEvent, UncommittedMessage};
use crate::consumer::middleware::deduplication::{
    DedupIdentity, DeduplicationHandler, DeduplicationStore, MemoryDeduplicationStore,
    dedup_uuid_for_message,
};
use crate::consumer::middleware::providers::LeafHandler;
use crate::consumer::middleware::retry::RetryHandler;
use crate::consumer::middleware::run::{RunHandler, RunMessages};
use crate::consumer::middleware::tests::test_support::faults::retry;
use crate::consumer::middleware::tests::test_support::{
    committed_json_value, create_test_message_from, paused,
};
use crate::consumer::partition::dispatch::{Services, process_event};
use crate::consumer::partition::keyed::{Gather, Run, Runs, Singles, Unit};
use crate::consumer::partition::offsets::OffsetTracker;
use crate::consumer::partition::{ShutdownPhase, Strategy};
use crate::error::ErrorCategory;
use crate::loader::{MemoryLoader, MessageLoader};
use crate::otel::SpanRelation;
use crate::peer::response::RequestId;
use crate::peer::response::headers::{RequestDeadline, ResultRequest};
use crate::peer::router::PeerId;
use crate::state::descriptor::value_state;
use crate::state::manager::{PartitionStateManager, test_manager};
use crate::state::memory::{MemoryCellStore, MemoryCells};
use crate::state::registry::{CollectionDef, CollectionDefRegistry};
use crate::state::session::EventSession;
use crate::state::tests::cell_suite::{FailingCellStore, Poison};
use crate::state::{StateKey, StateName};
use crate::timers::TimerType;
use crate::timers::store::SegmentVersion;
use crate::timers::store::adapter::TableAdapter;
use crate::timers::store::memory::InMemoryTriggerStore;
use crate::timers::test_support::setup_timer_manager;
use leaf::{Leaf, Script, Step, Times, fire_time};

/// The trigger store of the test timer manager.
type Adapter = TableAdapter<InMemoryTriggerStore>;

/// The leaf adapter over the leaf, with its probe definition.
type Adapted = LeafHandler<Leaf, ProbeTables>;

/// The handler stack of the harness, over the dedup store `D`.
type Stack<D = MemoryDeduplicationStore> = RetryHandler<DeduplicationHandler<Adapted, D>>;

/// A queue entry of the test partition.
type Event = UncommittedEvent<Adapter, Value>;

/// The queue of each key.
type Queues = [VecDeque<Event>; KEYS as usize];

/// The count of keys in a script.
const KEYS: u8 = 3;

/// The collection that counts the settled messages of a key.
const COUNT: &str = "count";

/// The collection whose stage writes the store rejects.
const POISON: &str = "poison";

/// The dedup identity of the test partition.
const IDENTITY: DedupIdentity<'static> = DedupIdentity {
    version: "1",
    group_id: "test-group",
    topic: "test-topic",
    partition: 0,
};

/// Each key's count and timers, the dedup records, the committed offsets,
/// and the apply hooks equal the model of messages processed alone. The
/// commit hooks of each key fire in offset order, and the abort hooks of a
/// discarded run fire newest first.
///
/// Every call reads the count that the key's earlier messages settled, so
/// each call of a run reads the writes of the calls before it. The first call
/// of each message also reads the timers of the key's earlier messages. A
/// later call can see the timers of a run that split, because the work of a
/// failed attempt can land.
///
/// Stage rejections inside runs, failed calls, and refused commits and
/// rollbacks split a run, and the split loses no message's writes. A call
/// ignores a refused commit, and its message still commits alone. The store
/// can fail the first promotes of the count collection with any error
/// category, and each promote repeats until it lands. A batch object at its
/// size limit cuts a run, and the rest of the run settles as a new attempt.
#[test]
fn prop_run_settles_as_singles() {
    QuickCheck::new().quickcheck((|script| paused(run(script))) as fn(Script) -> Result<()>);
}

/// A stage rejection splits the run of the timer and the poison after the
/// run flushed the timer, as the work of a failed attempt can. The replay of
/// the timer message sees that timer, and the key still settles as singles.
#[test]
fn split_run_lands_its_timer() -> Result<()> {
    let steps = [Step::Count, Step::Timer, Step::Poison];
    paused(run(Script::one_key(&steps, 2)))
}

async fn run(script: Script) -> Result<()> {
    let raw = MemoryCellStore::new(MemoryCells::new());
    let cell = FailingCellStore::with_handle(raw.clone(), Arc::default());
    let poisoned = script.promotes.is_none();
    cell.set_poison(Some(match script.promotes {
        None => Poison::WriteProvisional(StateName::try_new(POISON)?, ErrorCategory::Permanent),
        Some((count, category)) => Poison::Limited(
            Box::new(Poison::Collection(StateName::try_new(COUNT)?, category)),
            count.into(),
        ),
    }));
    let dedup = MemoryDeduplicationStore::new();
    let segment = Uuid::new_v4();
    let manager = test_manager(
        cell,
        dedup.clone(),
        registry()?,
        segment,
        (),
        MemoryLoader::<Value>::new(),
    );
    let (_stream, timers, shutdown) = setup_timer_manager().await?;
    let shutdown_rx = shutdown.subscribe();
    let services = Services {
        shutdown_rx: &shutdown_rx,
        timer_manager: &timers,
        state_manager: &manager,
    };

    let script = Arc::new(script);
    let total = script.messages.len();
    let leaf = Leaf::new(script.clone(), None);
    let handler = stack(leaf.clone(), dedup.clone())?;

    let tracker = tracker(total);
    let (queues, ids) = events(&script, &tracker).await?;
    let runs = Runs::new(script.limit);
    for mut queue in queues {
        // The head finds its key free, so it runs alone.
        let rest = queue.split_off(queue.len().min(1));
        drain(queue, None, &handler, services).await;
        drain(rest, runs, &handler, services).await;
    }

    let last = i64::try_from(total)? - 1;
    ensure!(
        tracker.shutdown().await == Some(last),
        "an offset never committed"
    );
    let Model {
        counts,
        scheduled,
        settled,
        visible,
        recorded,
    } = model(&script, &ids, poisoned);
    for (index, id) in ids.iter().enumerate() {
        ensure!(
            dedup.exists(*id).await? == recorded.contains(id),
            "message {index}: the dedup record differs"
        );
    }
    for (key, count) in counts.iter().enumerate() {
        let name: Key = Arc::from(format!("k{key}"));
        let state = StateKey::new(segment, name.clone());
        let stored = committed_json_value(&raw, state, COUNT).await?;
        let expected = (*count > 0).then(|| json!(count));
        ensure!(
            stored == expected,
            "key {key}: count {stored:?}, model {expected:?}"
        );
        let mut stored = timers
            .scheduled_times(&name, TimerType::Application)
            .await?;
        stored.sort_unstable();
        ensure!(
            stored == scheduled[key],
            "key {key}: timers {stored:?}, model {:?}",
            scheduled[key]
        );
    }
    check_leaf(&leaf, &script, &settled, &visible)?;
    shutdown.send_replace(ShutdownPhase::Cancelling);
    Ok(())
}

/// Checks what each call of `leaf` read against the model's `settled`
/// counts, and what each first call read against the `visible` timers. Also
/// checks that each call got one apply hook, that each commit step committed,
/// that the commit hooks of each key fire in offset order, and that the abort
/// hooks of a discarded run fire newest first.
fn check_leaf(leaf: &Leaf, script: &Script, settled: &[i64], visible: &[Times]) -> Result<()> {
    for &(index, read) in leaf.reads.lock().iter() {
        ensure!(
            read == settled[index],
            "message {index} read {read}, model {}",
            settled[index]
        );
    }
    for (index, read) in leaf.timers.lock().iter() {
        ensure!(
            *read == visible[*index],
            "message {index} read the timers {read:?}, model {:?}",
            visible[*index]
        );
    }
    let (calls, hooks) = (
        leaf.calls.load(Ordering::SeqCst),
        leaf.hooks.load(Ordering::SeqCst),
    );
    ensure!(calls == hooks, "{calls} calls got {hooks} apply hooks");
    let committed = leaf.committed.lock();
    for (index, _) in
        (script.messages.iter().enumerate()).filter(|(_, (_, step))| *step == Step::Commit)
    {
        ensure!(
            committed.contains(&index),
            "message {index}: no mid-handler commit returned Ok"
        );
    }
    let commits = leaf.commits.lock();
    for key in 0..KEYS {
        let order = commits
            .iter()
            .filter(|&&index| script.messages[index].0 == key);
        ensure!(
            order.is_sorted_by(|earlier, later| earlier < later),
            "key {key}: the commit hooks {commits:?} are not in offset order"
        );
    }
    let aborts = leaf.aborts.lock();
    ensure!(
        aborts
            .windows(2)
            .all(|pair| pair[0].0 != pair[1].0 || pair[0].1 > pair[1].1),
        "the abort hooks {aborts:?} of a run are not newest first"
    );
    Ok(())
}

/// What the messages of a script leave when each processes alone, in
/// offset order.
struct Model {
    /// The count of each key.
    counts: [i64; KEYS as usize],
    /// The application timers of each key.
    scheduled: [Times; KEYS as usize],
    /// The count that each message reads.
    settled: Vec<i64>,
    /// The timers that each message reads.
    visible: Vec<Times>,
    /// The dedup ids with a record.
    recorded: HashSet<Uuid>,
}

/// The model of `script`, whose messages have the dedup `ids`. A message
/// whose id has a record is a duplicate and does nothing. With `poisoned`,
/// the stage of a poison step fails, so it records nothing.
fn model(script: &Script, ids: &[Uuid], poisoned: bool) -> Model {
    let total = script.messages.len();
    let mut model = Model {
        counts: [0; KEYS as usize],
        scheduled: [const { Vec::new() }; KEYS as usize],
        settled: Vec::with_capacity(total),
        visible: Vec::with_capacity(total),
        recorded: HashSet::with_capacity(total),
    };
    for (index, &(key, step)) in script.messages.iter().enumerate() {
        let key = usize::from(key);
        model.settled.push(model.counts[key]);
        model.visible.push(model.scheduled[key].clone());
        if model.recorded.contains(&ids[index]) {
            continue;
        }
        if step != Step::Poison || !poisoned {
            model.recorded.insert(ids[index]);
        }
        match step {
            Step::Count | Step::Heals(_) | Step::Commit | Step::Repeat => model.counts[key] += 1,
            Step::Timer => model.scheduled[key].push(fire_time(index)),
            _ => {}
        }
    }
    model
}

/// The registry of the count and the poison collections.
fn registry() -> Result<Arc<CollectionDefRegistry>> {
    let mut registry = CollectionDefRegistry::default();
    for name in [COUNT, POISON] {
        registry.register(&value_state::<JsonCodec>(name), CollectionDef::new(None))?;
    }
    Ok(Arc::new(registry))
}

/// The handler stack over `leaf`, with the dedup `store`.
fn stack<D: DeduplicationStore>(leaf: Leaf, store: D) -> Result<Stack<D>> {
    retry(DeduplicationHandler {
        inner: adapt(leaf)?,
        store,
    })
}

/// The leaf adapter over `leaf`, with the probe definition of its script.
fn adapt(leaf: Leaf) -> Result<Adapted> {
    let script = leaf.script.batch.unwrap_or(PLAIN);
    let definition = limited(script, batch(Make::new(0, script, &Log::default())));
    let layout = Layout::alone(1);
    let (handle, tables, _lanes) = register(definition, layout)?;
    let leaf = leaf.holding(handle);
    Ok(LeafHandler::with_tables(
        leaf,
        tables,
        (),
        layout.lane_limit,
    ))
}

/// An offset tracker for `total` messages.
fn tracker(total: usize) -> OffsetTracker {
    let version = Arc::new(CachePadded::new(AtomicUsize::new(0)));
    OffsetTracker::new(
        "test-topic".into(),
        0,
        total + 1,
        Duration::from_secs(5),
        version,
    )
}

/// One uncommitted message for each message of `script` in its key's queue,
/// and the dedup ids in offset order. A message's event id names its own
/// offset, and a repeat takes the event id of its key's previous message.
async fn events(script: &Script, tracker: &OffsetTracker) -> Result<(Queues, Vec<Uuid>)> {
    let mut queues = Queues::default();
    let mut ids = Vec::with_capacity(script.messages.len());
    let mut roots = [None; KEYS as usize];
    for (offset, &(key, step)) in script.messages.iter().enumerate() {
        let root = &mut roots[usize::from(key)];
        let id = match (step, *root) {
            (Step::Repeat, Some(previous)) => previous,
            _ => offset,
        };
        *root = Some(id);
        let offset = i64::try_from(offset)?;
        let message = create_test_message_from(ConsumerMessageValue {
            key: Arc::from(format!("k{key}")),
            offset,
            payload: json!({ "id": format!("e{id}") }),
            request: (step == Step::Request).then(request),
            ..Default::default()
        })?;
        ids.push(dedup_uuid_for_message(IDENTITY, &message));
        let message = message.into_uncommitted(tracker.take(offset).await?);
        queues[usize::from(key)].push_back(UncommittedEvent::Message(message));
    }
    Ok((queues, ids))
}

/// The result request of a [`Step::Request`] message.
fn request() -> ResultRequest {
    let (id, peer) = (RequestId::from_bytes([0; 16]), PeerId::from_bytes([0; 16]));
    ResultRequest::new(id, peer, RequestDeadline::from_unix_micros(0))
}

/// The run that a limit of `limit` gathers from the head of `queue`.
fn one_run(mut queue: VecDeque<Event>, limit: usize) -> Result<Run<UncommittedMessage<Value>>> {
    let (Some(runs), Some(head)) = (Runs::new(limit), queue.pop_front()) else {
        bail!("a limit of {limit} forms no run");
    };
    let Unit::Run(run) = runs.gather(head, &mut queue) else {
        bail!("the queue formed no run");
    };
    Ok(run)
}

/// The messages of one run of `count` counting messages of one key.
///
/// # Errors
///
/// Returns an error when the messages form no run.
pub(crate) async fn run_messages(count: usize) -> Result<RunMessages<Value>> {
    script_run(&Script::one_key(&vec![Step::Count; count], count)).await
}

/// The messages of the run that the messages of `script` form.
async fn script_run(script: &Script) -> Result<RunMessages<Value>> {
    let count = script.messages.len();
    let ([queue, ..], _ids) = events(script, &tracker(count)).await?;
    let run = one_run(queue, script.limit)?;
    let (_phase, shutdown) = watch::channel(ShutdownPhase::Running);
    Ok(RunMessages::new(run, IDENTITY, shutdown))
}

/// Processes one key's queue: each unit that `runs` takes from the queue, or
/// each event alone without `runs`.
async fn drain<T, M>(
    mut queue: VecDeque<Event>,
    runs: Option<Runs>,
    handler: &T,
    services: Services<'_, Adapter, M>,
) where
    T: RunHandler<Payload = Value> + EventHandler<Payload = Value>,
    M: PartitionStateManager<Session: EventSession<Loader: MessageLoader<Payload = Value>>>,
{
    let alerts = Alerts::default();
    while let Some(head) = queue.pop_front() {
        let unit = match runs {
            Some(runs) => runs.gather(head, &mut queue),
            None => Unit::One(head),
        };
        match unit {
            Unit::One(event) => {
                Box::pin(process_event(
                    event,
                    handler,
                    services,
                    IDENTITY,
                    SpanRelation::default(),
                ))
                .await;
            }
            Unit::Run(run) => {
                Box::pin(process_run(run, handler, services, IDENTITY, &alerts)).await;
            }
        }
    }
}

/// `Singles` and a run limit below 2 keep the V4 layout. Runs raise it to V5.
#[test]
fn layout_follows_the_run_limit() {
    assert_eq!(Strategy::<Stack>::layout(Singles), SegmentVersion::V4);
    for limit in 0..=128 {
        let expected = if limit > 1 {
            SegmentVersion::V5
        } else {
            SegmentVersion::V4
        };
        assert_eq!(Strategy::<Stack>::layout(Runs::new(limit)), expected);
    }
}

mod crash;
mod gates;
mod leaf;
mod shutdown;
