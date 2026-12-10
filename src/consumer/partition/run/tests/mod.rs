//! A run settles as its messages settle alone.
//!
//! The harness drives the dispatch of each key as a key manager does. The
//! first message runs alone. Then each unit that `Runs` takes from the queue
//! runs.
//! The stack is retry, the dedup filter with its fold, and the leaf handler
//! with one probe batch definition and the respond layer.
//! The model processes each message alone, in offset order.

use std::collections::VecDeque;
use std::convert::Infallible;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::time::Duration;

use color_eyre::eyre::{Result, bail, ensure};
use crossbeam_utils::CachePadded;
use quickcheck::QuickCheck;
use serde_json::{Value, json};
use tokio::sync::mpsc::UnboundedReceiver;
use tokio::sync::watch;
use uuid::Uuid;

use super::process_run;
use crate::Key;
use crate::batch::tests::probe::{Log, Make, PLAIN, ProbeTables, limited};
use crate::batch::{BatchSettings, batch, register};
use crate::codec::{Codec, JsonCodec};
use crate::consumer::EventHandler;
use crate::consumer::message::{ConsumerMessageValue, UncommittedEvent, UncommittedMessage};
use crate::consumer::middleware::deduplication::{
    DedupIdentity, DeduplicationHandler, DeduplicationStore, MemoryDeduplicationStore,
    dedup_uuid_for_message,
};
use crate::consumer::middleware::providers::LeafHandler;
use crate::consumer::middleware::respond::respond;
use crate::consumer::middleware::retry::RetryHandler;
use crate::consumer::middleware::run::{RunHandler, RunMessages};
use crate::consumer::middleware::tests::test_support::faults::retry;
use crate::consumer::middleware::tests::test_support::{
    committed_json_value, create_answering_message, paused,
};
use crate::consumer::partition::dispatch::{Services, process_event};
use crate::consumer::partition::keyed::{Gather, Run, Runs, Singles, Unit};
use crate::consumer::partition::offsets::OffsetTracker;
use crate::consumer::partition::{ShutdownPhase, Strategy};
use crate::error::{ErrorCategory, RetryAlert};
use crate::loader::{MemoryLoader, MessageLoader};
use crate::otel::SpanRelation;
use crate::peer::response::RequestId;
use crate::peer::response::frame::FrameResult;
use crate::peer::response::frame::tests::decode_frame;
use crate::peer::response::headers::{Awaited, RequestDeadline, RequestHeaders, ResultRequest};
use crate::peer::router::loopback::{Delivery, TestRouter, collect_deliveries, peer};
use crate::state::descriptor::value_state;
use crate::state::manager::{PartitionStateManager, test_manager};
use crate::state::memory::{MemoryCellStore, MemoryCells};
use crate::state::registry::{CollectionDef, CollectionDefRegistry};
use crate::state::session::EventSession;
use crate::state::tests::cell_suite::{FailingCellStore, Poison};
use crate::state::{StateKey, StateName};
use crate::subsystem::SubsystemName;
use crate::timers::TimerType;
use crate::timers::store::SegmentVersion;
use crate::timers::store::adapter::TableAdapter;
use crate::timers::store::memory::InMemoryTriggerStore;
use crate::timers::test_support::setup_timer_manager;
use leaf::{Leaf, Script, Step};
use model::{check_answers, check_count, check_leaf, model};

/// The trigger store of the test timer manager.
type Adapter = TableAdapter<InMemoryTriggerStore>;

/// The leaf handler over the leaf, with its probe definition.
type Adapted = LeafHandler<Leaf, ProbeTables>;

/// The handler stack of the harness, over the dedup store `D`.
type Stack<D = MemoryDeduplicationStore> = RetryHandler<DeduplicationHandler<Adapted, D>>;

/// A queue entry of the test partition.
type Event = UncommittedEvent<Adapter, Value>;

/// The queue of each key.
type Queues = [VecDeque<Event>; KEYS as usize];

/// The count of keys in a script.
const KEYS: u8 = 3;

/// The subsystem that the harness answers for.
const READER: &str = "reader";

/// The collection that lists the indices of a key's settled messages.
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
/// discarded run fire newest first. Each requesting message that the model
/// processes gets an answer with the output of its own call.
///
/// Every call reads the indices that the key's earlier messages settled, so
/// each call of a run reads the writes of the calls before it. Every call
/// reads its own write. A whole checkpoint returns only after the dedup
/// records of the key's earlier messages. The first call of each message
/// also reads the timers of the key's earlier messages. A later call can see
/// the timers of a run that split, because the work of a failed attempt can
/// persist.
///
/// Stage rejections inside runs and failed calls split a run, and the split
/// loses no message's writes. Checkpoints of both forms and rollbacks run
/// inside runs. A split after a checkpoint processes the messages that it
/// did not complete again, on the committed writes, so those can count
/// twice. The store can fail the first promotes of the count collection with
/// any error category, and each promote repeats until it succeeds. A batch
/// object at its size limit cuts a run, and the rest of the run settles as a
/// new attempt.
#[test]
fn prop_run_settles_as_singles() {
    QuickCheck::new()
        .quickcheck((|script| paused(run(script)).map(drop)) as fn(Script) -> Result<()>);
}

/// A whole checkpoint in each call of a run records only the dedup ids that
/// no earlier checkpoint of the run recorded. The head of the key settles
/// alone, and the other four messages run as one. The first checkpoint of
/// calls 2 to 4 records one id, the second checkpoint of each call records
/// none, and the run's settle records four. So the store holds eight records.
#[test]
fn run_checkpoints_record_each_id_once() -> Result<()> {
    let recorded = paused(run(Script::one_key(&[Step::Checkpoint; 5], 5)))?;
    ensure!(recorded.len() == 8, "the records were {recorded:?}");
    Ok(())
}

/// A rollback in a later call of a run keeps the writes of the earlier calls.
/// The head settles alone, and the other three messages run as one. The first
/// call of a run writes the base layer, so the rollback is in the third call.
#[test]
fn run_rollback_keeps_the_earlier_calls() -> Result<()> {
    let steps = [Step::Count, Step::Count, Step::Count, Step::Rollback];
    paused(run(Script::one_key(&steps, 3))).map(drop)
}

/// A stage rejection splits the run of the timer and the poison. The run
/// already flushed the timer, as a failed attempt can. The replay of the timer
/// message sees that timer, and the key still settles as singles.
#[test]
fn split_run_lands_its_timer() -> Result<()> {
    let steps = [Step::Count, Step::Timer, Step::Poison];
    paused(run(Script::one_key(&steps, 2))).map(drop)
}

/// A whole checkpoint sends the answers of the calls that it completes. The
/// head settles alone, and the other three messages run as one. The permanent
/// failure splits the run. The checkpoint recorded the request, so its replay
/// is a duplicate, and only the flush of the checkpoint can answer it.
#[test]
fn a_checkpoint_answers_the_calls_that_it_completes() -> Result<()> {
    let steps = [
        Step::Count,
        Step::Request,
        Step::Checkpoint,
        Step::Permanent,
    ];
    paused(run(Script::one_key(&steps, 3))).map(drop)
}

/// Runs `script` through the harness, checks it against the model, and returns
/// each dedup id that succeeded, in the order of its record.
async fn run(script: Script) -> Result<Vec<Uuid>> {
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
    let script = Arc::new(script);
    let leaf = Leaf::new(script.clone(), None);
    let dedup = leaf.dedup.clone();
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

    let total = script.messages.len();
    let (router, mut deliveries) = TestRouter::new()?;
    let handler = retry(DeduplicationHandler {
        inner: respond::<IndexCodec, _, _, _, _>(adapt(leaf.clone())?, router, reader()?),
        store: dedup.clone(),
    })?;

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
    let model = model(&script, &ids, poisoned);
    for (index, id) in ids.iter().enumerate() {
        ensure!(
            dedup.exists(*id).await? == model.recorded.contains_key(id),
            "message {index}: the dedup record differs"
        );
    }
    for (key, list) in model.lists.iter().enumerate() {
        let name: Key = Arc::from(format!("k{key}"));
        let state = StateKey::new(segment, name.clone());
        let stored = committed_json_value(&raw, state, COUNT).await?;
        check_count(key, stored, list, &model.replayable)?;
        let mut stored = timers
            .scheduled_times(&name, TimerType::Application)
            .await?;
        stored.sort_unstable();
        ensure!(
            stored == model.scheduled[key],
            "key {key}: timers {stored:?}, model {:?}",
            model.scheduled[key]
        );
    }
    check_leaf(&leaf, &script, &model)?;
    check_answers(&script, &ids, &model, &answers(&mut deliveries).await?)?;
    shutdown.send_replace(ShutdownPhase::Cancelling);
    Ok(dedup.recorded().lock().clone())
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

/// The leaf handler over `leaf`, with the probe definition of its script.
fn adapt(leaf: Leaf) -> Result<Adapted> {
    let script = leaf.script.batch.unwrap_or(PLAIN);
    let definition = limited(script, batch(Make::new(0, script, &Log::default())));
    let settings = BatchSettings::without_groups(1);
    let (handle, tables, _mergers) = register(definition, settings)?;
    let leaf = leaf.holding(handle);
    Ok(LeafHandler::with_tables(
        leaf,
        tables,
        (),
        settings.flush_budget,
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
    let responder = reader()?;
    for (offset, &(key, step)) in script.messages.iter().enumerate() {
        let root = &mut roots[usize::from(key)];
        let id = match (step, *root) {
            (Step::Repeat, Some(previous)) => previous,
            _ => offset,
        };
        *root = Some(id);
        let offset = i64::try_from(offset)?;
        let message = create_answering_message(
            ConsumerMessageValue {
                key: Arc::from(format!("k{key}")),
                offset,
                payload: json!({ "id": format!("e{id}") }),
                request: (step == Step::Request)
                    .then(|| {
                        let id = RequestId::from_bytes([u8::try_from(offset).ok()?; 16]);
                        let deadline = RequestDeadline::from_unix_micros(4_102_444_800_000_000);
                        let request = ResultRequest::new(id, peer(1), deadline);
                        RequestHeaders::new(request, Awaited::from_iter([responder.clone()]))
                    })
                    .flatten(),
                ..Default::default()
            },
            Some(&responder),
        )?;
        ids.push(dedup_uuid_for_message(IDENTITY, &message));
        let message = message.into_uncommitted(tracker.take(offset).await?);
        queues[usize::from(key)].push_back(UncommittedEvent::Message(message));
    }
    Ok((queues, ids))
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
    let alert = RetryAlert::default();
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
                Box::pin(process_run(run, handler, services, IDENTITY, &alert)).await;
            }
        }
    }
}

/// The subsystem that the harness answers for.
fn reader() -> Result<SubsystemName> {
    Ok(SubsystemName::try_new(READER)?)
}

/// Each answer that the transport recorded: the message index that its
/// request id names, and the output that it carries.
async fn answers(deliveries: &mut UnboundedReceiver<Delivery>) -> Result<Vec<(usize, usize)>> {
    let mut answers = Vec::new();
    for mut delivery in collect_deliveries(deliveries).await {
        let frame = decode_frame(&mut delivery.bytes)?;
        let FrameResult::Success(success) = frame.result else {
            bail!("a requesting call answered a failure");
        };
        let [index, ..] = frame.header.request.into_bytes();
        let output = IndexCodec.deserialize(&mut success.payload.to_vec())?;
        answers.push((usize::from(index), output));
    }
    Ok(answers)
}

/// The codec of the output of the leaf: the message index, in eight bytes.
#[derive(Default)]
struct IndexCodec;

impl Codec for IndexCodec {
    type Error = Infallible;
    type Payload = usize;

    const FORMAT_ID: &'static str = "test-index";

    fn deserialize(&mut self, buf: &mut [u8]) -> Result<usize, Infallible> {
        Ok(buf
            .iter()
            .rev()
            .fold(0_usize, |index, &byte| index << 8_u32 | usize::from(byte)))
    }

    fn serialize_ref(&mut self, payload: &usize, buf: &mut Vec<u8>) -> Result<(), Infallible> {
        buf.extend_from_slice(&payload.to_le_bytes());
        Ok(())
    }
}

/// `Singles` and a run limit below 2 keep timer segment version V4. Runs raise
/// it to V5.
#[test]
fn version_follows_the_run_limit() {
    assert_eq!(
        Strategy::<Stack>::segment_version(Singles),
        SegmentVersion::V4
    );
    for limit in 0..=128 {
        let expected = if limit > 1 {
            SegmentVersion::V5
        } else {
            SegmentVersion::V4
        };
        assert_eq!(
            Strategy::<Stack>::segment_version(Runs::new(limit)),
            expected
        );
    }
}

mod crash;
mod gates;
mod leaf;
mod model;
mod shutdown;
