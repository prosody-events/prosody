//! The identities of the records that a run of events sends, from the
//! handler to a consumer.
//!
//! A run of source messages sends records with event ids, records without
//! one, and excises to a few output keys. A failure replays a suffix of the
//! run, one message for each attempt. The broker confirms a prefix of the
//! records of each failed attempt. A consumer then reads the topic and skips
//! each record whose dedup id it already saw.

use super::{Context, commit, paused};
use crate::batch::{
    Answer, BatchAccessError, CancelSignal, EnqueueError, Outbox, Record, SendError, abort_run,
    attempt, end_run, run_call,
};
use crate::consumer::event_context::EventContext;
use crate::consumer::message::{ConsumerMessage, ConsumerMessageValue, ConsumerRecord};
use crate::consumer::middleware::deduplication::{DedupIdentity, dedup_uuid_for_record};
use crate::consumer::middleware::next_call;
use crate::consumer::middleware::run::RunIds;
use crate::consumer::middleware::tests::test_support::MockEventContext;
use crate::error::{ClassifyError, ErrorCategory};
use crate::record::RecordId;
use crate::state::descriptor::Registered;
use crate::state::marker::LaterIds;
use crate::state::session::LifecycleAccess;
use crate::state::session::sealed::{MessageMarker, StateLifecycle};
use crate::state::tests::support::UnavailableState;
use crate::{EventIdentity, Key, Topic};
use color_eyre::eyre::{Report, Result, ensure};
use parking_lot::Mutex;
use quickcheck::{Arbitrary, Gen, QuickCheck, TestResult};
use serde_json::{Value, json};
use std::collections::{BTreeMap, HashSet};
use std::future::ready;
use std::sync::Arc;
use std::time::Duration;
use thiserror::Error;
use tokio::sync::Semaphore;
use tracing::Span;
use uuid::Uuid;

/// The output topic of every record.
const TOPIC: &str = "out";

/// The count of output keys.
const KEYS: u8 = 3;

/// The dedup coordinates of the consumer of the output topic.
const READER: DedupIdentity<'static> = DedupIdentity {
    version: "1",
    group_id: "reader",
    topic: TOPIC,
    partition: 0,
};

/// What one send of a handler holds.
#[derive(Clone, Copy, Debug)]
enum Kind {
    /// A payload with an event id.
    Event,
    /// A payload without an event id.
    Plain,
    /// An excise, which has no payload.
    Excise,
}

/// A run, and the failures that replay a suffix of it.
#[derive(Clone, Debug)]
struct Case {
    /// The sends of each message of the run, in offset order: the output key
    /// and the kind.
    messages: Vec<Vec<(u8, Kind)>>,
    /// The call of the run that commits. The commit completes the messages
    /// before it, so they do not replay.
    commit: Option<usize>,
    /// The records that the broker confirms in the run. `None` confirms each
    /// record, and the run still replays, as after a failed source commit.
    confirms: Option<u8>,
    /// The records that the broker confirms in each failed attempt of a
    /// replayed message, by message.
    retries: Vec<Vec<u8>>,
}

/// A model broker with one partition. It confirms a budget of records, and
/// each later delivery fails.
#[derive(Clone, Default)]
struct Broker(Arc<Mutex<Partition>>);

#[derive(Default)]
struct Partition {
    budget: Option<usize>,
    /// The confirmed records in offset order: the key, the payload, and the
    /// identity header.
    log: Vec<(Key, Option<Value>, RecordId)>,
}

/// A record that the broker did not confirm.
#[derive(Debug, Error)]
enum Lost {
    #[error("the broker lost the record")]
    Delivery,
    #[error("the payload did not serialize")]
    Payload,
}

impl Arbitrary for Kind {
    fn arbitrary(g: &mut Gen) -> Self {
        *g.choose(&[Self::Event, Self::Event, Self::Plain, Self::Excise])
            .unwrap_or(&Self::Event)
    }
}

impl Arbitrary for Case {
    fn arbitrary(g: &mut Gen) -> Self {
        let messages = 1 + usize::arbitrary(g) % 4;
        let send = |g: &mut Gen| (u8::arbitrary(g) % KEYS, Kind::arbitrary(g));
        let sends = |g: &mut Gen| (0..usize::arbitrary(g) % 5).map(|_| send(g)).collect();
        let budget = |g: &mut Gen| u8::arbitrary(g) % 8;
        let retries = |g: &mut Gen| (0..usize::arbitrary(g) % 3).map(|_| budget(g)).collect();
        Self {
            messages: (0..messages).map(|_| sends(g)).collect(),
            commit: bool::arbitrary(g).then(|| usize::arbitrary(g) % messages),
            confirms: bool::arbitrary(g).then(|| budget(g)),
            retries: (0..messages).map(|_| retries(g)).collect(),
        }
    }

    fn shrink(&self) -> Box<dyn Iterator<Item = Self>> {
        let parts = (self.messages.clone(), self.confirms, self.retries.clone());
        let commit = self.commit;
        Box::new(
            parts
                .shrink()
                // A shrunk case keeps one retry list per message and a
                // commit within the messages.
                .filter(move |(messages, _, retries)| {
                    let calls = messages.len();
                    calls > 0 && retries.len() == calls && commit.is_none_or(|at| at < calls)
                })
                .map(move |(messages, confirms, retries)| Self {
                    messages,
                    commit,
                    confirms,
                    retries,
                }),
        )
    }
}

impl Broker {
    /// Confirms the next `budget` records, or each record with `None`.
    fn confirm(&self, budget: Option<u8>) {
        self.0.lock().budget = budget.map(usize::from);
    }

    fn log(&self) -> Vec<(Key, Option<Value>, RecordId)> {
        self.0.lock().log.clone()
    }
}

impl Outbox<Value> for Broker {
    type Error = Lost;
    type SendError = SendError<Lost>;

    fn hold(
        &self,
        topic: Topic,
        key: &str,
        id: RecordId,
        payload: Value,
    ) -> Result<Record, Self::SendError> {
        let id = RecordId::of(payload.event_id(), id);
        let bytes =
            serde_json::to_vec(&payload).map_err(|_| SendError::Serialization(Lost::Payload))?;
        Ok(Record::new(topic, key, Some(bytes.into()), id))
    }

    fn excise(&self, topic: Topic, key: &str, id: RecordId) -> Result<Record, BatchAccessError> {
        Ok(Record::new(topic, key, None, id))
    }

    fn send_timeout(&self) -> Option<Duration> {
        None
    }

    fn enqueue<'a>(
        &'a self,
        record: &'a Record,
        _span: &Span,
    ) -> Result<impl Future<Output = Result<(), Lost>> + Send + 'a, EnqueueError<Lost>> {
        let mut partition = self.0.lock();
        if let Some(budget) = &mut partition.budget {
            let Some(left) = budget.checked_sub(1) else {
                return Ok(ready(Err(Lost::Delivery)));
            };
            *budget = left;
        }
        let payload = record.payload.as_deref().map(serde_json::from_slice);
        let payload = payload
            .transpose()
            .map_err(|_| EnqueueError::Failed(Lost::Payload))?;
        let entry = (record.key.clone(), payload, record.id.clone());
        partition.log.push(entry);
        Ok(ready(Ok(())))
    }

    fn stopped(&self) -> Lost {
        Lost::Delivery
    }

    fn answer(
        &self,
        _answer: Answer,
        _cancel: CancelSignal<'_>,
    ) -> impl Future<Output = ()> + Send {
        ready(())
    }
}

impl ClassifyError for Lost {
    fn classify_error(&self) -> ErrorCategory {
        match self {
            Self::Delivery => ErrorCategory::Transient,
            Self::Payload => ErrorCategory::Permanent,
        }
    }
}

/// A replay of a run ends with the records of each key in send order, at most
/// once each, after a consumer skips the duplicates.
///
/// The checks:
/// - The last record of each key on the topic is the last record that the
///   handlers sent for it.
/// - The records of each key that a consumer applies are the records that
///   the handlers sent for it, once each, in send order.
#[test]
fn prop_replays_keep_the_last_record() {
    QuickCheck::new().quickcheck((|case| paused(replay(case))) as fn(Case) -> TestResult);
}

/// Runs `case`, replays its suffix, and checks the topic.
async fn replay(case: Case) -> Result<()> {
    let ids: Vec<_> = (1..=case.messages.len() as u128)
        .map(Uuid::from_u128)
        .collect();
    let payloads = payloads(&case.messages);
    let broker = Broker::default();

    broker.confirm(case.confirms);
    let completed = run(&case, &ids, &payloads, &broker).await?;
    for index in completed..case.messages.len() {
        let mut state = UnavailableState::new().with_marker(MessageMarker::new(ids[index]));
        let retries = case.retries[index].iter().map(|&budget| Some(budget));
        for budget in retries.chain([None]) {
            broker.confirm(budget);
            let context: Context = MockEventContext::new().with_session(state.clone());
            let sent = &payloads[index];
            let result = attempt(
                &(),
                &broker,
                Duration::ZERO,
                false,
                context,
                |holding| async move { send_all(&holding, sent) },
            )
            .await;
            if result.is_ok() {
                break;
            }
            state = state.next_attempt().await;
        }
    }
    check(&broker.log(), &payloads)
}

/// Runs the messages of `case` as one run, and returns the count of messages
/// that a commit completed.
async fn run(
    case: &Case,
    ids: &[Uuid],
    payloads: &[Vec<(Key, Option<Value>)>],
    broker: &Broker,
) -> Result<usize> {
    let context: Context = MockEventContext::new().with_session(UnavailableState::new());
    let session = context.state(Registered::new(LifecycleAccess))?;
    session
        .attempt_view()
        .run_view()
        .open_run(&RunIds::of(ids[0], &ids[1..]));

    let mut completed = 0;
    for (index, sent) in payloads.iter().enumerate() {
        if index > 0 {
            next_call(&context).await;
        }
        let commits = case.commit == Some(index);
        let called = run_call(&(), broker, context.clone(), |holding| async move {
            send_all(&holding, sent)?;
            if commits {
                commit(&holding).await?;
            }
            Ok::<_, Report>(())
        })
        .await;
        if called.is_err() {
            abort_run(&(), &context).await;
            return Ok(completed);
        }
        if commits {
            completed = index;
        }
    }
    let list = LaterIds::default();
    let ended =
        end_run::<_, _, _, _, Report>(&(), broker, Duration::ZERO, false, context, list, ());
    drop(ended.await);
    Ok(completed)
}

/// The record of each send, by message: its key, and its payload or `None`
/// for an excise. Each payload has a distinct tag, and a payload with an
/// event id has a distinct id.
fn payloads(messages: &[Vec<(u8, Kind)>]) -> Vec<Vec<(Key, Option<Value>)>> {
    let mut tag = 0_u32;
    let mut record = |&(key, kind): &(u8, Kind)| {
        tag += 1;
        let payload = match kind {
            Kind::Event => Some(json!({ "tag": tag, "id": format!("event-{tag}") })),
            Kind::Plain => Some(json!({ "tag": tag })),
            Kind::Excise => None,
        };
        (Key::from(key.to_string()), payload)
    };
    let sends = |sends: &Vec<(u8, Kind)>| sends.iter().map(&mut record).collect();
    messages.iter().map(sends).collect()
}

/// Sends each record of `sent` through `context`.
fn send_all<C>(context: &C, sent: &[(Key, Option<Value>)]) -> Result<()>
where
    C: EventContext<Payload = Value>,
{
    for (key, payload) in sent {
        match payload {
            Some(payload) => context
                .send(TOPIC.into(), key, payload.clone())
                .map_err(|error| Report::msg(error.to_string()))?,
            None => context.excise(TOPIC.into(), key)?,
        }
    }
    Ok(())
}

/// Checks the topic `log` against the records that the handlers sent.
fn check(
    log: &[(Key, Option<Value>, RecordId)],
    payloads: &[Vec<(Key, Option<Value>)>],
) -> Result<()> {
    let mut sent = BTreeMap::<&Key, Vec<&Option<Value>>>::new();
    for (key, payload) in payloads.iter().flatten() {
        sent.entry(key).or_default().push(payload);
    }

    let mut last = BTreeMap::new();
    let mut applied = BTreeMap::<&Key, Vec<&Option<Value>>>::new();
    let mut seen = HashSet::new();
    for (offset, (key, payload, id)) in log.iter().enumerate() {
        last.insert(key, payload);
        if seen.insert(dedup_id(key, payload.as_ref(), id, offset)?) {
            applied.entry(key).or_default().push(payload);
        }
    }

    let intended: BTreeMap<_, _> = sent
        .iter()
        .map(|(&key, sent)| (key, sent[sent.len() - 1]))
        .collect();
    ensure!(
        last == intended,
        "the topic ends on {last:?}, not {intended:?}"
    );
    ensure!(
        applied == sent,
        "the consumer applied {applied:?}, not {sent:?}"
    );
    Ok(())
}

/// The dedup id that a consumer derives for the record at `offset`.
fn dedup_id(key: &Key, payload: Option<&Value>, id: &RecordId, offset: usize) -> Result<Uuid> {
    let record = match payload {
        Some(payload) => ConsumerRecord::Message(message(key, id, offset, payload.clone())?),
        None => ConsumerRecord::Excise(message(key, id, offset, ())?),
    };
    Ok(dedup_uuid_for_record(READER, &record))
}

/// The consumer message of the record at `offset`.
fn message<P: Default>(
    key: &Key,
    id: &RecordId,
    offset: usize,
    payload: P,
) -> Result<ConsumerMessage<P>> {
    let value = ConsumerMessageValue {
        record_id: Some(id.clone()),
        offset: i64::try_from(offset)?,
        key: key.clone(),
        payload,
        ..ConsumerMessageValue::default()
    };
    let permit = Arc::new(Semaphore::new(1)).try_acquire_owned()?;
    Ok(ConsumerMessage::new(value, Span::none(), permit))
}
