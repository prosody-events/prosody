//! The held sends: a flush against a model producer, and a mid-handler commit
//! that flushes them before the end of the attempt.

use super::{Context, ProbeError, apply, attempt, attempt_with, context};
use crate::Topic;
use crate::batch::effects::Sends;
use crate::batch::signal::Clock;
use crate::batch::{Enqueue, HoldError, Holding, Outbox, Record};
use crate::consumer::event_context::EventContext;
use crate::error::{ClassifyError, ErrorCategory};
use crate::state::session::StageVote;
use color_eyre::eyre::{Result, bail, ensure};
use parking_lot::Mutex;
use quickcheck::{Arbitrary, Gen, QuickCheck, TestResult};
use serde_json::{Value, json};
use std::collections::{HashSet, VecDeque};
use std::mem::take;
use std::sync::Arc;
use std::time::Duration;
use thiserror::Error;
use tokio::runtime::Builder;
use tokio::time::sleep;
use tracing::Span;

/// The topic of every held record.
const TOPIC: &str = "effects";

/// The key of every held record.
const KEY: &str = "key";

/// The number of distinct event ids that the records use.
const IDS: u8 = 3;

/// The context that a leaf without a producer gives to the handler.
type Bare = Holding<Context, ()>;

/// The answer of the model producer to one enqueue. A delay is in
/// milliseconds.
#[derive(Clone, Copy, Debug)]
enum Answer {
    /// The broker confirms the record after the delay.
    Delivers(u8),
    /// The delivery fails after the delay.
    Fails(u8),
    /// The queue has no room.
    Full,
    /// The enqueue fails.
    Failed,
}

/// A model producer. It answers each enqueue with the next scripted answer,
/// and with an immediate delivery when the script ran out.
#[derive(Clone, Default)]
struct Model(Arc<Mutex<Broker>>);

#[derive(Default)]
struct Broker {
    answers: VecDeque<Answer>,
    timeout: Option<Duration>,
    /// The tags of the records that the producer accepted, in order.
    enqueued: Vec<u8>,
    /// The tags of the records that the broker confirmed.
    confirmed: Vec<u8>,
    /// The duplicate cache: the ids of confirmed records.
    cache: HashSet<u128>,
}

#[derive(Debug, Error)]
enum ModelError {
    #[error("the queue is full")]
    Full,
    #[error("the enqueue failed")]
    Failed,
    #[error("the delivery failed")]
    Lost,
    #[error("the flush stopped")]
    Stopped,
}

/// One step of a handler: a send with an optional event id, or a commit
/// with the sends that come while its flush runs.
#[derive(Clone, Debug)]
enum Step {
    Send(Option<u8>),
    Commit(Vec<Option<u8>>),
}

/// The steps of one attempt, the producer's answers, and its send timeout.
#[derive(Clone, Debug)]
struct Script {
    steps: Vec<Step>,
    answers: Vec<Answer>,
    timeout: Option<u8>,
}

impl Model {
    fn new(answers: &[Answer], timeout: Option<Duration>) -> Self {
        Self(Arc::new(Mutex::new(Broker {
            answers: answers.iter().copied().collect(),
            timeout,
            ..Broker::default()
        })))
    }

    fn enqueued(&self) -> Vec<u8> {
        self.0.lock().enqueued.clone()
    }

    fn confirmed(&self) -> Vec<u8> {
        self.0.lock().confirmed.clone()
    }
}

impl ClassifyError for ModelError {
    fn classify_error(&self) -> ErrorCategory {
        match self {
            Self::Full | Self::Lost | Self::Stopped => ErrorCategory::Transient,
            Self::Failed => ErrorCategory::Permanent,
        }
    }
}

impl Outbox<Value> for Model {
    type Error = ModelError;
    type SendError = HoldError;

    fn hold(&self, topic: Topic, key: &str, payload: Value) -> Result<Option<Record>, HoldError> {
        let tag = payload
            .get("tag")
            .and_then(Value::as_u64)
            .and_then(|tag| u8::try_from(tag).ok())
            .unwrap_or_default();
        let id = payload.get("id").and_then(Value::as_u64).map(u128::from);
        if id.is_some_and(|id| self.sent(id)) {
            return Ok(None);
        }
        Ok(Some(record(topic, key, tag, id)))
    }

    fn excise(&self, topic: Topic, key: &str) -> Result<Record, HoldError> {
        Ok(Record::new(topic, key, None, None))
    }

    fn sent(&self, id: u128) -> bool {
        self.0.lock().cache.contains(&id)
    }

    fn send_timeout(&self) -> Option<Duration> {
        self.0.lock().timeout
    }

    fn enqueue<'a>(
        &'a self,
        record: &'a Record,
        _span: &Span,
    ) -> Result<impl Future<Output = Result<(), ModelError>> + Send + 'a, Enqueue<ModelError>> {
        let tag = record.payload.as_deref().and_then(<[u8]>::first).copied();
        let mut broker = self.0.lock();
        let (delay, delivers) = match broker.answers.pop_front() {
            None => (0, true),
            Some(Answer::Delivers(delay)) => (delay, true),
            Some(Answer::Fails(delay)) => (delay, false),
            Some(Answer::Full) => return Err(Enqueue::Full(ModelError::Full)),
            Some(Answer::Failed) => return Err(Enqueue::Failed(ModelError::Failed)),
        };
        broker.enqueued.extend(tag);
        drop(broker);
        Ok(async move {
            sleep(Duration::from_millis(delay.into())).await;
            if !delivers {
                return Err(ModelError::Lost);
            }
            let mut broker = self.0.lock();
            broker.confirmed.extend(tag);
            broker.cache.extend(record.id);
            Ok(())
        })
    }

    fn stopped(&self) -> ModelError {
        ModelError::Stopped
    }
}

impl Arbitrary for Answer {
    fn arbitrary(g: &mut Gen) -> Self {
        let delay = u8::arbitrary(g) % 50;
        match u8::arbitrary(g) % 6 {
            0 => Self::Fails(delay),
            1 => Self::Full,
            2 => Self::Failed,
            _ => Self::Delivers(delay),
        }
    }
}

impl Arbitrary for Step {
    fn arbitrary(g: &mut Gen) -> Self {
        let id = |g: &mut Gen| bool::arbitrary(g).then(|| u8::arbitrary(g) % IDS);
        if u8::arbitrary(g) % 4 == 0 {
            let during = usize::arbitrary(g) % 3;
            Self::Commit((0..during).map(|_| id(g)).collect())
        } else {
            Self::Send(id(g))
        }
    }
}

impl Arbitrary for Script {
    fn arbitrary(g: &mut Gen) -> Self {
        let steps = usize::arbitrary(g) % 10;
        let faults = bool::arbitrary(g);
        let answers = if faults {
            let answers = usize::arbitrary(g) % 10;
            (0..answers).map(|_| Answer::arbitrary(g)).collect()
        } else {
            let answers = usize::arbitrary(g) % 10;
            (0..answers)
                .map(|_| Answer::Delivers(u8::arbitrary(g) % 50))
                .collect()
        };
        Self {
            steps: (0..steps).map(|_| Step::arbitrary(g)).collect(),
            answers,
            timeout: bool::arbitrary(g).then(|| u8::arbitrary(g)),
        }
    }

    fn shrink(&self) -> Box<dyn Iterator<Item = Self>> {
        let script = self.clone();
        let steps = self.steps.shrink().map({
            let script = script.clone();
            move |steps| Self {
                steps,
                ..script.clone()
            }
        });
        let answers = self.answers.shrink().map(move |answers| Self {
            answers,
            ..script.clone()
        });
        Box::new(steps.chain(answers))
    }
}

impl Script {
    /// Whether every answer delivers the record.
    fn clean(&self) -> bool {
        self.answers
            .iter()
            .all(|answer| matches!(answer, Answer::Delivers(_)))
    }
}

/// Every held record reaches the broker once, and a record with an event id
/// that a commit already sent never goes twice.
///
/// The script sends records with a few event ids, and commits between the
/// sends. A commit flushes the records that it took, while later sends join
/// the object. Then the flushes at the end of the attempt repeat until the
/// object is empty. The broker must confirm the first record of each event id
/// and each record without one, once each. In each flush, the producer
/// accepts the records in the order of the sends. When no fault happens, the
/// producer accepts exactly those records, in that order.
#[test]
fn prop_flushes_send_each_record_once() {
    fn prop(script: Script) -> TestResult {
        let runtime = Builder::new_current_thread()
            .enable_time()
            .start_paused(true)
            .build();
        let result = runtime
            .map_err(Into::into)
            .and_then(|runtime| runtime.block_on(flushes(script)));
        match result {
            Ok(()) => TestResult::passed(),
            Err(error) => TestResult::error(format!("{error:?}")),
        }
    }

    QuickCheck::new().quickcheck(prop as fn(Script) -> TestResult);
}

/// A mid-handler commit flushes the sends so far. The flush at the end sends
/// only the later records, and a later send with a sent event id goes
/// nowhere. A record whose delivery failed in the commit goes again at the
/// end, before the later records.
#[tokio::test]
async fn commit_then_flush_sends_no_record_twice() -> Result<()> {
    for lost in [false, true] {
        let first = if lost {
            Answer::Fails(0)
        } else {
            Answer::Delivers(0)
        };
        let model = Model::new(&[Answer::Delivers(0), first], None);
        let result = attempt_with(
            &(),
            &model,
            context(StageVote::Ready),
            |context| async move {
                send(&context, 0, Some(1))?;
                send(&context, 1, None)?;
                let committed = apply(&context).await;
                send(&context, 2, Some(1))?;
                send(&context, 3, None)?;
                Ok::<_, HoldError>(committed.is_ok())
            },
        )
        .await;
        let Ok(flushed) = result else {
            bail!("the attempt failed");
        };
        ensure!(flushed.into_parts().0 != lost, "the commit result is wrong");

        let enqueued: &[u8] = if lost { &[0, 1, 1, 3] } else { &[0, 1, 3] };
        ensure!(
            model.enqueued() == enqueued,
            "enqueued {:?}",
            model.enqueued()
        );
        ensure!(
            model.confirmed() == [0, 1, 3],
            "confirmed {:?}",
            model.confirmed()
        );
    }
    Ok(())
}

/// A leaf without a producer refuses each send and excise.
#[tokio::test]
async fn sends_without_a_producer_fail_unregistered() -> Result<()> {
    let result = attempt(&(), context(StageVote::Ready), |context: Bare| async move {
        let sent = context.send(TOPIC.into(), KEY, json!({ "tag": 0_u8 }));
        let excised = context.excise(TOPIC.into(), KEY);
        Ok::<_, ProbeError>((sent, excised))
    })
    .await;
    let Ok(flushed) = result else {
        bail!("the attempt failed");
    };
    let (sent, excised) = flushed.into_parts().0;
    ensure!(sent == Err(HoldError::Unregistered));
    ensure!(excised == Err(HoldError::Unregistered));
    Ok(())
}

/// A send through a context that outlived its attempt fails `Terminated` and
/// holds nothing. A hook and a leaked task see this context.
#[tokio::test]
async fn a_send_after_the_attempt_fails_terminated() -> Result<()> {
    let model = Model::default();
    let slot = Arc::new(Mutex::new(None));
    let leaked = Arc::clone(&slot);
    let result = attempt_with(
        &(),
        &model,
        context(StageVote::Ready),
        |context| async move {
            *leaked.lock() = Some(context);
            Ok::<_, ProbeError>(())
        },
    )
    .await;
    ensure!(result.is_ok(), "the attempt failed");
    let Some(context) = slot.lock().take() else {
        bail!("the handler kept no context");
    };
    ensure!(send(&context, 0, None) == Err(HoldError::Terminated));
    ensure!(
        model.enqueued().is_empty(),
        "a late send reached the producer"
    );
    Ok(())
}

/// Runs `script` against the model and checks the broker.
async fn flushes(script: Script) -> Result<()> {
    let timeout = script.timeout.map(|ms| Duration::from_millis(ms.into()));
    let model = Model::new(&script.answers, timeout);
    let clock = Clock::default();
    let mut sends = Sends::default();
    let mut ids = HashSet::new();
    let mut expected = Vec::new();
    let mut tag = 0_u8;
    let mut hold = |sends: &mut Sends, id: Option<u8>| {
        if id.is_none_or(|id| ids.insert(id)) {
            expected.push(tag);
        }
        sends.push(record(TOPIC.into(), KEY, tag, id.map(u128::from)));
        tag += 1;
    };

    let mut accepted = Vec::new();
    for step in &script.steps {
        match step {
            Step::Send(id) => hold(&mut sends, *id),
            Step::Commit(during) => {
                let mut committed = take(&mut sends);
                let before = model.enqueued().len();
                let _ = committed.flush(&model, clock.signal()).await;
                accepted.push(model.enqueued().split_off(before));
                for id in during {
                    hold(&mut sends, *id);
                }
                sends.restore(committed);
            }
        }
    }
    for _ in 0..=script.answers.len() {
        if sends.is_empty() {
            break;
        }
        let before = model.enqueued().len();
        let _ = sends.flush(&model, clock.signal()).await;
        accepted.push(model.enqueued().split_off(before));
    }

    ensure!(sends.is_empty(), "the flushes left records held");
    let mut confirmed = model.confirmed();
    confirmed.sort_unstable();
    ensure!(
        confirmed == expected,
        "confirmed {confirmed:?}, not {expected:?}"
    );
    for flush in &accepted {
        ensure!(
            flush.is_sorted(),
            "a flush enqueued out of order: {flush:?}"
        );
    }
    if script.clean() {
        ensure!(
            model.enqueued() == expected,
            "enqueued {:?}",
            model.enqueued()
        );
    }
    Ok(())
}

/// Sends a record with `tag` and an optional event id through `context`.
fn send<C>(context: &C, tag: u8, id: Option<u8>) -> Result<(), C::SendError>
where
    C: EventContext<Payload = Value>,
{
    let payload = match id {
        Some(id) => json!({ "tag": tag, "id": id }),
        None => json!({ "tag": tag }),
    };
    context.send(TOPIC.into(), KEY, payload)
}

/// A held record whose payload is its tag.
fn record(topic: Topic, key: &str, tag: u8, id: Option<u128>) -> Record {
    Record::new(topic, key, Some(Box::new([tag])), id)
}
