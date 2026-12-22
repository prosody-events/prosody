//! The scripted leaf of the run harness, and the script that drives it.

use std::future::{Future, pending, ready};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use parking_lot::Mutex;
use serde_json::{Value, from_value, json};
use thiserror::Error;

use super::shutdown::Signal;
use super::{COUNT, POISON};
use crate::Topic;
use crate::batch::Handle;
use crate::batch::tests::held::model::Model as Producer;
use crate::batch::tests::probe::{self, Fault, Make, Probe};
use crate::codec::JsonCodec;
use crate::consumer::DemandType;
use crate::consumer::event_context::EventContext;
use crate::consumer::message::ConsumerMessage;
use crate::consumer::middleware::FallibleHandler;
use crate::consumer::middleware::tests::test_support::{RecordingDedup, TestError};
use crate::error::{ClassifyError, ErrorCategory};
use crate::state::descriptor::{Registered, value_state};
use crate::timers::datetime::CompactDateTime;
use crate::timers::{TimerType, Trigger};

/// What a message does in each of its attempts. A step that counts adds
/// the message's index to the key's list.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Step {
    /// Increments the key's count.
    Count,
    /// Uses no keyed state.
    Pass,
    /// Uses no keyed state, and requests a result.
    Request,
    /// Increments the count, then fails `Permanent`.
    Permanent,
    /// Increments the count, and fails `Transient` until this attempt.
    Heals(usize),
    /// Increments the count, and fails `Transient` only at this attempt.
    FailsAt(usize),
    /// Writes only the poisoned collection, so its stage is rejected.
    Poison,
    /// Increments the count, then commits it mid-handler.
    Commit,
    /// Increments the count, then checkpoints the attempt with
    /// `context.commit()` two times. It sets the count again between them,
    /// so the second checkpoint promotes, and it completes no new message.
    Checkpoint,
    /// Schedules the timer of its index, increments the count, checkpoints
    /// the count or, with `whole`, the attempt, and then never returns, as
    /// at a crash. Only the crash property builds it.
    Crash { whole: bool },
    /// Increments the count, then rolls it back mid-handler.
    Rollback,
    /// Increments the count, then fails `Terminal`.
    Terminal,
    /// Schedules an application timer at [`fire_time`] of its index.
    Timer,
    /// Unschedules the application timer of [`target`], or with `clear`,
    /// every application timer of the key.
    Cancel { clear: bool },
    /// Sends one record to [`SENDS`]. The record's tag is the message index.
    /// With `id`, the payload also has the index as its event id. Uses no
    /// keyed state.
    Send { id: bool },
    /// Takes the event id of the key's previous message, and increments the
    /// count when that id has no record.
    Repeat,
    /// An excise record. Its `on_excise` call increments the count.
    Excise,
}

/// The messages of the partition in offset order, as (key, step), the run
/// limit, the batch definition, and the store fault.
#[derive(Clone, Debug)]
pub(super) struct Script {
    pub(super) messages: Vec<(u8, Step)>,
    pub(super) limit: usize,
    /// The script of a probe definition. Each call holds the index of its
    /// message in the probe object, so a size limit cuts runs.
    pub(super) batch: Option<probe::Script>,
    /// The number and the category of the failed first promotes of the count
    /// collection. No stage write then fails. Without it, the store rejects
    /// every stage write of the poison collection.
    pub(super) promotes: Option<(u8, ErrorCategory)>,
}

/// Sorted application timer times.
pub(super) type Times = Vec<CompactDateTime>;

/// The indices that a key's count lists, as one call read them.
pub(super) type Read = Vec<usize>;

/// The topic of the records that send steps send.
const SENDS: &str = "effects";

/// The leaf. It runs each message's step. It records what each call read, how
/// many calls and hooks ran, and the order of the commit and abort hooks. Each
/// call returns its message's offset. With a signal, call `at` sends its phase.
/// With a batch, each call first holds its message in the probe object.
#[derive(Clone)]
pub(super) struct Leaf {
    pub(super) script: Arc<Script>,
    attempts: Arc<[AtomicUsize]>,
    /// The message index, the attempt, and the read of each counting call
    /// after its write.
    pub(super) reads: Arc<Mutex<Vec<(usize, usize, Read)>>>,
    /// The application timers that the first call of each message read,
    /// sorted.
    pub(super) timers: Arc<Mutex<Vec<(usize, Times)>>>,
    pub(super) calls: Arc<AtomicUsize>,
    pub(super) hooks: Arc<AtomicUsize>,
    pub(super) commits: Arc<Mutex<Vec<usize>>>,
    /// The offset of each commit hook of a failed call.
    pub(super) failed: Arc<Mutex<Vec<Option<i64>>>>,
    /// The offset of each abort hook of a failed call.
    pub(super) abandoned: Arc<Mutex<Vec<Option<i64>>>>,
    /// The count of calls before each abort hook of an `Ok` result, and the
    /// message index that the call returned. The hooks of one discarded run
    /// share the count.
    pub(super) aborts: Arc<Mutex<Vec<(usize, usize)>>>,
    /// The messages whose checkpoint returned `Ok`, each with the count of
    /// dedup records and of confirmed records then.
    pub(super) committed: Arc<Mutex<Vec<(usize, usize, usize)>>>,
    /// The dedup store of the harness that checks the leaf.
    pub(super) dedup: RecordingDedup,
    /// The producer of the records that the leaf sends.
    pub(super) producer: Producer,
    signal: Option<Signal>,
    /// The handle of the probe definition when the script has a batch.
    handle: Option<Handle<Make>>,
}

/// The error of a failed call, and the offset of its record. A timer call has
/// no offset, and the harness sends only records.
#[derive(Debug, Error)]
#[error("the call of offset {offset:?} failed: {error}")]
pub(super) struct Failure {
    offset: Option<i64>,
    error: TestError,
}

impl Script {
    /// The messages of key 0 that take `steps`, in runs of up to `limit`.
    pub(super) fn one_key(steps: &[Step], limit: usize) -> Self {
        Self {
            messages: steps.iter().map(|&step| (0, step)).collect(),
            limit,
            batch: None,
            promotes: None,
        }
    }
}

impl Leaf {
    pub(super) fn new(script: Arc<Script>, signal: Option<Signal>) -> Self {
        let attempts = (0..script.messages.len())
            .map(|_| AtomicUsize::new(0))
            .collect();
        Self {
            script,
            attempts,
            reads: Arc::default(),
            timers: Arc::default(),
            calls: Arc::default(),
            hooks: Arc::default(),
            commits: Arc::default(),
            failed: Arc::default(),
            abandoned: Arc::default(),
            aborts: Arc::default(),
            committed: Arc::default(),
            dedup: RecordingDedup::new(),
            producer: Producer::default(),
            signal,
            handle: None,
        }
    }

    /// The leaf with the `handle` of its probe definition, which it uses
    /// when its script has a batch.
    pub(super) fn holding(self, handle: Handle<Make>) -> Self {
        let handle = self.script.batch.map(|_| handle);
        Self { handle, ..self }
    }

    /// Runs the step of the record at `offset`. The payload types of
    /// `on_message` and `on_excise` differ, so no record reaches the handler
    /// method of the other kind.
    async fn record<C: EventContext<Payload = Value>>(
        &self,
        context: C,
        offset: i64,
    ) -> Result<usize, Failure> {
        let failure = |error| Failure {
            offset: Some(offset),
            error,
        };
        let index =
            usize::try_from(offset).map_err(|_| failure(TestError(ErrorCategory::Terminal)))?;
        self.run(context, index)
            .await
            .map(|()| index)
            .map_err(failure)
    }

    async fn run<C: EventContext<Payload = Value>>(
        &self,
        context: C,
        index: usize,
    ) -> Result<(), TestError> {
        let calls = self.calls.fetch_add(1, Ordering::SeqCst) + 1;
        if let Some(signal) = &self.signal
            && signal.at == calls
        {
            signal.shutdown.send_replace(signal.phase);
        }
        let attempt = self.attempts[index].fetch_add(1, Ordering::SeqCst) + 1;
        if let Some(handle) = &self.handle {
            let hold = |probe: &mut Probe| probe.hold(index, Fault::default());
            context
                .batch(handle, hold)
                .map_err(|_| TestError(ErrorCategory::Terminal))?;
        }
        let (key, step) = self.script.messages[index];
        if let Step::Send { id } = step {
            let tag = json!(index);
            let payload = if id {
                json!({ "tag": tag, "id": tag })
            } else {
                json!({ "tag": tag })
            };
            return context
                .send(Topic::from(SENDS), &format!("k{key}"), payload)
                .map_err(|_| TestError(ErrorCategory::Terminal));
        }
        if matches!(step, Step::Pass | Step::Request) {
            return Ok(());
        }
        if step == Step::Poison {
            let poison = context
                .state(Registered::new(value_state::<JsonCodec>(POISON)))
                .map_err(|_| TestError(ErrorCategory::Terminal))?;
            return poison
                .set(json!(index))
                .await
                .map(drop)
                .map_err(|_| TestError(ErrorCategory::Terminal));
        }

        self.timers(&context, index, attempt)
            .await
            .map_err(|_| TestError(ErrorCategory::Terminal))?;
        if matches!(step, Step::Timer | Step::Cancel { .. }) {
            return Ok(());
        }

        let count = context
            .state(Registered::new(value_state::<JsonCodec>(COUNT)))
            .map_err(|_| TestError(ErrorCategory::Terminal))?;
        let listed = async || -> Result<Read, TestError> {
            let stored = count.get().await;
            let stored = stored.map_err(|_| TestError(ErrorCategory::Terminal))?;
            let read = stored.map(from_value).transpose();
            read.map(Option::unwrap_or_default)
                .map_err(|_| TestError(ErrorCategory::Terminal))
        };
        let mut read = listed().await?;
        read.push(index);
        count
            .set(json!(read))
            .await
            .map_err(|_| TestError(ErrorCategory::Terminal))?;
        let own = listed().await?;
        self.reads.lock().push((index, attempt, own));
        let checkpoint = async {
            match step {
                Step::Commit | Step::Crash { whole: false } => {
                    count.commit().await.map(drop).is_ok()
                }
                Step::Checkpoint => {
                    context.commit().await.is_ok()
                        && count.set(json!(read)).await.is_ok()
                        && context.commit().await.is_ok()
                }
                Step::Crash { whole: true } => context.commit().await.is_ok(),
                _ => true,
            }
        };
        if !checkpoint.await {
            return Err(TestError(ErrorCategory::Transient));
        }
        match step {
            Step::Permanent => Err(TestError(ErrorCategory::Permanent)),
            Step::Terminal => Err(TestError(ErrorCategory::Terminal)),
            Step::Heals(at) if attempt < at => Err(TestError(ErrorCategory::Transient)),
            Step::FailsAt(at) if attempt == at => Err(TestError(ErrorCategory::Transient)),
            Step::Commit | Step::Checkpoint => {
                let records = self.dedup.recorded().lock().len();
                let sent = self.producer.confirmed().len();
                self.committed.lock().push((index, records, sent));
                Ok(())
            }
            Step::Crash { .. } => pending().await,
            // In a run, the rollback discards only this call's increment.
            Step::Rollback => {
                count.rollback().await;
                Ok(())
            }
            // Steps that count, heal, repeat, or excise share this arm. Steps
            // that pass, send, poison, or set a timer returned above.
            _ => Ok(()),
        }
    }

    /// Reads the application timers, and records the read of the first call
    /// of message `index`. Then it makes the timer call of the message's step.
    async fn timers<C: EventContext>(
        &self,
        context: &C,
        index: usize,
        attempt: usize,
    ) -> Result<(), C::Error> {
        let mut timers = context.scheduled(TimerType::Application).await?;
        timers.sort_unstable();
        if attempt == 1 {
            self.timers.lock().push((index, timers));
        }
        let application = TimerType::Application;
        match self.script.messages[index].1 {
            Step::Timer | Step::Crash { .. } => {
                context.schedule(fire_time(index), application).await
            }
            Step::Cancel { clear: false } => {
                let time = fire_time(target(&self.script, index));
                context.unschedule(time, application).await
            }
            Step::Cancel { clear: true } => context.clear_scheduled(application).await,
            _ => Ok(()),
        }
    }
}

impl ClassifyError for Failure {
    fn classify_error(&self) -> ErrorCategory {
        self.error.classify_error()
    }
}

impl FallibleHandler for Leaf {
    type Error = Failure;
    type Output = usize;
    type Payload = Value;

    async fn on_message<C>(
        &self,
        context: C,
        message: ConsumerMessage<Value>,
        _demand_type: DemandType,
    ) -> Result<usize, Failure>
    where
        C: EventContext<Payload = Value>,
    {
        self.record(context, message.offset()).await
    }

    async fn on_excise<C>(
        &self,
        context: C,
        message: ConsumerMessage<()>,
        _demand_type: DemandType,
    ) -> Result<usize, Failure>
    where
        C: EventContext<Payload = Value>,
    {
        self.record(context, message.offset()).await
    }

    /// The harness sends only records.
    fn on_timer<C>(
        &self,
        _context: C,
        _trigger: Trigger,
        _demand_type: DemandType,
    ) -> impl Future<Output = Result<usize, Failure>> + Send
    where
        C: EventContext<Payload = Value>,
    {
        ready(Err(Failure {
            offset: None,
            error: TestError(ErrorCategory::Terminal),
        }))
    }

    fn after_commit<C>(
        &self,
        _context: C,
        result: Result<usize, Failure>,
    ) -> impl Future<Output = ()> + Send
    where
        C: EventContext<Payload = Value>,
    {
        self.hooks.fetch_add(1, Ordering::SeqCst);
        match result {
            Ok(index) => self.commits.lock().push(index),
            Err(failure) => self.failed.lock().push(failure.offset),
        }
        ready(())
    }

    fn after_abort<C>(
        &self,
        _context: C,
        result: Result<usize, Failure>,
    ) -> impl Future<Output = ()> + Send
    where
        C: EventContext<Payload = Value>,
    {
        self.hooks.fetch_add(1, Ordering::SeqCst);
        let calls = self.calls.load(Ordering::SeqCst);
        match result {
            Ok(index) => self.aborts.lock().push((calls, index)),
            Err(failure) => self.abandoned.lock().push(failure.offset),
        }
        ready(())
    }

    async fn shutdown(self) {}
}

/// The message whose timer the cancel step at `index` unschedules: the key's
/// latest earlier timer step. Without one, it is `index`, whose time no step
/// schedules.
pub(super) fn target(script: &Script, index: usize) -> usize {
    let key = script.messages[index].0;
    script.messages[..index]
        .iter()
        .rposition(|&message| message == (key, Step::Timer))
        .unwrap_or(index)
}

/// The fire time of the timer of message `index`: one minute apart, far
/// beyond the paused clock of a test.
pub(super) fn fire_time(index: usize) -> CompactDateTime {
    CompactDateTime::from(4_000_000_000_u32 + 60 * index as u32)
}
