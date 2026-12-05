//! The scripted leaf of the run harness, and the script that drives it.

use std::future::{Future, ready};
use std::iter::{empty, once};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use parking_lot::Mutex;
use quickcheck::{Arbitrary, Gen};
use serde_json::{Value, json};

use super::shutdown::Signal;
use super::{COUNT, KEYS, POISON};
use crate::codec::JsonCodec;
use crate::consumer::DemandType;
use crate::consumer::event_context::EventContext;
use crate::consumer::message::ConsumerMessage;
use crate::consumer::middleware::FallibleHandler;
use crate::consumer::middleware::tests::test_support::TestError;
use crate::error::ErrorCategory;
use crate::state::descriptor::{Registered, value_state};
use crate::timers::Trigger;

/// What a message does in each of its attempts.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Step {
    /// Increments the key's count.
    Count,
    /// Uses no keyed state.
    Pass,
    /// Increments the count, then fails `Permanent`.
    Permanent,
    /// Increments the count, and fails `Transient` until this attempt.
    Heals(usize),
    /// Writes only the poisoned collection, so its stage is rejected.
    Poison,
    /// Increments the count, then commits it mid-handler.
    Commit,
    /// Increments the count, then rolls it back mid-handler.
    Rollback,
    /// Increments the count, then fails `Terminal`.
    Terminal,
}

/// The messages of the partition in offset order, as (key, step), and the
/// run limit.
#[derive(Clone, Debug)]
pub(super) struct Script {
    pub(super) messages: Vec<(u8, Step)>,
    pub(super) limit: usize,
}

/// The leaf: runs each message's step, and records what each call read, how
/// many calls and hooks ran, and the order of the commit hooks. Each call
/// returns its message's offset. With a signal, call `at` sends its phase.
#[derive(Clone)]
pub(super) struct Leaf {
    script: Arc<Script>,
    attempts: Arc<[AtomicUsize]>,
    pub(super) reads: Arc<Mutex<Vec<(usize, i64)>>>,
    pub(super) calls: Arc<AtomicUsize>,
    pub(super) hooks: Arc<AtomicUsize>,
    pub(super) commits: Arc<Mutex<Vec<usize>>>,
    signal: Option<Signal>,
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
            calls: Arc::default(),
            hooks: Arc::default(),
            commits: Arc::default(),
            signal,
        }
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
        let step = self.script.messages[index].1;
        if step == Step::Pass {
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

        let count = context
            .state(Registered::new(value_state::<JsonCodec>(COUNT)))
            .map_err(|_| TestError(ErrorCategory::Terminal))?;
        let read = count
            .get()
            .await
            .map_err(|_| TestError(ErrorCategory::Terminal))?
            .and_then(|value| value.as_i64())
            .unwrap_or_default();
        self.reads.lock().push((index, read));
        count
            .set(json!(read + 1))
            .await
            .map_err(|_| TestError(ErrorCategory::Terminal))?;
        match step {
            Step::Permanent => Err(TestError(ErrorCategory::Permanent)),
            Step::Terminal => Err(TestError(ErrorCategory::Terminal)),
            Step::Heals(at) if attempt < at => Err(TestError(ErrorCategory::Transient)),
            // A refused commit in a run fails the call. The run splits, and
            // the message commits alone.
            Step::Commit => count
                .commit()
                .await
                .map(drop)
                .map_err(|_| TestError(ErrorCategory::Transient)),
            // A refused rollback in a run splits it. Alone, the rollback
            // discards the increment.
            Step::Rollback => {
                count.rollback().await;
                Ok(())
            }
            // A count or a healed step. A pass or a poison step returned
            // above.
            _ => Ok(()),
        }
    }
}

impl FallibleHandler for Leaf {
    type Error = TestError;
    type Output = usize;
    type Payload = Value;

    async fn on_message<C>(
        &self,
        context: C,
        message: ConsumerMessage<Value>,
        _demand_type: DemandType,
    ) -> Result<usize, TestError>
    where
        C: EventContext<Payload = Value>,
    {
        let index =
            usize::try_from(message.offset()).map_err(|_| TestError(ErrorCategory::Terminal))?;
        self.run(context, index).await.map(|()| index)
    }

    /// The harness sends only messages.
    fn on_excise<C>(
        &self,
        _context: C,
        _message: ConsumerMessage<()>,
        _demand_type: DemandType,
    ) -> impl Future<Output = Result<usize, TestError>> + Send
    where
        C: EventContext<Payload = Value>,
    {
        ready(Err(TestError(ErrorCategory::Terminal)))
    }

    /// The harness sends only messages.
    fn on_timer<C>(
        &self,
        _context: C,
        _trigger: Trigger,
        _demand_type: DemandType,
    ) -> impl Future<Output = Result<usize, TestError>> + Send
    where
        C: EventContext<Payload = Value>,
    {
        ready(Err(TestError(ErrorCategory::Terminal)))
    }

    fn after_commit<C>(
        &self,
        _context: C,
        result: Result<usize, TestError>,
    ) -> impl Future<Output = ()> + Send
    where
        C: EventContext<Payload = Value>,
    {
        self.hooks.fetch_add(1, Ordering::SeqCst);
        if let Ok(index) = result {
            self.commits.lock().push(index);
        }
        ready(())
    }

    async fn after_abort<C>(&self, _context: C, _result: Result<usize, TestError>)
    where
        C: EventContext<Payload = Value>,
    {
        self.hooks.fetch_add(1, Ordering::SeqCst);
    }

    async fn shutdown(self) {}
}

impl Arbitrary for Step {
    fn arbitrary(g: &mut Gen) -> Self {
        match u8::arbitrary(g) % 11 {
            0 => Self::Permanent,
            1 => Self::Heals(usize::arbitrary(g) % 2 + 2),
            2 => Self::Poison,
            3 => Self::Commit,
            4 => Self::Rollback,
            5 => Self::Pass,
            _ => Self::Count,
        }
    }

    fn shrink(&self) -> Box<dyn Iterator<Item = Self>> {
        match self {
            Self::Count => Box::new(empty()),
            _ => Box::new(once(Self::Count)),
        }
    }
}

impl Arbitrary for Script {
    fn arbitrary(g: &mut Gen) -> Self {
        let len = usize::arbitrary(g) % 16 + 1;
        Self {
            messages: (0..len)
                .map(|_| (u8::arbitrary(g) % KEYS, Step::arbitrary(g)))
                .collect(),
            limit: usize::arbitrary(g) % 6 + 1,
        }
    }

    fn shrink(&self) -> Box<dyn Iterator<Item = Self>> {
        let limit = self.limit;
        Box::new(
            self.messages
                .shrink()
                .filter(|m| !m.is_empty())
                .map(move |messages| Self { messages, limit }),
        )
    }
}
