//! The handler of the dispatch. Each call changes keyed state, holds its
//! sends, and can schedule one timer.

use super::dispatch::{TAG, TOPIC};
use super::fixture::{index, ledger};
use super::oracle::Op;
use crate::consumer::DemandType;
use crate::consumer::event_context::EventContext;
use crate::consumer::message::ConsumerMessage;
use crate::consumer::middleware::FallibleHandler;
use crate::consumer::middleware::tests::test_support::TestError;
use crate::error::{ClassifyError, ErrorCategory};
use crate::state::descriptor::Registered;
use crate::state::session::LifecycleAccess;
use crate::state::session::sealed::StateLifecycle;
use crate::state::tests::support::Hold;
use crate::timers::datetime::CompactDateTime;
use crate::timers::{TimerType, Trigger};
use parking_lot::Mutex;
use serde_json::{Value, json};
use std::future::Future;
use std::sync::Arc;
use tokio::sync::watch;

/// The keys of the records of a call.
#[derive(Clone, Copy)]
pub(super) enum Keys {
    /// Each record has the key of the state.
    State,
    /// Each record has its own key: its index in the call.
    Index,
}

/// The kind of message that starts a dispatch.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Input {
    /// A message with a payload.
    Message,
    /// An excise record: a message without a payload.
    Excise,
}

/// The handler. Each call applies its state changes, sends its records, and
/// can schedule one timer.
#[derive(Clone)]
pub(super) struct Writer {
    /// The key of the state of each call and of its records.
    pub(super) key: Arc<str>,
    /// The keys of the records.
    pub(super) keys: Keys,
    pub(super) calls: Arc<watch::Sender<usize>>,
    pub(super) ops: Arc<[Op]>,
    pub(super) sends: usize,
    pub(super) tombstone: bool,
    pub(super) input: Input,
    pub(super) schedules: bool,
    pub(super) gives_up: bool,
    pub(super) detach_commit: Option<Arc<Hold>>,
    /// The apply hook of each call: `true` for `after_commit` with `Ok`.
    pub(super) hooks: Arc<Mutex<Vec<bool>>>,
}

impl FallibleHandler for Writer {
    type Error = TestError;
    type Output = ();
    type Payload = Value;

    fn on_message<C>(
        &self,
        context: C,
        _message: ConsumerMessage<Value>,
        _demand_type: DemandType,
    ) -> impl Future<Output = Result<(), TestError>> + Send
    where
        C: EventContext<Payload = Value>,
    {
        self.call(context)
    }

    fn on_excise<C>(
        &self,
        context: C,
        _message: ConsumerMessage<()>,
        _demand_type: DemandType,
    ) -> impl Future<Output = Result<(), TestError>> + Send
    where
        C: EventContext<Payload = Value>,
    {
        self.call(context)
    }

    fn on_timer<C>(
        &self,
        context: C,
        _trigger: Trigger,
        _demand_type: DemandType,
    ) -> impl Future<Output = Result<(), TestError>> + Send
    where
        C: EventContext<Payload = Value>,
    {
        self.call(context)
    }

    async fn after_commit<C>(&self, _context: C, result: Result<(), TestError>)
    where
        C: EventContext<Payload = Value>,
    {
        self.hooks.lock().push(result.is_ok());
    }

    async fn after_abort<C>(&self, _context: C, _result: Result<(), TestError>)
    where
        C: EventContext<Payload = Value>,
    {
        self.hooks.lock().push(false);
    }

    async fn shutdown(self) {}
}

impl Writer {
    /// The apply hook of each call: `true` for `after_commit` with `Ok`.
    pub(super) fn hooks(&self) -> Vec<bool> {
        self.hooks.lock().clone()
    }

    /// One call of a message, excise record or timer.
    async fn call<C>(&self, context: C) -> Result<(), TestError>
    where
        C: EventContext<Payload = Value>,
    {
        self.calls.send_modify(|calls| *calls += 1);
        if self.gives_up {
            let lifecycle = context
                .state(Registered::new(LifecycleAccess))
                .map_err(failed)?;
            lifecycle.give_to_recovery();
            return Err(TestError(ErrorCategory::Transient));
        }
        let ledger = context.state(Registered::new(ledger())).map_err(failed)?;
        let index = context.state(Registered::new(index())).map_err(failed)?;
        for op in self.ops.iter() {
            match op {
                Op::Ledger(value) => ledger.set(value.clone()).await.map_err(failed)?,
                Op::Index(entry, value) => {
                    index
                        .set(entry.as_str(), value.clone())
                        .await
                        .map_err(failed)?;
                }
                Op::ClearIndex => index.clear().await.map_err(failed)?,
            }
        }
        if let Some(promotion) = &self.detach_commit {
            promotion.arm(1);
            tokio::select! {
                () = promotion.entered() => promotion.release(),
                _ = context.commit() => return Err(TestError(ErrorCategory::Permanent)),
            }
        }
        for index in 0..self.sends {
            let payload = json!({ "tag": TAG });
            let key = match self.keys {
                Keys::State => self.key.to_string(),
                Keys::Index => index.to_string(),
            };
            let sent = context.send(TOPIC.into(), &key, payload);
            sent.map_err(|error| TestError(error.classify_error()))?;
        }
        if self.tombstone {
            context.excise(TOPIC.into(), &self.key).map_err(failed)?;
        }
        if self.schedules {
            let time = CompactDateTime::from(1_000_u32);
            let schedule = context.schedule(time, TimerType::Application);
            schedule.await.map_err(failed)?;
        }
        Ok(())
    }
}

/// Maps a failure of the handler call to a permanent test error.
fn failed<E>(_: E) -> TestError {
    TestError(ErrorCategory::Permanent)
}
