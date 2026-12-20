//! The publication of held sends by a commit inside a handler call.
//!
//! An attempt usually publishes its held sends at its end. A whole context
//! commit and a collection commit publish them earlier, and a deferred message
//! and a timer publish them for an event that is not the message. These
//! fixtures check those callers on the memory stores. A next owner gets the
//! same stores, as after a reassignment.
//!
//! Each check counts two kinds of extra copies apart. A recovery resend is a
//! copy that no handler call caused. A retry duplicate is a copy that a later
//! call of the same event caused, after a commit published the first copy.
//! Recovery must never resend. A retry of the current call after a commit can
//! publish again, so each event has a known number of retry duplicates.

use std::future::{pending, ready};
use std::sync::Arc;

use color_eyre::eyre::{Result, ensure};
use parking_lot::Mutex;
use serde_json::{Value, json};
use tokio::sync::Notify;
use uuid::Uuid;

use super::COUNT;
use crate::Topic;
use crate::batch::tests::held::model::Model as Producer;
use crate::codec::JsonCodec;
use crate::consumer::DemandType;
use crate::consumer::event_context::EventContext;
use crate::consumer::message::ConsumerMessage;
use crate::consumer::middleware::FallibleHandler;
use crate::consumer::middleware::deduplication::{DeduplicationHandler, DeduplicationStore};
use crate::consumer::middleware::providers::LeafHandler;
use crate::consumer::middleware::tests::test_support::TestError;
use crate::consumer::startup::FlushBudget;
use crate::error::ErrorCategory;
use crate::record::{RecordId, Sender};
use crate::state::descriptor::{Registered, value_state};
use crate::timers::{TimerType, Trigger};

mod checkpoint;
mod timer;

/// The topic of the records that the calls send.
const SENDS: &str = "notices";

/// The key of every event of the fixtures.
const KEY: &str = "k0";

/// The dedup filter over the dedup store `D` and the leaf handler.
type Filter<D> = DeduplicationHandler<LeafHandler<Publisher<D>, (), Producer>, D>;

/// The commit that the committing call asks for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Commit {
    /// `context.commit()`.
    Whole,
    /// `commit()` of the count collection.
    Collection,
}

/// What the call of one event does after its send.
#[derive(Clone, Copy, Debug)]
struct Plan {
    /// The index of the event whose call commits.
    at: usize,
    commit: Commit,
    /// The attempt in which the committing call first returns `Ok`. The
    /// earlier attempts fail `Transient` after the commit.
    heals: usize,
    /// Whether the first attempt of the committing call never returns after
    /// its commit, as at a crash.
    crash: bool,
}

/// What a commit of the committing call saw when it returned.
#[derive(Clone, Debug)]
struct Seen {
    /// The attempt of the committing call.
    attempt: usize,
    /// Whether the commit returned `Ok`.
    committed: bool,
    /// The indices of the events whose dedup id had a record.
    retired: Vec<usize>,
    /// The tags of the records that the broker confirmed.
    published: Vec<u8>,
    /// The flushes that the producer started.
    flushes: usize,
}

/// What the calls of the fixtures did, shared by every owner of the
/// partition.
#[derive(Clone, Default)]
struct Tally {
    producer: Producer,
    /// The event index of each handler call, in call order.
    calls: Arc<Mutex<Vec<usize>>>,
    /// The event index of each call that caused one publication of its
    /// record: a commit that returned `Ok`, or a call without a commit that
    /// returned `Ok`.
    caused: Arc<Mutex<Vec<usize>>>,
    /// What each commit of the committing call saw.
    seen: Arc<Mutex<Vec<Seen>>>,
    /// Notified when the committing call crashes.
    crashed: Arc<Notify>,
}

/// The leaf of the fixtures. Each call writes the count collection and sends
/// one record whose tag is the event index. The call of the event at
/// `plan.at` then commits. A refused commit leaves the call to return `Ok`
/// without it, so the end of the attempt publishes the record.
/// A timer call first schedules a replacement at its own time.
#[derive(Clone)]
struct Publisher<D> {
    plan: Plan,
    /// The dedup id of each event, by index.
    ids: Arc<[Uuid]>,
    dedup: D,
    tally: Tally,
}

impl Tally {
    /// The handler calls of the event at `index`.
    fn calls(&self, index: usize) -> usize {
        self.calls
            .lock()
            .iter()
            .filter(|&&call| call == index)
            .count()
    }

    /// Checks each event of `0..events` against the two counters.
    ///
    /// Every copy of a record has a handler call that caused it, so recovery
    /// resent nothing. The calls of an event caused one publication and
    /// `retries(index)` retry duplicates. `source(index)` is the send source
    /// of the event: each copy carries the identity that it derives.
    fn check(
        &self,
        events: usize,
        retries: impl Fn(usize) -> usize,
        source: impl Fn(usize) -> Uuid,
    ) -> Result<()> {
        let published = self.producer.published();
        let caused = self.caused.lock().clone();
        for index in 0..events {
            let tag = u8::try_from(index)?;
            let copies = published.iter().filter(|(by, _)| *by == tag).count();
            let calls = caused.iter().filter(|&&by| by == index).count();
            let resent = copies.checked_sub(calls);
            ensure!(
                resent == Some(0),
                "event {index}: {copies} copies for {calls} calls that published, so a recovery \
                 resent or lost its record"
            );
            ensure!(
                calls.checked_sub(1) == Some(retries(index)),
                "event {index}: {calls} calls published, expected {} retry duplicates",
                retries(index)
            );
            let identity = identity(source(index), tag);
            for (_, id) in published.iter().filter(|(by, _)| *by == tag) {
                ensure!(
                    *id == identity,
                    "event {index}: a copy has the identity {id:?}, expected {identity:?}"
                );
            }
        }
        Ok(())
    }
}

impl<D: DeduplicationStore + Clone> Publisher<D> {
    /// Runs the call of the event at `index`.
    async fn call<C>(&self, context: C, index: usize) -> Result<usize, TestError>
    where
        C: EventContext<Payload = Value>,
    {
        let attempt = {
            let mut calls = self.tally.calls.lock();
            calls.push(index);
            calls.iter().filter(|&&call| call == index).count()
        };
        let count = context
            .state(Registered::new(value_state::<JsonCodec>(COUNT)))
            .map_err(terminal)?;
        count.set(json!(index)).await.map_err(terminal)?;
        let tag = json!({ "tag": index });
        context
            .send(Topic::from(SENDS), KEY, tag)
            .map_err(terminal)?;
        if index != self.plan.at {
            self.tally.caused.lock().push(index);
            return Ok(index);
        }

        let committed = match self.plan.commit {
            Commit::Whole => context.commit().await.is_ok(),
            Commit::Collection => count.commit().await.is_ok(),
        };
        if committed {
            self.tally.caused.lock().push(index);
        }
        let mut retired = Vec::with_capacity(self.ids.len());
        for (by, id) in self.ids.iter().enumerate() {
            if self.dedup.exists(*id).await.map_err(terminal)? {
                retired.push(by);
            }
        }
        self.tally.seen.lock().push(Seen {
            attempt,
            committed,
            retired,
            published: self.tally.producer.confirmed(),
            flushes: self.tally.producer.flushes().len(),
        });
        if !committed {
            // The end of the attempt publishes the record instead.
            self.tally.caused.lock().push(index);
            return Ok(index);
        }
        if self.plan.crash && attempt == 1 {
            self.tally.crashed.notify_one();
            pending::<()>().await;
        }
        if attempt < self.plan.heals {
            return Err(TestError(ErrorCategory::Transient));
        }
        Ok(index)
    }
}

impl<D: DeduplicationStore + Clone> FallibleHandler for Publisher<D> {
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
        let index = usize::try_from(message.offset()).map_err(terminal)?;
        self.call(context, index).await
    }

    /// The fixtures send no excise.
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

    async fn on_timer<C>(
        &self,
        context: C,
        trigger: Trigger,
        _demand_type: DemandType,
    ) -> Result<usize, TestError>
    where
        C: EventContext<Payload = Value>,
    {
        context
            .schedule(trigger.time, TimerType::Application)
            .await
            .map_err(terminal)?;
        self.call(context, 0).await
    }

    async fn shutdown(self) {}
}

/// The dedup filter over `dedup`, and the leaf handler over `publisher` with
/// the producer of its tally.
fn filter<D: DeduplicationStore + Clone>(publisher: Publisher<D>, dedup: D) -> Filter<D> {
    let producer = publisher.tally.producer.clone();
    DeduplicationHandler {
        inner: LeafHandler::with_tables(publisher, (), producer, FlushBudget::DEFAULT),
        store: dedup,
    }
}

/// The error of a fixture step that must not fail.
fn terminal<E>(_error: E) -> TestError {
    TestError(ErrorCategory::Terminal)
}

/// The identity of the first record that a call with the send source
/// `source` sends with the tag `tag`.
fn identity(source: Uuid, tag: u8) -> RecordId {
    let sender = Sender::Handler { source, sends: 0 };
    RecordId::derived(sender, Topic::from(SENDS), KEY, Some(&[tag]))
}
