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
use crate::consumer::middleware::deduplication::{
    DeduplicationHandler, DeduplicationStore, MemoryDeduplicationStore,
};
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
type Filter<D> = DeduplicationHandler<LeafHandler<Publisher, (), Producer>, D>;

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
    /// The indices of the events whose dedup id had a record.
    retired: Vec<usize>,
    /// The tag and the identity of each record that the broker confirmed.
    published: Vec<(u8, RecordId)>,
}

/// What the calls of the fixtures did, shared by every owner of the
/// partition.
#[derive(Clone, Default)]
struct Tally {
    producer: Producer,
    /// The event index of each handler call, in call order. Each call
    /// publishes its record once: at its commit, or at the end of its
    /// attempt.
    calls: Arc<Mutex<Vec<usize>>>,
    /// What each commit of the committing call saw.
    seen: Arc<Mutex<Vec<Seen>>>,
    /// Notified at the crash point of the committing call.
    crashed: Arc<Notify>,
}

/// The leaf of the fixtures. Each call writes the count collection and sends
/// one record whose tag is the event index. The call of the event at
/// `plan.at` then commits. A timer call first schedules a replacement at its
/// own time.
#[derive(Clone)]
struct Publisher {
    plan: Plan,
    /// The dedup id of each event, by index.
    ids: Arc<[Uuid]>,
    dedup: MemoryDeduplicationStore,
    tally: Tally,
}

impl Tally {
    /// Checks that `commits` commits of the call of the event at `at`
    /// returned, and what each saw. The commit retired the events of
    /// `retired(attempt)`. The broker confirmed the record of each earlier
    /// event, and one copy of its own record for each attempt of the call.
    fn check_commits(
        &self,
        at: usize,
        commits: usize,
        retired: impl Fn(usize) -> Vec<usize>,
    ) -> Result<()> {
        let own = u8::try_from(at)?;
        let seen = self.seen.lock();
        ensure!(
            seen.len() == commits,
            "{} commits returned, expected {commits}",
            seen.len()
        );
        for seen in seen.iter() {
            let expected = retired(seen.attempt);
            ensure!(
                seen.retired == expected,
                "a commit retired {:?}, expected {expected:?}",
                seen.retired
            );
            let copies = seen.published.iter().filter(|(tag, _)| *tag == own).count();
            ensure!(
                copies == seen.attempt,
                "a commit returned before the record of its attempt: {seen:?}"
            );
            for tag in 0..own {
                ensure!(
                    seen.published.iter().any(|(by, _)| *by == tag),
                    "a commit returned before the record of event {tag}: {seen:?}"
                );
            }
        }
        Ok(())
    }

    /// Checks the copies of each record of the events `0..events`.
    ///
    /// Each copy has a handler call, so recovery resent nothing. The event at
    /// `index` has `retries(index)` retry duplicates. `source(index)` is the
    /// send source of the event: each copy carries the identity that it
    /// derives.
    fn check(
        &self,
        events: usize,
        retries: impl Fn(usize) -> usize,
        source: impl Fn(usize) -> Uuid,
    ) -> Result<()> {
        let published = self.producer.published();
        let calls = self.calls.lock().clone();
        for index in 0..events {
            let tag = u8::try_from(index)?;
            let copies = published.iter().filter(|(by, _)| *by == tag).count();
            let calls = calls.iter().filter(|&&by| by == index).count();
            ensure!(
                copies == calls,
                "event {index}: {copies} copies for {calls} calls, so a recovery resent or lost \
                 its record"
            );
            ensure!(
                calls == retries(index) + 1,
                "event {index}: {calls} calls, expected {} retry duplicates",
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

impl Publisher {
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
            return Ok(index);
        }

        match self.plan.commit {
            Commit::Whole => context.commit().await.map_err(terminal)?,
            Commit::Collection => count.commit().await.map(drop).map_err(terminal)?,
        }
        let mut retired = Vec::with_capacity(self.ids.len());
        for (by, id) in self.ids.iter().enumerate() {
            if self.dedup.exists(*id).await.map_err(terminal)? {
                retired.push(by);
            }
        }
        self.tally.seen.lock().push(Seen {
            attempt,
            retired,
            published: self.tally.producer.published(),
        });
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

impl FallibleHandler for Publisher {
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
fn filter<D: DeduplicationStore>(publisher: Publisher, dedup: D) -> Filter<D> {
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
