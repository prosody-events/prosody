//! A handler can keep a clone of its message after its call. The clone keeps
//! the payload. The loader permit of the message returns when the fire ends,
//! so the next head of the key can load. A record that a caller loads outside
//! a fire keeps its permit.

use std::future::{pending, ready};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use color_eyre::eyre::{Result, bail, ensure, eyre};
use parking_lot::Mutex;
use quickcheck::{Arbitrary, Gen, QuickCheck};
use serde_json::{Value, json};
use tokio::sync::watch;
use tokio::time::timeout;

use crate::consumer::DemandType;
use crate::consumer::decode::DecodedRecord;
use crate::consumer::event_context::EventContext;
use crate::consumer::message::{ConsumerMessage, ConsumerMessageValue, ConsumerRecord};
use crate::consumer::middleware::FallibleHandler;
use crate::consumer::middleware::deduplication::{
    DeduplicationHandler, DeduplicationStore, MemoryDeduplicationStore, dedup_uuid,
};
use crate::consumer::middleware::defer::config::DeferConfiguration;
use crate::consumer::middleware::defer::decider::AlwaysDefer;
use crate::consumer::middleware::defer::error::DeferError;
use crate::consumer::middleware::defer::message::handler::MessageDeferHandler;
use crate::consumer::middleware::defer::message::store::MessageDeferStore;
use crate::consumer::middleware::defer::message::store::memory::MemoryMessageDeferStore;
use crate::consumer::middleware::providers::LeafHandler;
use crate::consumer::middleware::run::{Again, Fire, FireHandler, Fired};
use crate::consumer::middleware::tests::test_support::{
    MockEventContext, TestError, create_test_trigger_with, paused,
};
use crate::consumer::partition::{Runs, ShutdownPhase};
use crate::error::{ClassifyError, ErrorCategory};
use crate::loader::{MemoryLoader, MessageLoader};
use crate::telemetry::Telemetry;
use crate::timers::{TimerType, Trigger};
use crate::{Key, Offset, Partition, Topic};

const TOPIC: &str = "test-topic";
const KEY: &str = "k";

/// The hang guard of one fire. Time is paused, so a stalled fire reaches it
/// at once.
const HANG: Duration = Duration::from_secs(60);

/// One deferred record of a case: an excise or a message, and what its
/// first call does.
#[derive(Clone, Copy, Debug)]
struct Entry {
    excise: bool,
    first: Call,
}

/// What the first call of a record does. A later call of the same record
/// succeeds.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Call {
    Succeeds,
    Fails(ErrorCategory),
    /// The call never returns, so the hang guard drops the fire.
    Hangs,
    /// The dedup store holds the id of the record, so no call runs. A run
    /// splits at a seen head, and the head then runs alone.
    Seen,
}

/// The loader permits, the run limit, and the deferred records of a key.
#[derive(Clone, Debug)]
struct Case {
    permits: usize,
    limit: usize,
    entries: Vec<Entry>,
}

/// A handler that keeps a clone of the last record that it got, until its
/// next call replaces it. It logs the offset of each call, and whether a
/// call got a record that its dispatch already released.
#[derive(Clone, Default)]
struct Keeper {
    first: Arc<[Call]>,
    kept: Arc<Mutex<Option<ConsumerRecord<Value>>>>,
    calls: Arc<Mutex<Vec<Offset>>>,
    hung: Arc<AtomicBool>,
    early: Arc<AtomicBool>,
}

type Stack = MessageDeferHandler<
    DeduplicationHandler<LeafHandler<Keeper>, MemoryDeduplicationStore>,
    MemoryMessageDeferStore,
    MemoryLoader<Value>,
    AlwaysDefer,
>;

/// The stack over a keeper, with a loader and the defer queue of one key.
struct Fixture {
    handler: Stack,
    keeper: Keeper,
    loader: MemoryLoader<Value>,
    queue: MemoryMessageDeferStore,
    trigger: Trigger,
}

impl Arbitrary for Case {
    fn arbitrary(g: &mut Gen) -> Self {
        let calls = [
            Call::Succeeds,
            Call::Fails(ErrorCategory::Transient),
            Call::Fails(ErrorCategory::Permanent),
            Call::Fails(ErrorCategory::Terminal),
            Call::Hangs,
            Call::Seen,
        ];
        let entries = (0..=usize::arbitrary(g) % 4)
            .map(|_| Entry {
                excise: u8::arbitrary(g) % 4 == 0,
                first: *g.choose(&calls).unwrap_or(&Call::Succeeds),
            })
            .collect();
        Self {
            permits: usize::arbitrary(g) % 3 + 1,
            limit: usize::arbitrary(g) % 4 + 1,
            entries,
        }
    }

    /// Removes one entry. A case keeps at least one entry.
    fn shrink(&self) -> Box<dyn Iterator<Item = Self>> {
        let case = self.clone();
        let removable = if case.entries.len() > 1 {
            0..case.entries.len()
        } else {
            0..0
        };
        Box::new(removable.map(move |index| {
            let mut entries = case.entries.clone();
            entries.remove(index);
            Self {
                entries,
                ..case.clone()
            }
        }))
    }
}

impl Keeper {
    async fn call(&self, record: ConsumerRecord<Value>) -> Result<(), TestError> {
        let offset = record.offset();
        self.early.fetch_or(released(&record), Ordering::SeqCst);
        let first = {
            let mut calls = self.calls.lock();
            let first = !calls.contains(&offset);
            calls.push(offset);
            first
        };
        *self.kept.lock() = Some(record);

        let index = usize::try_from(offset).map_err(|_| TestError(ErrorCategory::Terminal))?;
        match self.first.get(index).filter(|_| first) {
            Some(Call::Fails(category)) => Err(TestError(*category)),
            Some(Call::Hangs) => {
                self.hung.store(true, Ordering::SeqCst);
                pending().await
            }
            Some(Call::Succeeds | Call::Seen) | None => Ok(()),
        }
    }

    /// Whether the kept record released its span and permit, with its
    /// payload intact. Fails when a call got a released record, because the
    /// dispatch must hold the span and the permit during the call.
    fn kept_released(&self) -> Result<bool> {
        ensure!(
            !self.early.load(Ordering::SeqCst),
            "a call got a record that its dispatch already released"
        );
        let kept = self.kept.lock();
        if let Some(ConsumerRecord::Message(message)) = kept.as_ref() {
            ensure!(
                *message.payload() == json!(message.offset()),
                "the kept message lost its payload"
            );
        }
        Ok(kept.as_ref().is_none_or(released))
    }
}

impl FallibleHandler for Keeper {
    type Error = TestError;
    type Output = ();
    type Payload = Value;

    async fn on_message<C>(
        &self,
        _context: C,
        message: ConsumerMessage<Value>,
        _demand_type: DemandType,
    ) -> Result<(), TestError>
    where
        C: EventContext<Payload = Value>,
    {
        self.call(ConsumerRecord::Message(message)).await
    }

    async fn on_excise<C>(
        &self,
        _context: C,
        message: ConsumerMessage<()>,
        _demand_type: DemandType,
    ) -> Result<(), TestError>
    where
        C: EventContext<Payload = Value>,
    {
        self.call(ConsumerRecord::Excise(message)).await
    }

    fn on_timer<C>(
        &self,
        _context: C,
        _trigger: Trigger,
        _demand_type: DemandType,
    ) -> impl Future<Output = Result<(), TestError>> + Send
    where
        C: EventContext<Payload = Value>,
    {
        ready(Ok(()))
    }

    async fn shutdown(self) {}
}

impl Fixture {
    /// The fixture with a loader of `permits` permits and the queue of
    /// `entries`, at offsets from zero.
    async fn new(permits: usize, entries: &[Entry]) -> Result<Self> {
        let (topic, partition) = (Topic::from(TOPIC), Partition::from(0_i32));
        let key = Key::from(KEY);
        let keeper = Keeper {
            first: entries.iter().map(|entry| entry.first).collect(),
            ..Keeper::default()
        };
        let loader = MemoryLoader::with_capacity(permits);
        let queue = MemoryMessageDeferStore::new();
        let dedup = MemoryDeduplicationStore::new();
        for (offset, entry) in (0..).zip(entries) {
            if entry.first == Call::Seen {
                let id = dedup_uuid("1", "test", TOPIC, partition, KEY.as_bytes(), None, offset);
                dedup.insert(id).await?;
            }
            if entry.excise {
                let excise = ConsumerMessageValue {
                    topic,
                    partition,
                    offset,
                    key: key.clone(),
                    ..ConsumerMessageValue::default()
                };
                loader
                    .cache_record(DecodedRecord::Excise(Arc::new(excise)))
                    .await;
            } else {
                loader.store_message(topic, partition, offset, key.clone(), json!(offset));
            }
            if offset == 0 {
                queue.defer_first_message(&key, offset).await?;
            } else {
                queue.defer_additional_message(&key, offset).await?;
            }
        }

        let telemetry = Telemetry::new();
        let handler = MessageDeferHandler {
            handler: DeduplicationHandler {
                inner: LeafHandler::new(keeper.clone()),
                store: dedup,
            },
            loader: loader.clone(),
            store: queue.clone(),
            decider: AlwaysDefer,
            config: DeferConfiguration::builder()
                .enabled(true)
                .base(Duration::from_secs(1))
                .max_delay(Duration::from_hours(1))
                .failure_threshold(0.9_f64)
                .build()?,
            topic,
            partition,
            sender: telemetry.partition_sender(topic, partition),
            source: Arc::from("test"),
            dedup_version: Arc::from("1"),
        };
        Ok(Self {
            handler,
            keeper,
            loader,
            queue,
            trigger: create_test_trigger_with(KEY, 1000, TimerType::DeferredMessage),
        })
    }

    /// Runs one fire of the key within the hang guard, as the partition
    /// does, and commits a result that settles. A run attempt that settles
    /// nothing runs again, shorter or as a single reload. A run limit of 1
    /// dispatches a single reload, as a partition without runs does. Returns
    /// whether the fire settled. The guard drops a fire whose call hung, and
    /// a stall reports the free loader permits.
    ///
    /// No run here reruns shorter. That needs a call output that does not
    /// settle, or a batch object that blocks a discard, and this leaf has
    /// neither.
    async fn fire(&self, limit: usize) -> Result<bool> {
        let dispatch = async {
            if let Some(runs) = Runs::new(limit) {
                let mut before = None;
                loop {
                    let context = MockEventContext::new();
                    let (_running, shutdown) = watch::channel(ShutdownPhase::Running);
                    let fire = Fire {
                        trigger: &self.trigger,
                        runs,
                        before: before.take(),
                        shutdown,
                    };
                    match self.handler.on_fire(context.clone(), fire).await {
                        Fired::Settle(result) => return Some((context, result)),
                        Fired::Again(_, Again::Shorter(end)) => before = Some(end),
                        Fired::Again(_, Again::Alone) => break,
                        Fired::Abandoned(_) => return None,
                    }
                }
            }
            let context = MockEventContext::new();
            let trigger = self.trigger.clone();
            let single = self
                .handler
                .on_timer(context.clone(), trigger, DemandType::Normal);
            Some((context, single.await))
        };
        let Ok(result) = timeout(HANG, Box::pin(dispatch)).await else {
            if self.keeper.hung.swap(false, Ordering::SeqCst) {
                return Ok(false);
            }
            let free = self.loader.available_permits();
            bail!("the fire stalled with {free} free loader permits");
        };

        // A terminal error abandons a single reload, as it abandons a run.
        let terminal = |(_, result): &(_, Result<_, DeferError<_, _, _, _>>)| {
            result
                .as_ref()
                .is_err_and(|error| error.classify_error() == ErrorCategory::Terminal)
        };
        let Some((context, result)) = result.filter(|settled| !terminal(settled)) else {
            return Ok(false);
        };
        self.handler.after_commit(context, result).await;
        Ok(true)
    }
}

/// Whether `record` released its span and its loader permit.
fn released(record: &ConsumerRecord<Value>) -> bool {
    match record {
        ConsumerRecord::Message(message) => message.is_released(),
        ConsumerRecord::Excise(excise) => excise.is_released(),
    }
}

/// With one loader permit and a queue of two messages, the handler keeps
/// its last message across the fires. Each fire ends, and each message gets
/// one call. The kept message keeps its payload, but not its span or its
/// permit. A run limit of 2 and a single reload both make progress.
#[test]
fn a_kept_message_returns_its_permit() -> Result<()> {
    let succeeds = Entry {
        excise: false,
        first: Call::Succeeds,
    };
    for limit in [1, 2] {
        paused(async {
            let fixture = Fixture::new(1, &[succeeds; 2]).await?;
            for fire in 1_u8..=2 {
                let settled = fixture
                    .fire(limit)
                    .await
                    .map_err(|error| eyre!("limit {limit}, fire {fire}: {error}"))?;
                ensure!(settled, "limit {limit}: fire {fire} settled nothing");
                let free = fixture.loader.available_permits();
                ensure!(
                    free == 1,
                    "limit {limit}, fire {fire}: {free} loader permits are free"
                );
                ensure!(
                    fixture.keeper.kept_released()?,
                    "limit {limit}, fire {fire}: the kept message holds its permit"
                );
            }

            let calls = fixture.keeper.calls.lock().clone();
            ensure!(calls == [0, 1], "limit {limit}: the calls were {calls:?}");
            let left = fixture.queue.get_next_deferred_message(&KEY.into()).await?;
            ensure!(left.is_none(), "limit {limit}: the queue kept {left:?}");
            ensure!(
                fixture.keeper.kept.lock().is_some(),
                "limit {limit}: the handler kept no message"
            );
            Ok(())
        })?;
    }
    Ok(())
}

/// Every fire ends, or drops only after a call that hangs. After each fire,
/// every loader permit is free and the kept record keeps only its payload.
/// This holds for single reloads and runs, messages and excises, failed and
/// hung calls, seen heads that run alone after a split, and abandoned runs. The
/// queue drains, because each fire completes its head or spends the fault of a
/// first call.
#[test]
fn prop_a_fire_returns_every_permit() {
    QuickCheck::new().quickcheck((|case| paused(check(case))) as fn(Case) -> Result<()>);
}

async fn check(case: Case) -> Result<()> {
    let fixture = Fixture::new(case.permits, &case.entries).await?;
    let key = Key::from(KEY);
    for fire in 1..=3 * case.entries.len() {
        if fixture
            .queue
            .get_next_deferred_message(&key)
            .await?
            .is_none()
        {
            return Ok(());
        }
        fixture
            .fire(case.limit)
            .await
            .map_err(|error| eyre!("fire {fire}: {error}"))?;
        let free = fixture.loader.available_permits();
        ensure!(
            free == case.permits && fixture.keeper.kept_released()?,
            "fire {fire}: {free} of {} loader permits are free",
            case.permits
        );
    }
    let left = fixture.queue.get_next_deferred_message(&key).await?;
    ensure!(left.is_none(), "the queue kept {left:?}");
    Ok(())
}

/// A record that a caller loads outside a fire keeps its permit across the
/// fires, even at the coordinates of a deferred message. This guards the
/// loader bound: a fire releases only its own records, and every load holds
/// a permit until its record drops or its dispatch ends.
#[test]
fn an_independent_load_keeps_its_permit() -> Result<()> {
    paused(async {
        let succeeds = Entry {
            excise: false,
            first: Call::Succeeds,
        };
        let fixture = Fixture::new(2, &[succeeds; 2]).await?;
        let (topic, partition) = (Topic::from(TOPIC), Partition::from(0_i32));
        let held = fixture.loader.load_message(topic, partition, 0).await?;
        for _ in 0_u8..2 {
            fixture.fire(2).await?;
        }

        let free = fixture.loader.available_permits();
        ensure!(
            free == 1 && !released(&held),
            "the fires released the independent load: {free} loader permits are free"
        );
        drop(held);
        let free = fixture.loader.available_permits();
        ensure!(free == 2, "{free} loader permits are free after the drop");
        Ok(())
    })
}
