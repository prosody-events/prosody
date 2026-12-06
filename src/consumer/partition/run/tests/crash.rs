//! A run whose settle stops in its records keeps every message's id.
//!
//! The first owner settles a run, records a prefix of its ids, and then its
//! future drops, as at a crash. A drain can cut the run first. The next owner
//! admits the key. After a promote, the Committed row lists the ids of the
//! calls, so admission records each of them, and the run's writes stay
//! committed. A clean run has no Committed row, so its recorded ids stay a
//! prefix in offset order. The next owner then gets every message again, and
//! processes them alone or in runs.

use std::collections::{HashSet, VecDeque};
use std::future::pending;
use std::sync::Arc;
use std::time::Duration;

use color_eyre::eyre::{Result, bail, ensure};
use quickcheck::QuickCheck;
use serde_json::{Value, json};
use tokio::runtime::Builder;
use tokio::sync::watch;
use tokio::time::timeout;
use uuid::Uuid;

use super::shutdown::Signal;
use super::{Adapter, COUNT, Event, IDENTITY, Leaf, Script, Step, drain, events, tracker};
use crate::codec::JsonCodec;
use crate::consumer::middleware::deduplication::{
    DeduplicationHandler, DeduplicationStore, MemoryDeduplicationStore,
};
use crate::consumer::middleware::providers::LeafHandler;
use crate::consumer::middleware::tests::test_support::committed_json_value;
use crate::consumer::middleware::tests::test_support::faults::retry;
use crate::consumer::partition::ShutdownPhase;
use crate::consumer::partition::dispatch::Services;
use crate::consumer::partition::keyed::{Gather, Runs, Unit};
use crate::consumer::partition::run::{Alerts, process_run};
use crate::loader::{MemoryLoader, MessageLoader};
use crate::state::StateKey;
use crate::state::descriptor::value_state;
use crate::state::manager::{Admission, PartitionStateManager, test_manager};
use crate::state::memory::{MemoryCellStore, MemoryCells};
use crate::state::registry::{CollectionDef, CollectionDefRegistry};
use crate::state::session::EventSession;
use crate::timers::test_support::setup_timer_manager;

/// A dedup store whose inserts of `blocked` ids never finish.
#[derive(Clone)]
struct Stalled {
    inner: MemoryDeduplicationStore,
    blocked: Arc<HashSet<Uuid>>,
}

impl DeduplicationStore for Stalled {
    type Error = <MemoryDeduplicationStore as DeduplicationStore>::Error;

    async fn exists(&self, id: Uuid) -> Result<bool, Self::Error> {
        self.inner.exists(id).await
    }

    async fn insert(&self, id: Uuid) -> Result<(), Self::Error> {
        if self.blocked.contains(&id) {
            pending::<()>().await;
        }
        self.inner.insert(id).await
    }
}

/// A run of `length` messages drains at call `ran`, and its records stop
/// after `recorded` ids. After the next owner's admission, the id of each
/// call of a run that wrote is in the dedup store, and no other id is. A
/// clean run keeps its recorded prefix. A second admission changes nothing.
/// After the next owner processes the messages again, with `runs` or alone,
/// every id has a record and each message counted once.
#[test]
fn prop_crashed_run_records_every_id() {
    fn property(length: u8, ran: u8, recorded: u8, clean: bool, runs: bool) -> Result<bool> {
        let length = usize::from(length % 7 + 2);
        let ran = usize::from(ran) % length + 1;
        let recorded = usize::from(recorded) % ran;
        Builder::new_current_thread()
            .enable_all()
            .start_paused(true)
            .build()?
            .block_on(crash(length, ran, recorded, clean, runs))?;
        Ok(true)
    }
    QuickCheck::new().quickcheck(property as fn(u8, u8, u8, bool, bool) -> Result<bool>);
}

async fn crash(length: usize, ran: usize, recorded: usize, clean: bool, runs: bool) -> Result<()> {
    let raw = MemoryCellStore::new(MemoryCells::new());
    let dedup = MemoryDeduplicationStore::new();
    let mut registry = CollectionDefRegistry::default();
    registry.register(&value_state::<JsonCodec>(COUNT), CollectionDef::new(None))?;
    let registry = Arc::new(registry);
    let segment = Uuid::new_v4();
    let script = Arc::new(Script {
        messages: vec![(0, if clean { Step::Pass } else { Step::Count }); length],
        limit: length,
        heals: 0,
    });
    let tracker = tracker(length);
    let (events, ids) = events(&script, &tracker).await?;
    let mut queue: VecDeque<Event> = events.into_iter().map(|(_, event)| event).collect();
    let stalled = Stalled {
        inner: dedup.clone(),
        blocked: Arc::new(ids.iter().skip(recorded).copied().collect()),
    };
    let first = test_manager(
        raw.clone(),
        stalled.clone(),
        registry.clone(),
        segment,
        (),
        MemoryLoader::<Value>::new(),
    );
    let (_stream, timers, shutdown) = setup_timer_manager().await?;
    let shutdown = Arc::new(shutdown);
    let shutdown_rx = shutdown.subscribe();
    let signal = Signal {
        at: ran,
        phase: ShutdownPhase::Draining,
        shutdown: shutdown.clone(),
    };
    let handler = retry(DeduplicationHandler {
        inner: LeafHandler::new(Leaf::new(script.clone(), Some(signal))),
        store: stalled,
    })?;

    let Some(limit) = Runs::new(length) else {
        bail!("a run limit of {length} forms no run");
    };
    let Some(head) = queue.pop_front() else {
        bail!("the run has no head");
    };
    let Unit::Run(run) = limit.gather(head, &mut queue) else {
        bail!("the queue formed no run");
    };
    let services = Services {
        shutdown_rx: &shutdown_rx,
        timer_manager: &timers,
        state_manager: &first,
    };
    let alerts = Alerts::default();
    let process = Box::pin(process_run(run, &handler, services, IDENTITY, &alerts));
    let stalled = timeout(Duration::from_secs(600), process).await.is_err();
    ensure!(stalled, "the run settled through a stalled record");

    let next = test_manager(
        raw.clone(),
        dedup.clone(),
        registry,
        segment,
        (),
        MemoryLoader::<Value>::new(),
    );
    check_ids(&dedup, &ids, recorded, "before admission").await?;
    let state = StateKey::new(segment, Arc::from("k0"));
    let (_running, next_rx) = watch::channel(ShutdownPhase::Running);
    // A clean run promoted nothing, so admission keeps the recorded prefix.
    let (kept, expected) = (
        if clean { recorded } else { ran },
        (!clean).then(|| json!(ran)),
    );
    for admission in 0..2_u8 {
        let admitted = next.admit(Arc::from("k0"), &timers, &next_rx).await;
        ensure!(
            admitted == Admission::Fresh,
            "admission {admission}: {admitted:?}"
        );
        check_ids(&dedup, &ids, kept, &format!("admission {admission}")).await?;
        let count = committed_json_value(&raw, state.clone(), COUNT).await?;
        ensure!(
            count == expected,
            "admission {admission}: count {count:?}, expected {expected:?}"
        );
    }

    let services = Services {
        shutdown_rx: &next_rx,
        timer_manager: &timers,
        state_manager: &next,
    };
    redeliver(&script, runs.then_some(limit), &dedup, services).await?;
    check_ids(&dedup, &ids, length, "the next owner").await?;
    let count = committed_json_value(&raw, state, COUNT).await?;
    ensure!(
        count == (!clean).then(|| json!(length)),
        "the next owner: count {count:?}"
    );
    shutdown.send_replace(ShutdownPhase::Cancelling);
    Ok(())
}

/// Delivers every message of `script` again to the owner of `services`, as
/// after a crash before any offset commit. It processes them alone, or in
/// runs up to `runs`.
async fn redeliver<M>(
    script: &Arc<Script>,
    runs: Option<Runs>,
    dedup: &MemoryDeduplicationStore,
    services: Services<'_, Adapter, M>,
) -> Result<()>
where
    M: PartitionStateManager<Session: EventSession<Loader: MessageLoader<Payload = Value>>>,
{
    let handler = retry(DeduplicationHandler {
        inner: LeafHandler::new(Leaf::new(script.clone(), None)),
        store: dedup.clone(),
    })?;
    let tracker = tracker(script.messages.len());
    let (events, _ids) = events(script, &tracker).await?;
    let queue = events.into_iter().map(|(_, event)| event).collect();
    drain(queue, runs, &handler, services).await;
    Ok(())
}

/// Checks that `dedup` holds the first `kept` of `ids`, and no other id.
async fn check_ids(
    dedup: &MemoryDeduplicationStore,
    ids: &[Uuid],
    kept: usize,
    when: &str,
) -> Result<()> {
    for (index, id) in ids.iter().enumerate() {
        ensure!(
            dedup.exists(*id).await? == (index < kept),
            "{when}: id {index} differs from a prefix of {kept} ids"
        );
    }
    Ok(())
}
