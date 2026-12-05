//! A run whose settle stops after its promote keeps every message's id.
//!
//! The first owner promotes a run's stage, records a prefix of its ids, and
//! then its future drops, as at a crash. The next owner admits the key. The
//! Committed row carries the run list, so admission records every id of the
//! run, and the run's writes stay committed.

use std::collections::{HashSet, VecDeque};
use std::future::pending;
use std::sync::Arc;
use std::time::Duration;

use color_eyre::eyre::{Result, bail, ensure};
use parking_lot::Mutex;
use quickcheck::QuickCheck;
use serde_json::{Value, json};
use tokio::runtime::Builder;
use tokio::time::timeout;
use uuid::Uuid;

use super::{COUNT, Event, IDENTITY, Leaf, Script, Step, events, tracker};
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
use crate::consumer::partition::run::process_run;
use crate::loader::MemoryLoader;
use crate::state::StateKey;
use crate::state::descriptor::value_state;
use crate::state::manager::{PartitionStateManager, test_manager};
use crate::state::memory::{MemoryCellStore, MemoryCells};
use crate::state::registry::{CollectionDef, CollectionDefRegistry};
use crate::timers::test_support::setup_timer_manager;

/// A dedup store whose inserts of `blocked` ids never finish.
#[derive(Clone)]
struct Stalled {
    inner: MemoryDeduplicationStore,
    blocked: Arc<Mutex<HashSet<Uuid>>>,
}

impl DeduplicationStore for Stalled {
    type Error = <MemoryDeduplicationStore as DeduplicationStore>::Error;

    async fn exists(&self, id: Uuid) -> Result<bool, Self::Error> {
        self.inner.exists(id).await
    }

    async fn insert(&self, id: Uuid) -> Result<(), Self::Error> {
        if self.blocked.lock().contains(&id) {
            pending::<()>().await;
        }
        self.inner.insert(id).await
    }
}

/// Every id of a run whose records stopped after `recorded` ids ends in the
/// dedup store after the next owner's admission, and a second admission
/// changes nothing.
#[test]
fn prop_crashed_run_records_every_id() {
    fn property(length: u8, recorded: u8) -> Result<bool> {
        let length = usize::from(length % 7 + 2);
        let recorded = usize::from(recorded) % length;
        Builder::new_current_thread()
            .enable_all()
            .start_paused(true)
            .build()?
            .block_on(crash(length, recorded))?;
        Ok(true)
    }
    QuickCheck::new().quickcheck(property as fn(u8, u8) -> Result<bool>);
}

async fn crash(length: usize, recorded: usize) -> Result<()> {
    let raw = MemoryCellStore::new(MemoryCells::new());
    let dedup = MemoryDeduplicationStore::new();
    let mut registry = CollectionDefRegistry::default();
    registry.register(&value_state::<JsonCodec>(COUNT), CollectionDef::new(None))?;
    let registry = Arc::new(registry);
    let segment = Uuid::new_v4();
    let stalled = Stalled {
        inner: dedup.clone(),
        blocked: Arc::default(),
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
    let shutdown_rx = shutdown.subscribe();

    let script = Script {
        messages: vec![(0, Step::Count); length],
        limit: length,
    };
    let handler = retry(DeduplicationHandler {
        inner: LeafHandler::new(Leaf::new(Arc::new(script.clone()))),
        store: stalled.clone(),
    })?;
    let tracker = tracker(length);
    let (events, ids) = events(&script, &tracker).await?;
    let mut queue: VecDeque<Event> = events.into_iter().map(|(_, event)| event).collect();
    stalled.blocked.lock().extend(ids.iter().skip(recorded));

    let (Some(head), Some(runs)) = (queue.pop_front(), Runs::new(length)) else {
        bail!("the run has no head");
    };
    let Unit::Run(run) = runs.gather(head, &mut queue) else {
        bail!("the queue formed no run");
    };
    let services = Services {
        shutdown_rx: &shutdown_rx,
        timer_manager: &timers,
        state_manager: &first,
    };
    let settled = timeout(
        Duration::from_secs(600),
        Box::pin(process_run(run, &handler, services, IDENTITY)),
    )
    .await;
    ensure!(settled.is_err(), "the run settled through a stalled record");

    let next = test_manager(
        raw.clone(),
        dedup.clone(),
        registry,
        segment,
        (),
        MemoryLoader::<Value>::new(),
    );
    let state = StateKey::new(segment, Arc::from("k0"));
    for admission in 0..2_u8 {
        next.admit(Arc::from("k0"), &timers, &shutdown_rx).await;
        for (index, id) in ids.iter().enumerate() {
            ensure!(
                dedup.exists(*id).await?,
                "admission {admission}: id {index} is missing"
            );
        }
        let count = committed_json_value(&raw, state.clone(), COUNT).await?;
        ensure!(
            count == Some(json!(length)),
            "admission {admission}: count {count:?}"
        );
    }
    shutdown.send_replace(ShutdownPhase::Cancelling);
    Ok(())
}
