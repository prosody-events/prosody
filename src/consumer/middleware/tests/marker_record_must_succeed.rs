//! The success-path marker record is **must-succeed**: `settle` retries a
//! failed record of ANY category — Transient, Terminal, and Permanent alike —
//! until the marker lands. Only shutdown stops it, and then the source
//! aborts. The marker is framework bookkeeping, never a data rejection. A
//! skipped record can let a committed message run again after a later event
//! replaces its collection evidence. The marker itself is the session's
//! boundary-readable event identity (`message_marker()`), so these pins also
//! prove the identity sources: a message session records its `EventRef`
//! dedup id; a pure timer session records nothing.
use super::*;
use crate::consumer::middleware::deduplication::DeduplicationStore;
use crate::consumer::middleware::tests::test_support::{
    TestError as StoreError, committed_value, is_provisional, paused,
};
use crate::consumer::partition::ShutdownPhase;
use crate::loader::MemoryLoader;
use crate::state::descriptor::{Registered, ValueDescriptor, value_state};
use crate::state::dirty::DirtyStore;
use crate::state::memory::{MemoryCellStore, MemoryCells};
use crate::state::publisher::TopicRoutes;
use crate::state::registry::{CollectionDef, CollectionDefRegistry};
use crate::state::session::{KeyedStateSession, SessionParts, TerminationWatch};
use crate::state::{
    CollectionId, EventRef, MemoryBackend, StateKey, StateName, StateType, TimerEventRef,
};
use crate::timers::datetime::CompactDateTime;
use crate::timers::duration::CompactDuration;
use color_eyre::eyre::{Result, ensure};
use quickcheck::QuickCheck;
use serde_json::json;
use std::future::ready;
use tokio::sync::watch;
use uuid::Uuid;

/// Oracle whose `record_message` fails a configured number of times with a
/// configured category before succeeding, logging every recorded id;
/// `resolve` always answers Committed. With `stop`, each failure requests
/// shutdown of that context.
#[derive(Clone)]
struct FlakyMarkerDedup {
    remaining: Arc<AtomicUsize>,
    category: ErrorCategory,
    recorded: Arc<Mutex<Vec<Uuid>>>,
    stop: Option<MockEventContext>,
}

impl FlakyMarkerDedup {
    fn new(fail_count: usize, category: ErrorCategory) -> Self {
        Self {
            remaining: Arc::new(AtomicUsize::new(fail_count)),
            category,
            recorded: Arc::default(),
            stop: None,
        }
    }

    fn recorded(&self) -> Vec<Uuid> {
        self.recorded.lock().clone()
    }
}

impl DeduplicationStore for FlakyMarkerDedup {
    type Error = StoreError;

    fn insert(&self, dedup_id: Uuid) -> impl Future<Output = Result<(), Self::Error>> {
        // While the countdown is positive, decrement it and inject one
        // more failure; once exhausted, record the marker.
        if self
            .remaining
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
            .is_ok()
        {
            if let Some(context) = &self.stop {
                context.request_shutdown();
            }
            return ready(Err(StoreError(self.category)));
        }
        self.recorded.lock().push(dedup_id);
        ready(Ok(()))
    }

    fn exists(&self, id: Uuid) -> impl Future<Output = Result<bool, Self::Error>> {
        ready(Ok(self.recorded.lock().contains(&id)))
    }
}

type FlakyBackend = MemoryBackend<FlakyMarkerDedup, MemoryCellStore>;
type FlakySession = KeyedStateSession<FlakyBackend, MemoryLoader<serde_json::Value>>;

/// The fixed message dedup id the sessions below carry on their
/// `EventRef` — the identity the boundary reads and records.
const DEDUP_ID: Uuid = Uuid::from_u128(0xFEE1);

fn cart() -> ValueDescriptor {
    value_state("cart")
}

/// A real session for `event` whose marker record routes through
/// `oracle`, plus the shared durable cell store and the `cart`
/// collection id for post-settle inspection.
fn flaky_session(
    dedup: FlakyMarkerDedup,
    event: EventRef,
) -> Result<(FlakySession, MemoryCellStore, CollectionId)> {
    let mut registry = CollectionDefRegistry::default();
    registry.register(&cart(), CollectionDef::new(None))?;
    let registry = Arc::new(registry);
    let cell_store = MemoryCellStore::new(MemoryCells::new());
    let (_shutdown_tx, shutdown_rx) = watch::channel(ShutdownPhase::default());
    let (_cancel_tx, cancel_rx) = watch::channel(false);
    let state_key = StateKey::new(Uuid::from_u128(0xD), Arc::from("user-1"));
    let session = KeyedStateSession::new(SessionParts {
        cell: cell_store.clone(),
        dirty: Arc::new(DirtyStore::new()),
        dedup,
        loader: MemoryLoader::new(),
        registry,
        state_key: state_key.clone(),
        event,
        dedup_ttl: CompactDuration::new(30),
        checks: (),
        routes: TopicRoutes::Unpublished,
        termination: TerminationWatch::new(shutdown_rx, cancel_rx),
    });
    let cart_id = CollectionId::new(
        state_key,
        StateType::Application,
        StateName::try_new("cart")?,
    );
    Ok((session, cell_store, cart_id))
}

/// The marker gate of each final result. A success of a message records its
/// marker. A final Permanent error of a message records its marker
/// best-effort, so the failure deduplicates on redelivery. A final Transient
/// error records no marker. A pure timer records no message marker on any
/// path, because its session has no `message_marker()`. No final error
/// stages the buffered write, and only a success promotes it. Every final
/// commits its source.
#[tokio::test]
async fn finals_record_only_the_marker_of_a_message() -> Result<()> {
    let message = EventRef::Message { dedup_id: DEDUP_ID };
    let timer = EventRef::Timer(TimerEventRef::new(
        TimerType::Application,
        CompactDateTime::from(1000_u32),
        0,
    ));
    let (permanent, transient) = (ErrorCategory::Permanent, ErrorCategory::Transient);
    let cases = [
        (message, Ok(0), vec![DEDUP_ID]),
        (message, Err(permanent), vec![DEDUP_ID]),
        (message, Err(transient), vec![]),
        (timer, Ok(0), vec![]),
        (timer, Err(permanent), vec![]),
        (timer, Err(transient), vec![]),
    ];
    for (event, category, expected) in cases {
        let dedup = FlakyMarkerDedup::new(0, ErrorCategory::Transient);
        let (session, cell_store, cart_id) = flaky_session(dedup.clone(), event)?;
        let context = MockEventContext::new().with_session(session);
        let handle = context.state(Registered::new(cart()))?;
        handle.set(json!({ "x": 1_i32 })).await?;
        let (guard, committed, aborted) = RecordingGuard::new();

        let result = category.map_err(|category| TestError(category, "final"));
        let success = result.is_ok();
        if success {
            let _ = end_attempt(&context, RunList::default()).await;
        }
        settle(&ProbeHandler::ok(0), context, One(guard, result)).await;

        let case = format!("{event:?} with {category:?}");
        ensure!(
            dedup.recorded() == expected,
            "{case} recorded {:?}",
            dedup.recorded()
        );
        ensure!(
            !is_provisional(&cell_store, &cart_id).await?,
            "{case} left a provisional cell"
        );
        let promoted = committed_value(&cell_store, &cart_id).await?.is_some();
        ensure!(promoted == success, "{case} promoted {promoted}");
        let ends = (
            committed.load(Ordering::SeqCst),
            aborted.load(Ordering::SeqCst),
        );
        ensure!(ends == (1, 0), "{case} committed and aborted {ends:?}");
    }
    Ok(())
}

/// Store failures cannot skip the message dedup record. The source commits
/// once, after the dedup record succeeds. With `stop`, each failure requests
/// shutdown, so a record that fails stops, and the source aborts after the
/// promote. Each iteration uses paused time for retry backoff.
#[test]
fn prop_marker_record_gates_the_commit() {
    fn property(fail_count: u8, category_sel: u8, stop: bool) -> Result<()> {
        let fail_count = usize::from(fail_count % 6);
        let category = match category_sel % 3 {
            0 => ErrorCategory::Transient,
            1 => ErrorCategory::Permanent,
            _ => ErrorCategory::Terminal,
        };
        let lands = !stop || fail_count == 0;
        paused(async move {
            let partition = MockEventContext::new();
            let dedup = FlakyMarkerDedup {
                stop: stop.then(|| partition.sibling()),
                ..FlakyMarkerDedup::new(fail_count, category)
            };
            let event = EventRef::Message { dedup_id: DEDUP_ID };
            let (session, cell_store, cart_id) = flaky_session(dedup.clone(), event)?;
            let context = partition.with_session(session);
            let handle = context.state(Registered::new(cart()))?;
            handle.set(json!({ "x": 1_i32 })).await?;

            let handler = ProbeHandler::ok(0);
            let (guard, committed, aborted) = RecordingGuard::new();

            let _ = end_attempt(&context, RunList::default()).await;
            settle(&handler, context, One(guard, Ok(0))).await;

            let committed = committed.load(Ordering::SeqCst);
            let aborted = aborted.load(Ordering::SeqCst);
            let recorded = dedup.recorded();
            let provisional = is_provisional(&cell_store, &cart_id).await?;
            let promoted = committed_value(&cell_store, &cart_id).await?.is_some();
            let expected: &[Uuid] = if lands { &[DEDUP_ID] } else { &[] };
            ensure!(
                (committed, aborted) == (usize::from(lands), usize::from(!lands))
                    && recorded == expected
                    && !provisional
                    && promoted,
                "category={category:?} fail_count={fail_count} stop={stop}: committed={committed} \
                 aborted={aborted} recorded={recorded:?} provisional={provisional} \
                 promoted={promoted}"
            );
            Ok(())
        })
    }
    QuickCheck::new().quickcheck(property as fn(u8, u8, bool) -> Result<()>);
}
