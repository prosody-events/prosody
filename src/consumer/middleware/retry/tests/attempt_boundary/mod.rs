use super::*;
use crate::codec::{JsonCodec, JsonCodecError};
use crate::consumer::event_context::StateAccessError;
use crate::consumer::middleware::providers::LeafHandler;
use crate::consumer::middleware::tests::test_support::{
    RecordingSession, committed_json_value, recording_session,
};
use crate::state::descriptor::{CellStateError, Registered, ValueDescriptor, value_state};
use crate::state::memory::MemoryCellStore;
use crate::state::registry::{CollectionDef, CollectionDefRegistry};
use crate::state::{EventRef, StateKey, StoreOutcome};
use color_eyre::eyre::Result;
use parking_lot::Mutex;
use serde_json::{Value, json};
use std::future::ready;
use uuid::Uuid;

/// What a keyed-state read observed inside an apply hook.
#[derive(Debug, Clone, PartialEq)]
enum ReadObs {
    /// The read succeeded, carrying the visible value.
    Value(Option<Value>),
    /// The read was fenced (`StateAccessError::Terminated`).
    Terminated,
    /// Any other error (fails the assertions that expect the two above).
    Other(String),
}

/// What a checkpoint (`commit()`) observed inside an apply hook.
#[derive(Debug, Clone, PartialEq)]
enum CommitObs {
    /// The commit ran, carrying its outcome.
    Outcome(StoreOutcome),
    /// The commit was fenced (`StateAccessError::Terminated`).
    Terminated,
    /// Any other error.
    Other(String),
}

fn classify_read(r: Result<Option<Value>, CellStateError<JsonCodecError>>) -> ReadObs {
    match r {
        Ok(value) => ReadObs::Value(value),
        Err(CellStateError::Access(StateAccessError::Terminated)) => ReadObs::Terminated,
        Err(other) => ReadObs::Other(format!("{other}")),
    }
}

fn classify_commit(r: Result<StoreOutcome, CellStateError<JsonCodecError>>) -> CommitObs {
    match r {
        Ok(outcome) => CommitObs::Outcome(outcome),
        Err(CellStateError::Access(StateAccessError::Terminated)) => CommitObs::Terminated,
        Err(other) => CommitObs::Other(format!("{other}")),
    }
}

/// The message's dedup id on the session `EventRef` — the one marker the
/// boundary may record, once, for the final attempt.
const MSG_DEDUP_ID: Uuid = Uuid::from_u128(0xA11);

fn cart() -> ValueDescriptor {
    value_state::<JsonCodec>("cart")
}

fn wishlist() -> ValueDescriptor {
    value_state::<JsonCodec>("wishlist")
}

/// Fails attempt 1 (`Normal`) after staging `cart`; succeeds attempt 2
/// (`Failure`) after staging `wishlist`. The two attempts touch
/// **disjoint** collections, so a leaked attempt-1 write would surface
/// as a committed `cart`.
#[derive(Clone)]
struct AttemptAwareHandler {
    calls: Arc<AtomicUsize>,
}

impl AttemptAwareHandler {
    async fn handle<C>(&self, context: C, demand_type: DemandType) -> Result<(), TestError>
    where
        C: EventContext<Payload = Value>,
    {
        self.calls.fetch_add(1, Ordering::SeqCst);
        match demand_type {
            DemandType::Normal => {
                let handle = context
                    .state(Registered::new(cart()))
                    .map_err(|_| TestError(ErrorCategory::Terminal))?;
                handle
                    .set(json!({ "attempt": 1_i32 }))
                    .await
                    .map_err(|_| TestError(ErrorCategory::Terminal))?;
                Err(TestError(ErrorCategory::Transient))
            }
            DemandType::Failure { .. } => {
                let handle = context
                    .state(Registered::new(wishlist()))
                    .map_err(|_| TestError(ErrorCategory::Terminal))?;
                handle
                    .set(json!({ "attempt": 2_i32 }))
                    .await
                    .map_err(|_| TestError(ErrorCategory::Terminal))?;
                Ok(())
            }
        }
    }
}

impl FallibleHandler for AttemptAwareHandler {
    type Error = TestError;
    type Output = ();
    type Payload = Value;

    async fn on_excise<C>(
        &self,
        context: C,
        _message: ConsumerMessage<()>,
        demand_type: DemandType,
    ) -> Result<Self::Output, Self::Error>
    where
        C: EventContext<Payload = Self::Payload>,
    {
        self.handle(context, demand_type).await
    }

    async fn on_message<C>(
        &self,
        context: C,
        _message: ConsumerMessage<Self::Payload>,
        demand_type: DemandType,
    ) -> Result<Self::Output, Self::Error>
    where
        C: EventContext<Payload = Self::Payload>,
    {
        self.handle(context, demand_type).await
    }

    fn on_timer<C>(
        &self,
        _context: C,
        _trigger: Trigger,
        _demand_type: DemandType,
    ) -> impl Future<Output = Result<Self::Output, Self::Error>>
    where
        C: EventContext<Payload = Self::Payload>,
    {
        ready(Ok(()))
    }

    async fn shutdown(self) {}
}

/// Retry over a real session. Attempt 1 buffers `cart` and fails `Transient`.
/// `next_attempt` calls `reset`, which discards the write and opens the next
/// attempt.
///
/// Attempt 2 stages `wishlist` and succeeds. The leaf stages only the
/// work of attempt 2. `settle` promotes it and records the marker of the final
/// attempt once. The committed state shows `wishlist` and no `cart`.
///
/// Removing the discard of the reset fails this test. The `cart` write of
/// attempt 1 would stay in the dirty overlay. The attempt stage would stage it
/// beside `wishlist`. The read-back would then find `cart` committed.
#[tokio::test]
async fn retry_isolates_dirty_between_attempts_and_records_one_marker() -> Result<()> {
    let mut registry = CollectionDefRegistry::default();
    registry.register(&cart(), CollectionDef::new(None))?;
    registry.register(&wishlist(), CollectionDef::new(None))?;
    let state_key = StateKey::new(Uuid::from_u128(0xE), Arc::from("user-1"));
    let (session, cell_store, _dirty, recorded) = recording_session(
        registry,
        state_key.clone(),
        EventRef::Message {
            dedup_id: MSG_DEDUP_ID,
        },
    );
    let calls = Arc::new(AtomicUsize::new(0));
    let handler = AttemptAwareHandler {
        calls: calls.clone(),
    };
    let retry_handler = create_retry_handler(LeafHandler::new(handler), 10);
    let context = MockEventContext::new().with_session(session);

    let tracker = create_offset_tracker();
    let uncommitted_offset = tracker.take(0).await?;
    let message = create_test_message()?;
    let uncommitted_message = message.into_uncommitted(uncommitted_offset);

    EventHandler::on_message(
        &retry_handler,
        context,
        uncommitted_message,
        DemandType::Normal,
    )
    .await;

    assert_eq!(
        calls.load(Ordering::SeqCst),
        2,
        "one failed then one ok attempt"
    );
    assert_eq!(
        committed_json_value(&cell_store, state_key.clone(), "wishlist").await?,
        Some(json!({ "attempt": 2_i32 })),
        "attempt 2's write must be committed",
    );
    assert_eq!(
        committed_json_value(&cell_store, state_key.clone(), "cart").await?,
        None,
        "attempt 1's discarded write must NOT leak into the committed state",
    );
    assert_eq!(
        recorded.lock().clone(),
        vec![MSG_DEDUP_ID],
        "a retried event records exactly one marker — the final attempt's",
    );
    assert_eq!(
        tracker.shutdown().await,
        Some(0),
        "the offset commits after the successful retry",
    );
    Ok(())
}

// --- the hook-view arms of the redispatch step: the final hook and the
// expired intermediate ---

/// Fails attempt 1 (`Normal`) Transient; on attempt 2 (`Failure`) stages
/// `wishlist = {attempt:2}` and succeeds. Its `after_commit` re-reads
/// `wishlist` through the (rescoped) hook context and records the outcome.
#[derive(Clone)]
struct FinalHookReadHandler {
    read: Arc<Mutex<Option<ReadObs>>>,
}

impl FinalHookReadHandler {
    async fn handle<C>(&self, context: C, demand_type: DemandType) -> Result<(), TestError>
    where
        C: EventContext<Payload = Value>,
    {
        match demand_type {
            DemandType::Normal => Err(TestError(ErrorCategory::Transient)),
            DemandType::Failure { .. } => {
                let handle = context
                    .state(Registered::new(wishlist()))
                    .map_err(|_| TestError(ErrorCategory::Terminal))?;
                handle
                    .set(json!({ "attempt": 2_i32 }))
                    .await
                    .map_err(|_| TestError(ErrorCategory::Terminal))?;
                Ok(())
            }
        }
    }
}

impl FallibleHandler for FinalHookReadHandler {
    type Error = TestError;
    type Output = ();
    type Payload = Value;

    async fn on_excise<C>(
        &self,
        context: C,
        _message: ConsumerMessage<()>,
        demand_type: DemandType,
    ) -> Result<Self::Output, Self::Error>
    where
        C: EventContext<Payload = Self::Payload>,
    {
        self.handle(context, demand_type).await
    }

    async fn on_message<C>(
        &self,
        context: C,
        _message: ConsumerMessage<Self::Payload>,
        demand_type: DemandType,
    ) -> Result<Self::Output, Self::Error>
    where
        C: EventContext<Payload = Self::Payload>,
    {
        self.handle(context, demand_type).await
    }

    fn on_timer<C>(
        &self,
        _context: C,
        _trigger: Trigger,
        _demand_type: DemandType,
    ) -> impl Future<Output = Result<Self::Output, Self::Error>>
    where
        C: EventContext<Payload = Self::Payload>,
    {
        ready(Ok(()))
    }

    async fn after_commit<C>(&self, context: C, _result: Result<Self::Output, Self::Error>)
    where
        C: EventContext<Payload = Self::Payload>,
    {
        let obs = match context.state(Registered::new(wishlist())) {
            Ok(handle) => classify_read(handle.get().await),
            Err(e) => ReadObs::Other(format!("bind: {e}")),
        };
        *self.read.lock() = Some(obs);
    }

    async fn shutdown(self) {}
}

/// Builds the recording-session fixture and mock context the hook-view
/// pins share; returns the pieces they assert on.
fn hook_fixture(
    handler_registry: impl FnOnce(&mut CollectionDefRegistry) -> Result<()>,
) -> Result<(
    MockEventContext<Value, RecordingSession>,
    MemoryCellStore,
    StateKey,
)> {
    let mut registry = CollectionDefRegistry::default();
    handler_registry(&mut registry)?;
    let state_key = StateKey::new(Uuid::from_u128(0xF00), Arc::from("user-1"));
    let (session, cell_store, _dirty, _recorded) = recording_session(
        registry,
        state_key.clone(),
        EventRef::Message {
            dedup_id: MSG_DEDUP_ID,
        },
    );
    Ok((
        MockEventContext::new().with_session(session),
        cell_store,
        state_key,
    ))
}

/// Final hook reads settled state — simple: after one retry the final
/// `after_commit` reads attempt 2's `wishlist` — the post-settle read
/// contract survives a retry. (The final context is already current here,
/// so this arm is the green baseline; the redispatch step matters in
/// the nested arm.)
#[tokio::test]
async fn final_hook_reads_settled_state_after_retry() -> Result<()> {
    let read = Arc::new(Mutex::new(None));
    let handler = FinalHookReadHandler { read: read.clone() };
    let retry_handler = create_retry_handler(LeafHandler::new(handler), 10);
    let (context, cell_store, state_key) =
        hook_fixture(|r| Ok(r.register(&wishlist(), CollectionDef::new(None))?))?;

    let tracker = create_offset_tracker();
    let uncommitted = create_test_message()?.into_uncommitted(tracker.take(0).await?);
    EventHandler::on_message(&retry_handler, context, uncommitted, DemandType::Normal).await;

    assert_eq!(
        read.lock().clone(),
        Some(ReadObs::Value(Some(json!({ "attempt": 2_i32 })))),
        "the final after_commit reads attempt 2's committed wishlist",
    );
    assert_eq!(
        committed_json_value(&cell_store, state_key, "wishlist").await?,
        Some(json!({ "attempt": 2_i32 })),
        "wishlist committed",
    );
    let _ = tracker.shutdown().await;
    Ok(())
}

/// The final hook reads the settled state. A nested inner retry opens new
/// attempts during the outer attempt, so the final context of the outer
/// attempt is stale. The settle step gives the hook a current context, so the
/// read of `after_commit` still sees the settled `wishlist`. Without the
/// `redispatch` step in `fire_apply_hooks`, the read fails `Terminated`.
#[tokio::test]
async fn final_hook_reads_settled_state_under_nested_retry() -> Result<()> {
    let read = Arc::new(Mutex::new(None));
    let handler = FinalHookReadHandler { read: read.clone() };
    // Inner retry (FallibleHandler) drives the attempts and resets the
    // session; the outer retry (EventHandler) settles on its own
    // attempt-1 context, now stale relative to the inner's resets.
    let nested = create_retry_handler(create_retry_handler(LeafHandler::new(handler), 10), 10);
    let (context, cell_store, state_key) =
        hook_fixture(|r| Ok(r.register(&wishlist(), CollectionDef::new(None))?))?;

    let tracker = create_offset_tracker();
    let uncommitted = create_test_message()?.into_uncommitted(tracker.take(0).await?);
    EventHandler::on_message(&nested, context, uncommitted, DemandType::Normal).await;

    assert_eq!(
        read.lock().clone(),
        Some(ReadObs::Value(Some(json!({ "attempt": 2_i32 })))),
        "the redispatch step gives the final hook the current scope, so its read sees the settled \
         wishlist despite the inner retry's resets",
    );
    assert_eq!(
        committed_json_value(&cell_store, state_key, "wishlist").await?,
        Some(json!({ "attempt": 2_i32 })),
        "wishlist committed",
    );
    let _ = tracker.shutdown().await;
    Ok(())
}

/// Fails attempts until `succeed_on`, staging `cart = {attempt:n}` each
/// attempt; its intermediate `after_abort` (fired between attempts with the
/// EXPIRED pre-verb context) tries to read and `commit()` `cart`, recording
/// both observations.
mod intermediate_hooks;
