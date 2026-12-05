//! The event settlement boundary.
//!
//! The leaf stages keyed state at the end of each successful attempt, inside
//! retry, concurrently with the first phase of the attempt's batch objects.
//! The boundary closes the session gate after the middleware stack returns.
//! Then it takes that stage result. A successful final result promotes the
//! stage, records the message dedup id, and commits the source. Every other
//! non-terminal result restores the stage before the source commits. A
//! terminal result abandons the source and leaves the stage to admission. The
//! blanket `EventHandler` implementation and `RetryHandler` use this same
//! boundary.
//!
//! A rejected stage records no dedup id. The source commits only after state
//! resolution.
//!
//! Apply hooks run after the permit drops. The boundary re-pins their context
//! so reads observe the settled state.

use std::future::Future;

use tracing::error;

use super::FallibleHandler;
use crate::consumer::Uncommitted;
use crate::consumer::event_context::EventContext;
use crate::error::{ClassifyError, ErrorCategory, RetryAlert};
use crate::state::access::StateAccessError;
use crate::state::descriptor::Registered;
use crate::state::marker::RunList;
use crate::state::retry::{Step, retry_step, retry_until_done};
use crate::state::session::sealed::{MarkerIdentity, StateLifecycle};
use crate::state::session::{LifecycleAccess, OpPermit, StageResult, StageVote};

mod run;

pub(crate) use run::{RunOutcome, settle_run};

/// The dedup record of a final success. It repeats every failure, so its
/// rejection text says so.
pub(super) const RECORD_REQUIRED: Step<'static> = Step {
    action: "record the message ID for deduplication",
    key: None,
    collection: None,
    on_rejection: "The store rejected the record. The event cannot finish until the store accepts \
                   it, so Prosody retries every second. Find why the store rejects this write.",
};

/// The dedup record of a permanent failure. A rejection skips it.
const RECORD_BEST_EFFORT: Step<'static> = Step {
    action: "record the message ID for deduplication",
    key: None,
    collection: None,
    on_rejection: "The store rejected the record, so a redelivery of this message can reach the \
                   handler again.",
};

/// Gives the settlement boundary access to the sealed session lifecycle.
/// Other middleware uses the narrower message-marker interface.
pub(super) trait SettlementAccess: EventContext {
    /// Binds the event's session through the settlement tunnel. Fails only
    /// when the context is terminated; [`LifecycleAccess`] is otherwise
    /// registration-independent.
    fn settle_lifecycle(&self) -> Result<Self::State, StateAccessError> {
        self.state(Registered::new(LifecycleAccess))
    }
}

impl<C: EventContext> SettlementAccess for C {}

/// How the settlement boundary treats the stack's final result.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Settlement {
    /// The event's final result. Success promotes the stage, records dedup,
    /// and commits the source. A permanent failure records dedup and commits
    /// the source without state changes.
    Final,

    /// Another operation owns the outcome. Restore the stage, commit the
    /// source, and discard the dirty overlay. This dispatch records no dedup
    /// id.
    Bypassed,
}

/// Crate-internal middleware-chain surface: classifies the final result for
/// the settlement boundary.
///
/// Required and non-defaulted so a future swallowing middleware cannot
/// inherit [`Settlement::Final`] by omission — a swallow classified `Final`
/// records the swallowed message's marker and dedup-filters its own retry,
/// the lost-write bug class this trait exists to close. For the same reason
/// there is deliberately **no blanket impl** over all [`FallibleHandler`]s:
/// exactly one concrete leaf adapter
/// ([`LeafHandler`](super::providers::LeafHandler), minted at
/// `into_provider`) hardcodes `Final`, and every framework wrapper writes one
/// explicit impl classifying its own Output and error variants (delegating on
/// pass-through shapes).
pub(crate) trait SettlementHandler: FallibleHandler {
    /// Classifies the stack's final result — both sides — for [`settle`].
    fn settlement(result: Result<&Self::Output, &Self::Error>) -> Settlement;
}

/// Restricts message dedup writes to the settlement boundary.
/// Only this module can construct the capability. The sealed lifecycle carries
/// it in its write signature.
pub struct MarkerWrite(());

/// The attempt-boundary re-pin privilege. Opaque (the `MarkerWrite` idiom):
/// its tuple field is private to this module, so `RepinProof(())` is
/// constructible only here — the production mint sites are the
/// `next_attempt` verb, the `next_call` verb, and the `fire_apply_hook`
/// settle stamp.
/// A partial reset (a lone epoch bump with no matching re-pin, or a re-pin with
/// no reset) is therefore unwritable anywhere else, and a leaked stale context
/// clone can never re-pin itself back to life.
///
/// Nominally `pub` — and re-exported publicly — because
/// [`EventContext::redispatch`]
/// names it in a public signature; its effective visibility stays
/// crate-internal because no one outside this module can construct one.
pub struct RepinProof(());

impl RepinProof {
    /// Mints a proof for in-crate typed-layer tests that drive
    /// `reset`/`repin`/`redispatch` directly (the production mint sites are
    /// the ones above). Test-only, so the privilege stays unforgeable in shipping
    /// code.
    #[cfg(test)]
    pub(crate) fn for_test() -> Self {
        Self(())
    }
}

/// The single middleware-facing attempt-boundary verb. Consumes the stale
/// dispatch context, runs the gate-held [`reset`](crate::state::session)
/// transition (restore the stage, discard the dirty overlay, bump the epoch,
/// and reopen the gate under one gate hold), and returns the re-pinned
/// attempt-N+1 dispatch context. With [`NextCall`], it is one of the epoch's
/// two bump sites.
///
/// The re-pin runs strictly after the reset, so a partial reset is
/// unrepresentable, and the cancellation flag is deliberately NOT cleared here
/// — outer cancellers own the sticky flag.
pub(crate) trait NextAttempt: EventContext {
    /// Advances this dispatch to its next attempt: reset then re-pin.
    fn next_attempt(self) -> impl Future<Output = Self> + Send;
}

impl<C: EventContext> NextAttempt for C {
    async fn next_attempt(self) -> Self {
        // A stateless / invalidated context has no lifecycle to reset; the
        // re-pin below is then a no-op rebuild. Mint site 1a (reset/bump).
        if let Ok(session) = self.settle_lifecycle() {
            session.reset(RepinProof(())).await;
        }
        // Mint site 1b (re-pin to the just-bumped epoch).
        self.redispatch(RepinProof(()))
    }
}

/// The run's verb between two calls. Consumes the context of call k, moves
/// the session to the next epoch with its dirty overlay kept, and returns the
/// re-pinned context of call k + 1. A handle of call k then fails
/// `Terminated`.
pub(crate) trait NextCall: EventContext {
    /// Advances this dispatch to the next call of its run.
    fn next_call(self) -> impl Future<Output = Self> + Send;
}

impl<C: EventContext> NextCall for C {
    async fn next_call(self) -> Self {
        if let Ok(session) = self.settle_lifecycle() {
            session.next_call(RepinProof(())).await;
        }
        self.redispatch(RepinProof(()))
    }
}

/// Ends one successful attempt: stages its keyed state for the settle
/// boundary and returns the vote of keyed state. `run` lists the dedup ids of
/// a run's later messages, and a single event passes an empty list. Only the
/// leaf calls it. An invalidated context has no state, so it votes `Ready`.
pub(crate) async fn end_attempt<C: EventContext>(context: &C, run: RunList) -> StageVote {
    match context.settle_lifecycle() {
        Ok(lifecycle) => lifecycle.seal(run).await,
        Err(_) => StageVote::Ready,
    }
}

/// How settle records the message dedup id.
enum Record {
    /// Repeat every failure until the record lands or shutdown stops it.
    Required,
    /// Repeat transient failures. A rejection skips the record.
    BestEffort,
    /// Record nothing.
    Skip,
}

/// Settles one final result and calls one apply hook.
///
/// A final success promotes the attempt's stage, records dedup, and commits
/// the source. Every other result restores the stage first. A permanent
/// failure then records dedup best-effort. A bypassed or transient result
/// commits the source without dedup. A terminal result abandons the source
/// before classification. A final success without a stage, or with an
/// abandoned stage, breaks an invariant: the leaf stages every successful
/// attempt and fails one whose stage shutdown stopped. Settle logs it and
/// abandons the source.
pub(crate) async fn settle<T, C, G>(
    handler: &T,
    context: C,
    guard: G,
    result: Result<T::Output, T::Error>,
) where
    T: SettlementHandler,
    C: EventContext<Payload = T::Payload>,
    G: Uncommitted + Send,
{
    // The inner work is done; clear any stale message-level cancel flag so
    // the durability steps' cancel-guarded timer ops aren't short-circuited
    // (mirrors the timeout middleware uncancelling after the inner returns).
    context.uncancel();

    let category = result.as_ref().err().map(ClassifyError::classify_error);
    // Terminal: the marker aborts; the event redelivers and re-runs. Checked
    // before the settlement classification so a Terminal error abandons even
    // when a wrapper classifies it Bypassed.
    if category == Some(ErrorCategory::Terminal) {
        abandon(handler, context, guard, result).await;
        return;
    }

    // Every live context carries a lifecycle, so only an invalidated context
    // has none. It has no state to settle.
    let Ok(lifecycle) = context.settle_lifecycle() else {
        guard.commit().await;
        fire_apply_hook(handler, context, true, result).await;
        return;
    };

    // Hold the closed gate until the source commits, so a queued read sees
    // the settled state.
    let permit = lifecycle.close_gate().await;
    let alert = RetryAlert::default();
    let shutdown = || context.is_shutdown();
    let record = match (
        T::settlement(result.as_ref()),
        category,
        lifecycle.take_stage(&permit),
    ) {
        // The first successful promote is the commit point.
        (Settlement::Final, None, Some(StageResult::Staged(staged))) => staged
            .promote(&alert, shutdown)
            .await
            .then_some(Record::Required),
        (Settlement::Final, None, Some(StageResult::Clean)) => Some(Record::Required),
        (Settlement::Final, None, Some(StageResult::Abandoned) | None) => {
            error!(
                "Prosody found no complete stage for a successful event. This is a defect. \
                 Prosody abandons the event, so it runs again."
            );
            None
        }
        // A rejected stage, a failure, or a bypassed result: restore first.
        // A path that never sealed has no stage result to restore.
        (settlement, category, stage) => {
            let record =
                if settlement == Settlement::Final && category == Some(ErrorCategory::Permanent) {
                    Record::BestEffort
                } else {
                    Record::Skip
                };
            let stage = stage.unwrap_or(StageResult::Clean);
            stage.restore(&alert, shutdown).await.then_some(record)
        }
    };
    let Some(record) = record else {
        abandon_closed(handler, context, guard, result, &lifecycle, permit).await;
        return;
    };

    if let Some(marker) = lifecycle.message_marker() {
        let write = || lifecycle.record_marker(marker, MarkerWrite(()));
        match record {
            Record::Required => {
                if !retry_until_done(&alert, shutdown, RECORD_REQUIRED, write).await {
                    // Admission completes any residue after source redelivery.
                    abandon_closed(handler, context, guard, result, &lifecycle, permit).await;
                    return;
                }
            }
            // A rejection or shutdown is tolerated: the failed message is not
            // deduplicated and runs again.
            Record::BestEffort => {
                let _ = retry_step(&alert, shutdown, RECORD_BEST_EFFORT, write).await;
            }
            Record::Skip => {}
        }
    }

    guard.commit().await;
    lifecycle.discard_dirty();
    drop(permit);
    fire_apply_hook(handler, context, true, result).await;
}

/// Abandons the source and calls `after_abort`.
///
/// The closed gate protects the dirty overlay discard. Admission resolves
/// durable residue before the next dispatch. Hook reads project committed
/// values, including any successful mid-handler `commit()`.
pub(crate) async fn abandon<T, C, G>(
    handler: &T,
    context: C,
    guard: G,
    result: Result<T::Output, T::Error>,
) where
    T: FallibleHandler,
    C: EventContext<Payload = T::Payload>,
    G: Uncommitted + Send,
{
    // Close the session gate here too — retry calls `abandon` directly, so
    // the fence must not depend on routing through `settle`.
    if let Ok(lifecycle) = context.settle_lifecycle() {
        let permit = lifecycle.close_gate().await;
        abandon_closed(handler, context, guard, result, &lifecycle, permit).await;
    } else {
        guard.abort().await;
        fire_apply_hook(handler, context, false, result).await;
    }
}

/// Abandons the source under the held closed gate. Leaves the attempt's
/// stage result to admission, discards the dirty overlay, then releases the
/// gate and calls `after_abort`. The permit parameter proves that the caller
/// holds the gate, which is not reentrant.
pub(super) async fn abandon_closed<'a, T, C, G>(
    handler: &T,
    context: C,
    guard: G,
    result: Result<T::Output, T::Error>,
    lifecycle: &'a C::State,
    permit: OpPermit<'a>,
) where
    T: FallibleHandler,
    C: EventContext<Payload = T::Payload>,
    G: Uncommitted + Send,
{
    if let Some(stage) = lifecycle.take_stage(&permit) {
        stage.abandon().await;
    }
    guard.abort().await;
    lifecycle.discard_dirty();
    drop(permit);
    fire_apply_hook(handler, context, false, result).await;
}

/// The single site both apply hooks fire through. Stamps the hook's context
/// view **current** — one bump-free re-pin (the second [`RepinProof`] mint
/// site) — before invoking, so a final hook's reads see settled state
/// regardless of how many attempts ran or how deeply retry was nested. Inner
/// resets advance the shared epoch during the outer attempt, leaving the
/// boundary-owned final context pinned at a stale epoch; threading that context
/// through unchanged would fail every hook read `Terminated`. The stamp writes
/// **no** epoch — settlement has closed the gate and no further attempt can
/// begin, so re-pinning to the live epoch only re-enables the boundary's own
/// context, never a genuinely-leaked stale clone (which keeps its old pin).
pub(super) async fn fire_apply_hook<T, C>(
    handler: &T,
    context: C,
    commit: bool,
    result: Result<T::Output, T::Error>,
) where
    T: FallibleHandler,
    C: EventContext<Payload = T::Payload>,
{
    let stamped = context.redispatch(RepinProof(()));
    if commit {
        handler.after_commit(stamped, result).await;
    } else {
        handler.after_abort(stamped, result).await;
    }
}
