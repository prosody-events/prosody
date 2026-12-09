//! Attempt resets and call returns fence stale handles and preserve current
//! writes.

use super::*;
use crate::batch::attempt;
use crate::consumer::event_context::EventContext;
use crate::consumer::middleware::tests::test_support::MockEventContext;
use crate::state::descriptor::Registered;
use crate::state::session::StageResult;
use color_eyre::eyre::{Report, ensure};
use tokio::sync::oneshot;
use tokio::{join, spawn};

/// The closure pin (the mutator fence): after the settle boundary closes the
/// gate, a detached mutator errors [`StateAccessError::SessionClosed`] while
/// a read still answers — the post-settle apply-hook read contract, made
/// explicit at the session level (`hook_visibility` is its unmodified
/// middleware-level witness).
#[test]
pub(super) fn closed_session_fences_mutators_but_serves_hook_reads() -> Result<()> {
    runtime()?.block_on(async {
        let fx = GateFixture::new("gate_closed")?;
        let session = fx.session(1);
        let handle = value_state::<JsonCodec>("v")
            .bind(&session)
            .map_err(|e| eyre!("bind: {e}"))?;
        handle
            .set(Value::from(7_i64))
            .await
            .map_err(|e| eyre!("set: {e}"))?;
        stage_and_promote(
            &session,
            &fx.dedup,
            Uuid::from_u128(1),
            &fx.cells,
            &fx.id("v")?,
        )
        .await?;

        // The settle boundary's close: acquire once, mark Closed, drop the
        // permit before the hooks fire.
        let permit = session.close_state().await;
        drop(permit);

        // A detached mutator errors SessionClosed.
        let denied = handle.set(Value::from(8_i64)).await;
        match denied {
            Err(CellStateError::Access(StateAccessError::SessionClosed)) => {}
            other => bail!("a closed session must fence mutators, got {other:?}"),
        }
        // rollback answers NoOp (its infallible containment posture).
        assert_eq!(
            handle.rollback().await,
            StoreOutcome::NoOp,
            "rollback on a closed session discards nothing"
        );
        // A read still answers — the apply hooks read state through it.
        assert_eq!(
            handle.get().await.map_err(|e| eyre!("hook read: {e}"))?,
            Some(Value::from(7_i64)),
            "post-settle reads serve the settled state"
        );
        Ok(())
    })
}

// ==========================================================================
// Scope checks
// ==========================================================================
//
// A handle, stream, or session clone keeps the scope it got when it was made.
// Every cell op fails `Terminated` once a reset started a later attempt.
// These tests drive `reset` and `in_middleware` directly through
// `DispatchProof::for_test()` at the typed layer, so each rule is isolated.
// The property `prop_handles_work_only_in_their_scope` covers a plain op of
// a stale handle.

/// Whether a fenced cell op returned the `Terminated` access error.
pub(super) fn is_terminated(err: &CellStateError<JsonCodecError>) -> bool {
    matches!(err, CellStateError::Access(StateAccessError::Terminated))
}

/// Seeds `value` as the committed base of collection `v` beneath the cache, so
/// a later cold `get` fills through the lower store.
pub(super) async fn seed_committed_v(fx: &GateFixture, value: &Value) -> Result<()> {
    let cref = CollectionRef::new(fx.id("v")?, None);
    fx.counting
        .write_resolved(
            &cref,
            &[(value_cell(), Some(Bytes::from(serde_json::to_vec(value)?)))],
            &[],
        )
        .await?;
    Ok(())
}

/// Settles `session`, then asserts a fresh event's read of `v` answers
/// `expected` — the zero-store-effect verification every fence pin ends with.
pub(super) async fn settle_and_verify(
    fx: &GateFixture,
    session: &KeyedStateSession<GateBackend, MemoryLoader<Value>>,
    expected: Option<Value>,
    msg: &str,
) -> Result<()> {
    stage_and_promote(
        session,
        &fx.dedup,
        Uuid::from_u128(1),
        &fx.cells,
        &fx.id("v")?,
    )
    .await?;
    let fresh = value_state::<JsonCodec>("v")
        .bind(&fx.session(2))
        .map_err(|e| eyre!("bind: {e}"))?;
    assert_eq!(
        fresh.get().await.map_err(|e| eyre!("verify: {e}"))?,
        expected,
        "{msg}"
    );
    Ok(())
}

/// `Map::get_many` after a `reset()` errors `Terminated` as a whole, never a
/// partial `Vec`. `ensure_live` fences at the first `raw_get_many` before any
/// cell is read, and the `Result<Vec<_>>` shape makes a partial answer
/// unrepresentable. Red-proven by deleting the scope term of
/// `KeyedStateSession::is_terminated`: the stale `get_many` then answers live.
#[test]
pub(super) fn map_get_many_after_reset_is_terminated() -> Result<()> {
    runtime()?.block_on(async {
        let fx = GateFixture::new("fence_reset_get_many")?;
        let session = fx.session(1);
        let map = map_state::<I64KeyCodec, JsonCodec>("m")
            .bind(&session)
            .map_err(|e| eyre!("bind: {e}"))?;

        // Attempt boundary: discard and reset. `map` keeps the stale scope.
        session.reset(DispatchProof::for_test()).await;

        match Box::pin(map.get_many(&[0, 1, 2])).await {
            Err(ref e) if map_item_terminated(e) => {}
            other => bail!("get_many after reset must be Terminated, got {other:?}"),
        }
        Ok(())
    })
}

/// A stale `rollback()` of attempt N after `reset()` returns `NoOp` and leaves
/// attempt N+1's dirty buffer untouched. Red-proven by mapping
/// `Access::Refused` to `Ok` in `check_write_admission`: the stale rollback
/// then drains attempt N+1's live buffer and the fresh event reads `None`.
#[test]
pub(super) fn stale_rollback_is_noop_and_spares_next_attempt() -> Result<()> {
    runtime()?.block_on(async {
        let fx = GateFixture::new("fence_stale_rollback")?;
        let session = fx.session(1);
        let stale = value_state::<JsonCodec>("v")
            .bind(&session)
            .map_err(|e| eyre!("bind: {e}"))?;

        // Attempt boundary, then seed N+1's dirty through a live (redispatched)
        // handle over the SAME collection.
        session.reset(DispatchProof::for_test()).await;
        let live = session.in_middleware(DispatchProof::for_test());
        let live_handle = value_state::<JsonCodec>("v")
            .bind(&live)
            .map_err(|e| eyre!("bind: {e}"))?;
        live_handle
            .set(Value::from("keep"))
            .await
            .map_err(|e| eyre!("set: {e}"))?;

        // Without the scope check the stale rollback would drain the live
        // buffer.
        assert_eq!(
            stale.rollback().await,
            StoreOutcome::NoOp,
            "a stale rollback discards nothing"
        );

        // N+1 settles with the seeded value intact.
        settle_and_verify(
            &fx,
            &live,
            Some(Value::from("keep")),
            "attempt N+1's dirty survived the stale rollback",
        )
        .await?;
        Ok(())
    })
}

/// A `set` that queues on the gate behind the reset never joins the
/// committed transaction of attempt N+1. The FIFO order of the gate makes the
/// test deterministic without paused time. A parked fill holds the gate. The
/// reset queues first, and the stale set queues second. The release lets the
/// reset finish, and then the scope check of the set's admission refuses it.
/// The held permit decides this race between the check and the write.
/// Red-proven by mapping `Access::Refused` to `Ok` in `check_write_admission`
/// and by deleting the scope term of `is_terminated`. Either change alone
/// still refuses the racing set.
#[test]
pub(super) fn racing_set_never_joins_next_attempt() -> Result<()> {
    runtime()?.block_on(async {
        let fx = GateFixture::new("fence_race_set")?;
        // A committed base so the gate-holding get triggers a cold fill.
        seed_committed_v(&fx, &Value::from("A")).await?;
        let session = fx.session(1);
        let stale = value_state::<JsonCodec>("v")
            .bind(&session)
            .map_err(|e| eyre!("bind: {e}"))?;

        // Park a fill holding the gate (still attempt N, so its own
        // `ensure_live` admitted it before the reset).
        fx.holds.read().arm(1);
        let get_task = spawn({
            let stale = stale.clone();
            async move { stale.get().await }
        });
        timeout(HANG_GUARD, fx.holds.read().entered())
            .await
            .map_err(|_| eyre!("the fill never parked on the gate"))?;

        // Reset queues on the gate FIRST (behind the parked fill).
        let reset_task = spawn({
            let session = session.clone();
            async move { session.reset(DispatchProof::for_test()).await }
        });
        let_task_park().await;
        // The stale set queues on the gate SECOND (behind reset).
        let set_task = spawn({
            let stale = stale.clone();
            async move { stale.set(Value::from("B")).await }
        });
        let_task_park().await;

        // Release the fill: reset acquires the gate and resets, then the set.
        fx.holds.read().release();
        timeout(HANG_GUARD, get_task)
            .await
            .map_err(|_| eyre!("get hung"))??
            .map_err(|e| eyre!("get: {e}"))?;
        timeout(HANG_GUARD, reset_task)
            .await
            .map_err(|_| eyre!("reset hung"))??;
        let set_result = timeout(HANG_GUARD, set_task)
            .await
            .map_err(|_| eyre!("set hung"))??;
        match set_result {
            Err(ref e) if is_terminated(e) => {}
            other => bail!("the set that lost the gate to reset must be Terminated, got {other:?}"),
        }

        // N+1 settles with no trace of "B".
        settle_and_verify(
            &fx,
            &session,
            Some(Value::from("A")),
            "the racing set never joined attempt N+1's transaction",
        )
        .await?;
        Ok(())
    })
}

/// A handler's `set` that queues on the gate before its call returns fails
/// `Terminated` after the return. The attempt stages no trace of it. A
/// parked fill holds the gate while the handler queues the `set` and
/// returns. The release then lets the `set` take the gate after the return
/// and before the stage.
///
/// The leaf of a single attempt ends the call before it stages, so a
/// property over attempt points cannot reach this case. The other such case
/// is `a_return_during_a_serve_ends_the_call_at_once` in the batch gate
/// tests. Red-proven by an empty `Drop` of `LiveCall` together with no call
/// end in `take_attempt`. Either one alone ends the call before the stage.
/// With both, the `set` joins the attempt, and the stage is `Staged`.
#[test]
pub(super) fn set_queued_past_its_return_never_joins_the_attempt() -> Result<()> {
    runtime()?.block_on(async {
        let fx = GateFixture::new("fence_returned_set")?;
        seed_committed_v(&fx, &Value::from("A")).await?;
        let session = fx.session(1);
        let context = MockEventContext::new().with_session(session.clone());
        let (returned_tx, returned_rx) = oneshot::channel();

        fx.holds.read().arm(1);
        let leaf = attempt(&(), &(), Duration::ZERO, false, context, |holding| {
            let fx = &fx;
            async move {
                let handle = holding.state(Registered::new(value_state::<JsonCodec>("v")))?;
                let get = spawn({
                    let handle = handle.clone();
                    async move { handle.get().await }
                });
                timeout(HANG_GUARD, fx.holds.read().entered()).await?;
                let set = spawn(async move { handle.set(Value::from("B")).await });
                let_task_park().await;
                returned_tx
                    .send(())
                    .map_err(|()| eyre!("the release future dropped"))?;
                Ok::<_, Report>((get, set))
            }
        });
        let release = async {
            returned_rx.await?;
            fx.holds.read().release();
            Ok::<_, Report>(())
        };
        let (ended, released) = join!(leaf, release);
        released?;
        let ended = ended.map_err(|e| eyre!("the attempt failed: {e:?}"))?;
        let (get, set) = ended.into_parts().0;
        timeout(HANG_GUARD, get)
            .await??
            .map_err(|e| eyre!("get: {e}"))?;
        match timeout(HANG_GUARD, set).await?? {
            Err(ref e) if is_terminated(e) => {}
            other => bail!("a set that waited past its return must be Terminated, got {other:?}"),
        }

        let permit = session.close_state().await;
        let stage = session.take_stage(&permit);
        ensure!(
            matches!(stage, Some(StageResult::Clean(_))),
            "the attempt staged the set that waited past its return"
        );
        Ok(())
    })
}
