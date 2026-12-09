use super::*;
use crate::state::descriptor::tests::session_parts;
use crate::state::session::KeyedStateSession;

#[tokio::test]
async fn leaked_handle_reads_in_window_then_terminated_after_teardown() -> Result<()> {
    let (context, _cell_store, _floor_id, _pending_id) = two_collections().await?;
    let (g, committed, _aborted) = guard();
    // A current handle leaked past the hook: settle never resets the
    // session, so this clone stays current through settlement.
    let leaked: Handle = handle(&context, FLOOR)?;
    let session = context.test_lifecycle().map_err(|e| eyre!("bind: {e}"))?;

    let probe = ViewProbe::<AsFinal>::new();
    // Graceful window read happens inside the probe's hook (floor == base).
    let _ = end_attempt(&context, LaterIds::default()).await;
    settle(&probe, context, One(g, Ok(0))).await;
    assert_eq!(committed.load(Ordering::SeqCst), 1);
    let obs = probe.observation().ok_or_else(|| eyre!("hook fires"))?;
    assert_eq!(
        obs.floor,
        Some(Ok(Some(json!("floor")))),
        "the hook-window read returns committed data (graceful completion)",
    );

    // Before teardown the leaked current-scope handle still reads committed.
    assert_eq!(
        leaked.get().await.map_err(|e| e.to_string()),
        Ok(Some(json!("floor"))),
        "a current-scope read is admitted before teardown",
    );

    // Teardown: the scope's Drop flips termination synchronously.
    session.terminate();

    match leaked.get().await {
        Err(CellStateError::Access(StateAccessError::Terminated)) => Ok(()),
        other => bail!("a post-teardown read must error Terminated, got {other:?}"),
    }
}

/// A mutation of the current attempt after settle closes the state errors
/// `SessionClosed`, also when the event is cancelled. The reason is that
/// `check_write_admission` checks the close before the termination watch.
/// After the end of the event, the same mutation errors `Terminated`. The
/// stale-scope half is in
/// `gate_suite::stale_mutator_on_closed_session_is_terminated_not_closed`.
/// Falsify by checking the termination watch before the close in
/// `check_write_admission`: the first mutation then errors `Terminated`.
#[tokio::test]
async fn current_mutation_is_closed_even_when_cancelled() -> Result<()> {
    let mut registry = CollectionDefRegistry::default();
    registry.register(&value_state::<JsonCodec>(PENDING), CollectionDef::new(None))?;
    let state_key = StateKey::new(Uuid::from_u128(0x5D), Arc::from("user-1"));
    let (parts, _cells) = session_parts(MemoryLoader::new(), registry, state_key, true);
    let session = KeyedStateSession::new(parts);
    let context: Ctx = MockEventContext::new().with_session(session.clone());
    let leaked: Handle = handle(&context, PENDING)?;

    drop(session.close_state().await);
    match leaked.set(json!("x")).await {
        Err(CellStateError::Access(StateAccessError::SessionClosed)) => {}
        other => bail!("closed-before-cancelled precedence broke: {other:?}"),
    }
    session.terminate();
    match leaked.set(json!("x")).await {
        Err(CellStateError::Access(StateAccessError::Terminated)) => Ok(()),
        other => bail!("a mutation after the end of the event must be Terminated: {other:?}"),
    }
}
