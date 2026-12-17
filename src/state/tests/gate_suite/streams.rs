//! Streams reject results from a stale attempt.

use super::*;

/// Whether a fenced map outcome — a stream item or a call's error — is the
/// `Terminated` access error.
pub(super) fn map_item_terminated(item: &MapStateError<JsonCodecError>) -> bool {
    matches!(
        item,
        MapStateError::Cell(CellStateError::Access(StateAccessError::Terminated))
    )
}

/// Scan-shell fence, RANGE source: the map degrade arm streams through the
/// gate-free range source, and an emission after an observed reset errors
/// `Terminated`. The managed stream's per-emission fence catches it, not the
/// source, which keeps producing. The first item crosses before the reset.
/// The range source holds no admission, so the `reset` between pulls runs
/// immediately. Red proven by dropping the `fenced(...)` wrapper in
/// `Plan::projected` (return the raw source): the pull after the reset then
/// yields a second `Ok` item.
#[test]
pub(super) fn range_scan_stream_fences_after_reset() -> Result<()> {
    runtime()?.block_on(async {
        let fx = GateFixture::new("fence_range_scan")?;
        let cref = CollectionRef::new(fx.id("ks")?, None);
        let descriptor = map_state::<I64KeyCodec, JsonCodec>("ks");

        // An oversized 4-key Tracked frame (limit 3) degrades the stream to the
        // full-section range source; ≥ 2 entries so a second emission exists.
        let mut seed = vec![(
            map::keyset_cell(),
            Some(Bytes::from(tracked_frame(&[1, 2, 3, 4]))),
        )];
        for k in 1..=4_i64 {
            seed.push((
                map::entry_cell_for(&I64KeyCodec::encode(&k)),
                Some(json_entry(k)?),
            ));
        }
        fx.counting.write_resolved(&cref, &seed, &[]).await?;

        let session = fx.session(1);
        let handle = descriptor.bind(&session).map_err(|e| eyre!("bind: {e}"))?;
        let stream = handle.entries().stream();
        futures::pin_mut!(stream);

        match stream.next().await {
            Some(Ok(_)) => {}
            other => bail!("the first range item must cross before the reset, got {other:?}"),
        }
        // Attempt boundary: the range source holds no permit, so the reset runs
        // now.
        session.reset(DispatchProof::for_test()).await;
        match stream.next().await {
            Some(Err(ref e)) if map_item_terminated(e) => {}
            other => bail!("the range emission after the reset must be Terminated, got {other:?}"),
        }
        Ok(())
    })
}

/// Scan-shell fence, COORDINATE source: the map tracked arm point-gets a chunk,
/// collects it into a bounded buffer, and releases the permit before the first
/// yield; a buffered entry never crosses the fence after an observed reset.
/// Both keys land in one chunk (`CELL_BATCH >= 2`), so the first entry's fence
/// check passes before the reset and the second's runs after the reset. Red
/// proven by dropping the `fenced(...)` wrapper in `Plan::projected`: the
/// buffered second entry then crosses as an `Ok`.
#[test]
pub(super) fn coordinate_stream_fences_buffered_entries_after_reset() -> Result<()> {
    runtime()?.block_on(async {
        let fx = GateFixture::new("fence_coord_scan")?;
        let cref = CollectionRef::new(fx.id("m")?, None);
        let descriptor = map_state::<I64KeyCodec, JsonCodec>("m");

        // Exactly two tracked keys: one chunk, both entries buffered together.
        fx.counting
            .write_resolved(
                &cref,
                &[
                    (
                        map::keyset_cell(),
                        Some(Bytes::from(tracked_frame(&[1, 2]))),
                    ),
                    (
                        map::entry_cell_for(&I64KeyCodec::encode(&1)),
                        Some(json_entry(10)?),
                    ),
                    (
                        map::entry_cell_for(&I64KeyCodec::encode(&2)),
                        Some(json_entry(20)?),
                    ),
                ],
                &[],
            )
            .await?;

        let session = fx.session(1);
        let handle = descriptor.bind(&session).map_err(|e| eyre!("bind: {e}"))?;
        let stream = handle.entries().stream();
        futures::pin_mut!(stream);

        // The chunk is fetched and the permit dropped before this first yield.
        match stream.next().await {
            Some(Ok((1, _))) => {}
            other => bail!("the first buffered entry must cross before the reset, got {other:?}"),
        }
        // Attempt boundary: the chunk permit is already dropped, so the reset
        // runs.
        session.reset(DispatchProof::for_test()).await;
        // The SECOND buffered entry's emission check runs after the reset.
        match stream.next().await {
            Some(Err(ref e)) if map_item_terminated(e) => {}
            other => bail!("the buffered second entry must be fenced Terminated, got {other:?}"),
        }
        Ok(())
    })
}

/// A mutation with a stale scope on a closed session fails `Terminated`,
/// never `SessionClosed`. `mutate_permit` refuses an ended scope before it
/// checks the close. So an op of an ended attempt fails the same way, whether
/// or not the state closed. This test isolates the order of admission.
/// `ensure_live` never runs when the permit fails `SessionClosed` first, so
/// only this test can observe a swapped order. Red-proven by mapping
/// `Access::Refused` to `SessionClosed` in `check_write_admission`: the stale
/// `set` then returns `SessionClosed`.
#[test]
pub(super) fn stale_mutator_on_closed_session_is_terminated_not_closed() -> Result<()> {
    runtime()?.block_on(async {
        let fx = GateFixture::new("fence_stale_closed")?;
        let session = fx.session(1);
        let handle = value_state::<JsonCodec>("v")
            .bind(&session)
            .map_err(|e| eyre!("bind: {e}"))?;

        // Open a later attempt, then close the state as the settle boundary
        // would.
        session.reset(DispatchProof::for_test()).await;
        drop(session.close_state().await);

        match handle.set(Value::from(8_i64)).await {
            Err(ref e) if is_terminated(e) => {}
            other => {
                bail!("a stale mutator on a closed session must be Terminated, got {other:?}")
            }
        }
        Ok(())
    })
}
