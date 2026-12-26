use super::*;
use crate::state::cell::Values;
use crate::state::marker::MarkerRow;
use crate::state::store::CellRead;
use crate::state::tests::support::evidence;
use crate::state::tests::support::listed;

/// Positional binding-order proof (the one silent-failure surface):
/// `scylla::Batch` binds its statement list 1:1 with the value list, and on a
/// count/order mismatch scylla falls back to an **empty** context with no
/// error — a misordered `unzip` flatten would bind a row against the wrong
/// statement's columns silently. Build ONE batch whose single flatten
/// interleaves every [`RowShape`] across **five distinct prepared
/// statements** — stage a cell, promote a pre-provisioned cell, write a fresh
/// resolved value, row-delete a pre-seeded cell, and write the event marker —
/// with **distinct payloads** so any cross-binding corrupts an observable
/// value. Read everything back through a FRESH store (a cold marker memo, so
/// the recovery read decodes the batch-written marker): each value landing
/// correctly proves its statement bound its own columns. A follow-up batch
/// proves `marker_delete` (same-row timestamp ties bar it from the first
/// batch — see [`mixed_binding_batch`]).
#[tokio::test]
async fn mixed_statement_batch_binds_each_statement_to_its_own_columns() -> Result<()> {
    use super::{Pk, marker_delete_unit};
    use crate::cassandra::encoding::encode;
    use crate::state::cell_key::Coordinate;
    use crate::state::marker::encode_marker_payload;

    init_test_logging();
    let fx = fixture().await?;
    let store = fx.bottom_store();
    let c = collection("mixed-batch")?;
    let id = c.id().clone();

    let cell = |b: u8| CellKey {
        section: Section::new(0),
        coordinate: Coordinate::from_bytes(vec![b]),
    };
    let (cell_a, cell_b, cell_c, cell_d) = (cell(1), cell(2), cell(3), cell(4));
    let (data_a, data_b, data_c, data_d) = (
        Bytes::from_static(b"aaa"),
        Bytes::from_static(b"bbb"),
        Bytes::from_static(b"ccc"),
        Bytes::from_static(b"ddd"),
    );

    // Pre-provision B so the mixed batch can promote it.
    let writes_b = [(
        cell_b.clone(),
        ProvisionalWrite::new(Some(data_b.clone()), Committed::new(None), event(1)),
    )];
    let marker_b = EventMarker::frozen(event(1), &writes_b, Vec::new(), &evidence([].into(), None));
    store
        .write_provisional(&c, listed(&marker_b, &writes_b)?)
        .await?;
    // Pre-seed D resolved so the batch's `cell_delete` has a row to remove.
    store
        .write_resolved(&c, &[(cell_d.clone(), Some(data_d.clone()))], &[])
        .await?;

    // Owned blobs the bound rows borrow into; must outlive the awaited batch.
    let blob_a = encode_cell_blobs(Some(&data_a), None)?;
    let blob_c = encode_cell_blobs(Some(&data_c), None)?;
    // The batch's event marker lists exactly A (the one cell it stages),
    // encoded through the production payload + blob conventions.
    let staged_a = [(
        cell_a.clone(),
        ProvisionalWrite::new(Some(data_a.clone()), Committed::new(None), event(2)),
    )];
    let marker_payload = encode_marker_payload(&EventMarker::frozen(
        event(2),
        &staged_a,
        Vec::new(),
        &evidence([].into(), None),
    ))?;
    let payload = encode(&marker_payload)?;
    let marker_blob = MarkerBlob {
        payload,
        event: event(2),
    };
    // One batch, one flatten, five distinct statements interleaved.
    let units = mixed_binding_batch(
        &fx.queries,
        &id,
        &blob_a,
        &blob_c,
        &marker_blob,
        [&cell_a, &cell_b, &cell_c, &cell_d],
    );
    fx.cassandra
        .execute_unlogged_batches(&units, 1 << 20, 4_096, SHARD_FANOUT_CONCURRENCY)
        .await?;

    // Read back through a fresh store. Its cold memo forces the durable
    // marker read, so recovery decodes the batch-written marker (proving the
    // `marker_write` row bound its own columns), finds it lists exactly A,
    // and reads A back provisional with A's payload (the stage row bound its
    // columns). B was promoted out of the provisional set by the key-only
    // promote row.
    //
    let reader = fx.bottom_store();
    let staged = provisional_cells(&reader, &id).await?;
    assert_eq!(staged.len(), 1);
    let (key, prov) = &staged[0];
    assert_eq!(key, &cell_a);
    assert_eq!(prov.data(), Some(&data_a));

    // B promoted to its own payload (the key-only promote row bound its
    // columns); C written fresh resolved to its own payload (the resolved-write
    // row bound its columns).
    assert_eq!(
        CellRead::<Values>::read(&reader, &id, cell_b.as_ref())
            .await?
            .0,
        Committed::new(Some(data_b))
    );
    assert_eq!(
        CellRead::<Values>::read(&reader, &id, cell_c.as_ref())
            .await?
            .0,
        Committed::new(Some(data_c))
    );
    // D's row was deleted (the `cell_delete` bound its own `kind=Cell` key
    // columns, not the marker slice's `kind=Marker`), so it reads absent.
    assert_eq!(
        CellRead::<Values>::read(&reader, &id, cell_d.as_ref())
            .await?
            .0,
        Committed::new(None)
    );

    // Follow-up batch: `marker_delete` removes the fixed-address marker row —
    // a second fresh store's cold recovery then finds no marker at all.
    let delete = [marker_delete_unit(
        Pk::of(&id),
        &fx.queries,
        MarkerRow::Staged,
    )];
    fx.cassandra
        .execute_unlogged_batches(&delete, 1 << 20, 4_096, SHARD_FANOUT_CONCURRENCY)
        .await?;
    let reader = fx.bottom_store();
    assert!(
        provisional_cells(&reader, &id).await?.is_empty(),
        "marker_delete removed the marker row, so cold recovery lists nothing"
    );
    Ok(())
}
