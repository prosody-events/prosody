//! Lock discipline and copy invariants of the in-memory cell store.

use super::{MemoryCellStore, MemoryCells};
use crate::state::CollectionRef;
use crate::state::cell_key::{CellKey, Coordinate, Section};
use crate::state::store::CellStore;
use crate::state::tests::support::fresh_collection;
use bytes::Bytes;
use color_eyre::eyre::{Report, Result, WrapErr, bail};
use std::sync::mpsc::channel;
use std::time::Duration;
use tokio::runtime::Builder;

/// The hang guard for each wait of the lock test. A stopped worker gives no
/// other signal, so here an expired deadline is the failure.
const DEADLINE: Duration = Duration::from_secs(10);

/// The cells that one churn round adds to the map and then removes.
const CHURN: u16 = 4096;

/// The churn rounds of one test run.
const ROUNDS: usize = 8;

fn cell_at(coordinate: u16) -> CellKey {
    CellKey {
        section: Section::new(0),
        coordinate: Coordinate::from_bytes(coordinate.to_be_bytes().to_vec()),
    }
}

/// A writer and a reader of one contended cell both finish on one worker.
///
/// The test holds the bucket lock of the cell. The only worker polls a writer
/// task first and a reader task second. The writer waits with an async scc
/// call and yields. A reader that waits with a blocking scc call stops the
/// worker behind it. The release then gives the lock to the writer, which
/// cannot run, and both tasks stop.
///
/// Falsification: change the cell read of [`MemoryCells`] to `read_sync`.
/// Both tasks then miss the deadline. Change the cell write of
/// [`MemoryCellStore`] to `upsert_sync`. The reader then does not start.
#[test]
fn writer_and_reader_of_one_cell_finish_on_one_worker() -> Result<()> {
    let cells = MemoryCells::new();
    let collection = CollectionRef::new(fresh_collection("contended")?, None);
    let cell = CellKey {
        section: Section::new(0),
        coordinate: Coordinate::empty(),
    };
    let runtime = Builder::new_multi_thread().worker_threads(1).build()?;
    let (reading_tx, reading_rx) = channel();
    let (done_tx, done_rx) = channel::<Result<&str>>();

    let held = runtime.block_on(
        cells
            .inner
            .entry_async((collection.id().clone(), cell.clone())),
    );

    let store = MemoryCellStore::new(cells.clone());
    let writes = [(cell.clone(), Some(Bytes::from_static(b"value")))];
    let writer_collection = collection.clone();
    let writer_done = done_tx.clone();
    runtime.spawn(async move {
        let written = store.write_resolved(&writer_collection, &writes, &[]).await;
        writer_done.send(written.map(|()| "writer").map_err(Report::from))
    });

    let reader_cells = cells.clone();
    runtime.spawn(async move {
        reading_tx.send(())?;
        reader_cells
            .read_committed(collection.id(), cell.as_ref())
            .await;
        done_tx.send(Ok("reader"))?;
        Ok::<_, Report>(())
    });

    // The reader starts only after the writer yields.
    reading_rx
        .recv_timeout(DEADLINE)
        .wrap_err("the reader task did not start")?;
    drop(held);

    let mut finished = Vec::with_capacity(2);
    while finished.len() < 2 {
        match done_rx.recv_timeout(DEADLINE) {
            Ok(side) => finished.push(side?),
            Err(error) => {
                runtime.shutdown_background();
                bail!("only {finished:?} finished before the deadline: {error}");
            }
        }
    }
    Ok(())
}

/// A copy of one collection holds each cell once while the map shrinks.
///
/// A second collection grows and shrinks the shared map during the copies.
/// scc can then visit a cell of the first collection again.
///
/// Falsification: remove the `dedup_by` call of `MemoryCells::copy_cells`. A
/// copy then holds a cell twice.
#[test]
fn copy_holds_each_cell_once_while_the_map_shrinks() -> Result<()> {
    let cells = MemoryCells::new();
    let store = MemoryCellStore::new(cells.clone());
    let stable = CollectionRef::new(fresh_collection("stable")?, None);
    let churned = CollectionRef::new(fresh_collection("churned")?, None);
    let runtime = Builder::new_multi_thread().worker_threads(1).build()?;

    let expected: Vec<CellKey> = (0..64).map(cell_at).collect();
    let present: Vec<_> = (0..64).map(|n| (cell_at(n), Some(Bytes::new()))).collect();
    runtime.block_on(store.write_resolved(&stable, &present, &[]))?;

    let churn = runtime.spawn(async move {
        let grow: Vec<_> = (0..CHURN)
            .map(|n| (cell_at(n), Some(Bytes::new())))
            .collect();
        let shrink: Vec<_> = (0..CHURN).map(|n| (cell_at(n), None)).collect();
        for _ in 0..ROUNDS {
            store.write_resolved(&churned, &grow, &[]).await?;
            store.write_resolved(&churned, &shrink, &[]).await?;
        }
        Ok::<_, Report>(())
    });

    runtime.block_on(async {
        loop {
            assert_eq!(cells.stored_coordinates(stable.id()).await, expected);
            if churn.is_finished() {
                return churn.await?;
            }
        }
    })
}
