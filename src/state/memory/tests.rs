//! Lock discipline of the in-memory cell store.

use super::{MemoryCellStore, MemoryCells};
use crate::state::CollectionRef;
use crate::state::cell_key::{CellKey, Coordinate, Section};
use crate::state::store::CellStore;
use crate::state::tests::support::fresh_collection;
use bytes::Bytes;
use color_eyre::eyre::{Report, Result, bail};
use std::sync::mpsc::{RecvTimeoutError, channel};
use std::time::Duration;
use tokio::runtime::Builder;

/// How long the test waits for the reader to start before it releases the cell.
const HOLD: Duration = Duration::from_millis(100);

/// The hang guard for the writer and the reader after the release.
const DEADLINE: Duration = Duration::from_secs(10);

/// A writer and a reader of one contended cell both finish on one worker.
///
/// The test holds the bucket lock of the cell. The only worker polls a writer
/// task first and a reader task second. The writer waits with an async scc
/// call and yields. A reader that waits with a blocking scc call stops the
/// worker behind it. The release then gives the lock to the writer, which
/// cannot run, and both tasks stop.
///
/// Falsification: change the cell read of [`MemoryCells`] to `read_sync`.
/// Both tasks then miss the deadline.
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
    if let Err(RecvTimeoutError::Disconnected) = reading_rx.recv_timeout(HOLD) {
        bail!("the reader task ended before it read");
    }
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
