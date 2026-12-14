//! A certified Staged row commits only the cells that it lists.

use super::*;
use crate::state::marker::{EventEvidence, LaterIds};
use crate::state::tests::support::fresh_collection;
use crate::state_reader::CommittedCellSource;
use futures::TryStreamExt;

/// One event stages cell `b` under one stage id, then cell `a` under a later
/// stage id. Only the later Staged row survives, and its Committed row
/// certifies it. Owner reads and outside readers then give the staged data of
/// `a` and the previous value of `b`, for point reads, batch reads, and scans.
/// The event is a run of three messages, and both rows keep its later ids.
pub(crate) async fn run_reader_lists_cells<S, R>(store: S, reader: R) -> Result<()>
where
    S: CellStore,
    R: CommittedCellSource<Values>,
{
    let collection = CollectionRef::new(fresh_collection("listed")?, None);
    let id = collection.id();
    let touched: Arc<[_]> = [(id.state_type(), id.name().clone())].into();
    let event = EventRef::Message {
        dedup_id: Uuid::new_v4(),
    };
    let run = LaterIds::new([Uuid::new_v4(), Uuid::new_v4(), Uuid::new_v4()].into_iter());
    let (listed_cell, unlisted_cell) = (cell_in(0, 1), cell_in(0, 2));
    let prev = bytes(0);
    let data = bytes(1);
    store
        .write_resolved(
            &collection,
            &[
                (listed_cell.clone(), Some(prev.clone())),
                (unlisted_cell.clone(), Some(prev.clone())),
            ],
            &[],
        )
        .await?;
    for cell in [&unlisted_cell, &listed_cell] {
        let write = ProvisionalWrite::new(
            Some(data.clone()),
            Committed::new(Some(prev.clone())),
            event,
        );
        let writes = [(cell.clone(), write)];
        let evidence = EventEvidence {
            run: run.clone(),
            ..evidence(touched.clone(), None)
        };
        let marker = EventMarker::frozen(event, &writes, Vec::new(), &evidence);
        store
            .write_provisional(&collection, listed(&marker, &writes)?)
            .await?;
    }
    seed_commit_evidence(&store, &collection).await?;
    let MarkerState { staged, committed } = store.marker_state(id).await?;
    let runs = (
        staged.map(|marker| marker.run().clone()),
        committed.map(|marker| marker.run),
    );
    ensure!(
        runs == (Some(run.clone()), Some(run)),
        "the rows keep the later ids {runs:?}"
    );

    let expected = [Some(data.clone()), Some(prev.clone())];
    let cells = [&listed_cell, &unlisted_cell];
    for (cell, expected) in cells.iter().zip(&expected) {
        let owner = CellRead::<Values>::read(&store, id, cell.as_ref()).await?.0;
        let outside = reader.load(id, cell.as_ref()).await?;
        ensure!(
            owner.get() == expected.as_ref() && outside.as_ref() == expected.as_ref(),
            "{cell:?} reads {owner:?} and {outside:?}, expected {expected:?}"
        );
    }

    let batch = batch_of([1, 2])?;
    let owner: Vec<_> = CellRead::<Values>::read_many(&store, id, SECTIONS[0], &batch.as_ref())
        .await?
        .into_iter()
        .map(|(committed, _)| committed.into_inner())
        .collect();
    let outside: Vec<_> = reader
        .load_many(id, SECTIONS[0], &batch.as_ref())
        .await?
        .into_iter()
        .collect();
    ensure!(
        owner == expected && outside == expected,
        "batch reads {owner:?} and {outside:?}"
    );

    let scan = || Scan {
        section: SECTIONS[0],
        start: Bound::Unbounded,
        end: Bound::Unbounded,
        dir: Direction::Forward,
        fetch_hint: None,
    };
    let owner: Vec<_> = CellRead::<Values>::scan(&store, id, scan())
        .map_ok(|(_, value)| Some(value))
        .try_collect()
        .await?;
    let outside: Vec<_> = CommittedCellSource::<Values>::scan(&reader, id, scan())
        .map_ok(|(_, value)| Some(value))
        .try_collect()
        .await?;
    ensure!(
        owner == expected && outside == expected,
        "scans read {owner:?} and {outside:?}"
    );
    Ok(())
}
