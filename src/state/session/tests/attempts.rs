//! A stage write of an earlier attempt never commits.
//!
//! Attempt 1 stages and its reset restores the stage. A late write of attempt
//! 1 then lands: it carries the unchanged attempt-1 Staged row and some of its
//! cells. Attempt 2 stages with a new stage id. Readers, owner reads, and
//! admission must then project each late cell to its committed base.

use super::{Fixture, Session, message, promote_staged, seal};
use crate::consumer::middleware::RepinProof;
use crate::error::RetryAlert;
use crate::state::cell::{Committed, ProvisionalWrite, Values};
use crate::state::cell_key::CellKey;
use crate::state::marker::RunList;
use crate::state::session::StageResult;
use crate::state::session::sealed::StateLifecycle;
use crate::state::store::{CellRead, CellStore};
use crate::state::tests::cell_suite::{bytes, cell_in};
use crate::state::tests::support::{
    admit_collection, admit_registered, listed, seed_commit_evidence,
};
use crate::state::{CollectionId, CollectionRef, StateAccessError, StateName, StateType};
use crate::test_util::TEST_RUNTIME;
use bytes::Bytes;
use color_eyre::eyre::{Result, bail, ensure, eyre};
use quickcheck::{Arbitrary, Gen, QuickCheck};
use std::collections::{BTreeMap, BTreeSet};

/// The two collections of the trace.
const COLLECTIONS: [&str; 2] = ["cart", "wishlist"];

/// The cell coordinates in each collection.
const COORDINATES: u8 = 3;

/// One cell: a collection index and a coordinate.
type Cell = (usize, u8);

/// The durable cuts after attempt 2 stages.
#[derive(Clone, Copy, Debug)]
enum Cut {
    /// No collection has a Committed row for attempt 2.
    StagedOnly,
    /// One collection that attempt 2 staged has its Committed row. The index
    /// selects that collection. That row also certifies the Staged rows of
    /// the other collections of the attempt.
    Evidence(usize),
    /// The promote of attempt 2 completed.
    Promoted,
}

/// A base, two attempts of one event, the late cells of attempt 1, and a cut.
#[derive(Clone, Debug)]
struct LateTrace {
    /// The committed value of each cell before the event.
    base: BTreeMap<Cell, u8>,
    /// Attempt 1 writes at least one cell in each collection.
    first: BTreeMap<Cell, u8>,
    /// The cells of attempt 1 that land after its reset.
    late: BTreeSet<Cell>,
    /// Attempt 2 writes. They can be empty.
    second: BTreeMap<Cell, u8>,
    cut: Cut,
}

impl LateTrace {
    fn cells() -> impl Iterator<Item = Cell> {
        (0..COLLECTIONS.len()).flat_map(|collection| (0..COORDINATES).map(move |c| (collection, c)))
    }

    /// The committed value that every read must give.
    fn expected(&self, cell: Cell) -> Option<Bytes> {
        match self.second.get(&cell) {
            Some(&value) if !matches!(self.cut, Cut::StagedOnly) => Some(bytes(value)),
            _ => self.base.get(&cell).copied().map(bytes),
        }
    }

    /// The late cells that attempt 2 did not write, in a collection that
    /// attempt 2 staged. The attempt-2 Staged row does not list them, so they
    /// stay provisional and project their base.
    fn residue(&self, collection: usize) -> Vec<CellKey> {
        let restaged = self.second.keys().any(|cell| cell.0 == collection);
        self.late
            .iter()
            .filter(|&&cell| restaged && cell.0 == collection && !self.second.contains_key(&cell))
            .map(|cell| cell_in(0, cell.1))
            .collect()
    }
}

impl Arbitrary for LateTrace {
    fn arbitrary(g: &mut Gen) -> Self {
        let mut pick = |odds: u8| {
            Self::cells()
                .filter_map(|cell| {
                    let value = u8::arbitrary(g);
                    (u8::arbitrary(g) % odds == 0).then_some((cell, value))
                })
                .collect::<Vec<_>>()
        };
        let base = pick(2).into_iter().collect();
        let second = pick(3).into_iter().collect();
        let mut first: BTreeMap<_, _> = pick(2).into_iter().collect();
        for collection in 0..COLLECTIONS.len() {
            let coordinate = u8::arbitrary(g) % COORDINATES;
            first.entry((collection, coordinate)).or_insert(1);
        }
        let late = first
            .keys()
            .copied()
            .filter(|_| bool::arbitrary(g))
            .collect();
        // The certified cuts take at least half of the cases.
        let cut = match u8::arbitrary(g) % 4 {
            0 => Cut::StagedOnly,
            1 => Cut::Promoted,
            _ => Cut::Evidence(usize::arbitrary(g)),
        };
        Self {
            base,
            first,
            late,
            second,
            cut,
        }
    }

    /// Removes one late cell, one attempt-2 write, or one base value. A
    /// certified cut shrinks toward `Promoted`.
    fn shrink(&self) -> Box<dyn Iterator<Item = Self>> {
        let mut smaller = Vec::new();
        for cell in &self.late {
            let mut next = self.clone();
            next.late.remove(cell);
            smaller.push(next);
        }
        for cell in self.second.keys() {
            let mut next = self.clone();
            next.second.remove(cell);
            smaller.push(next);
        }
        for cell in self.base.keys() {
            let mut next = self.clone();
            next.base.remove(cell);
            smaller.push(next);
        }
        if matches!(self.cut, Cut::Evidence(_)) {
            smaller.push(Self {
                cut: Cut::Promoted,
                ..self.clone()
            });
        }
        Box::new(smaller.into_iter())
    }
}

/// A late attempt-1 cell commits under neither the reader rule, the owner
/// read, nor admission. Each attempt has its own stage id, and a reader
/// accepts a provisional cell only when the certified Staged row lists it.
#[test]
fn prop_late_stage_write_never_commits() {
    fn property(trace: LateTrace) -> Result<bool> {
        TEST_RUNTIME.block_on(run(trace))?;
        Ok(true)
    }
    QuickCheck::new().quickcheck(property as fn(LateTrace) -> Result<bool>);
}

async fn run(trace: LateTrace) -> Result<()> {
    let trace = &trace;
    let fx = Fixture::with_collections(&COLLECTIONS)?;
    let names = COLLECTIONS
        .iter()
        .map(|name| StateName::try_new(*name))
        .collect::<Result<Vec<_>, _>>()?;
    let ids: Vec<_> = names
        .iter()
        .map(|name| CollectionId::new(fx.state_key.clone(), StateType::Application, name.clone()))
        .collect();
    let refs: Vec<_> = ids
        .iter()
        .map(|id| CollectionRef::new(id.clone(), None))
        .collect();
    let store = fx.cell_store();

    // Commit the base through one complete event.
    {
        let scope = fx.session(message(1).0);
        let session = scope.handle();
        write(&session, &names, &trace.base).await;
        if let StageResult::Staged(staged) = seal(&session).await? {
            promote_staged(&fx, staged).await?;
        }
    }

    // Attempt 1 stages, and its reset restores the stage.
    let (event, _) = message(2);
    let scope = fx.session(event);
    let session = scope.handle();
    write(&session, &names, &trace.first).await;
    let _ = session.seal(RunList::default()).await;
    let mut markers = Vec::with_capacity(ids.len());
    for id in &ids {
        markers.push(
            fx.cells
                .unsettled_marker_of(id)
                .await
                .ok_or_else(|| eyre!("attempt 1 must stage {id:?}"))?,
        );
    }
    session.reset(RepinProof::for_test()).await;
    for id in &ids {
        ensure!(fx.cells.provisional_coordinates(id).await.is_empty());
        ensure!(fx.cells.unsettled_marker_of(id).await.is_none());
    }

    // The late write carries the unchanged attempt-1 Staged row.
    for (collection, marker) in markers.iter().enumerate() {
        let writes: Vec<_> = trace
            .late
            .iter()
            .filter(|cell| cell.0 == collection)
            .map(|cell| {
                let prev = Committed::new(trace.base.get(cell).copied().map(bytes));
                let data = trace.first.get(cell).copied().map(bytes);
                (cell_in(0, cell.1), ProvisionalWrite::new(data, prev, event))
            })
            .collect();
        if !writes.is_empty() {
            store
                .write_provisional(&refs[collection], listed(marker, &writes)?)
                .await?;
        }
    }

    // Attempt 2 stages with a new stage id. Then the cut applies.
    let next = session.repin(RepinProof::for_test());
    write(&next, &names, &trace.second).await;
    let staged: Vec<_> = (0..ids.len())
        .filter(|&collection| trace.second.keys().any(|cell| cell.0 == collection))
        .collect();
    match (seal(&next).await?, trace.cut) {
        (StageResult::Clean, _) if staged.is_empty() => {}
        (StageResult::Staged(_), Cut::StagedOnly) => {}
        (StageResult::Staged(_), Cut::Evidence(index)) => {
            seed_commit_evidence(&store, &refs[staged[index % staged.len()]]).await?;
        }
        (StageResult::Staged(stage), Cut::Promoted) => {
            ensure!(stage.promote(&RetryAlert::default(), || false).await);
        }
        (_, cut) => bail!("attempt 2 staged {staged:?} with an unexpected result under {cut:?}"),
    }

    check_reads(&fx, trace, &ids, "before admission").await?;
    admit_registered(&store, &fx.dedup, &refs).await?;
    check_reads(&fx, trace, &ids, "after admission").await?;
    for (collection, id) in ids.iter().enumerate() {
        ensure!(fx.cells.unsettled_marker_of(id).await.is_none());
        ensure!(fx.cells.provisional_coordinates(id).await == trace.residue(collection));
    }
    Ok(())
}

/// A second seal without a reset is a defect. It abandons the first stage
/// and stores `Abandoned`, so the first stage never commits and admission
/// restores the base.
#[tokio::test(start_paused = true)]
async fn second_seal_abandons_the_event() -> Result<()> {
    let fx = Fixture::with_collections(&COLLECTIONS[..1])?;
    let names = [StateName::try_new(COLLECTIONS[0])?];
    let id = CollectionId::new(
        fx.state_key.clone(),
        StateType::Application,
        names[0].clone(),
    );
    let store = fx.cell_store();
    let cell = (0, 0);

    let base = fx.session(message(1).0);
    write(&base.handle(), &names, &BTreeMap::from([(cell, 1)])).await;
    let StageResult::Staged(staged) = seal(&base.handle()).await? else {
        bail!("the base event must stage");
    };
    promote_staged(&fx, staged).await?;

    let scope = fx.session(message(2).0);
    let session = scope.handle();
    write(&session, &names, &BTreeMap::from([(cell, 7)])).await;
    let _ = session.seal(RunList::default()).await;
    ensure!(
        matches!(seal(&session).await?, StageResult::Abandoned),
        "the second seal must store an abandoned stage result"
    );

    let collection = CollectionRef::new(id.clone(), None);
    ensure!(
        admit_collection(&store, &fx.dedup, &collection).await?,
        "admission must finish"
    );
    let committed = CellRead::<Values>::read(&store, &id, cell_in(0, 0).as_ref())
        .await?
        .0
        .into_inner();
    ensure!(
        committed == Some(bytes(1)),
        "the first stage committed {committed:?}"
    );
    Ok(())
}

/// A next call of a run fences the handles of the earlier call and keeps the
/// overlay. A mutation through the earlier pin fails `Terminated`, and the
/// next pin reads the write of the earlier call.
#[tokio::test]
async fn next_call_fences_the_earlier_call() -> Result<()> {
    let fx = Fixture::with_collections(&COLLECTIONS[..1])?;
    let names = [StateName::try_new(COLLECTIONS[0])?];
    let scope = fx.session(message(1).0);
    let first = scope.handle();
    write(&first, &names, &BTreeMap::from([((0, 0), 7)])).await;

    first.next_call(RepinProof::for_test()).await;
    ensure!(
        matches!(
            first.mutate_permit().await,
            Err(StateAccessError::Terminated)
        ),
        "the earlier call can still write"
    );
    let next = first.repin(RepinProof::for_test());
    ensure!(
        next.mutate_permit().await.is_ok(),
        "the next call cannot write"
    );
    let read = next
        .peek(StateType::Application, &names[0], &cell_in(0, 0))
        .await?;
    ensure!(read == Some(bytes(7)), "the next call reads {read:?}");
    Ok(())
}

/// Buffers each write of `writes` in `session`.
async fn write(session: &Session, names: &[StateName], writes: &BTreeMap<Cell, u8>) {
    for (&(collection, coordinate), &value) in writes {
        let cell = cell_in(0, coordinate);
        let name = &names[collection];
        session
            .seed(StateType::Application, name, &cell, Some(&[value]))
            .await;
    }
}

/// The reader and the owner read give the model value for each cell.
async fn check_reads(
    fx: &Fixture,
    trace: &LateTrace,
    ids: &[CollectionId],
    when: &str,
) -> Result<()> {
    for cell in LateTrace::cells() {
        let (id, key) = (&ids[cell.0], cell_in(0, cell.1));
        let expected = trace.expected(cell);
        let reader = fx.cells.read_committed(id, key.as_ref()).await;
        let owner = CellRead::<Values>::read(&fx.cell_store(), id, key.as_ref())
            .await?
            .0
            .into_inner();
        ensure!(
            reader == expected && owner == expected,
            "{when}, {cell:?} reads {reader:?} and {owner:?}, expected {expected:?}"
        );
    }
    Ok(())
}
