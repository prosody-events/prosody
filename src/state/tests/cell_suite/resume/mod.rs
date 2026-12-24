//! Recovery of a decided stage after an interrupted promote.
//!
//! [`DecidedFixture`] seeds one decided stage over two collections of one
//! key. A [`Cut`] stops a promote at a marker or chunk boundary, and a
//! [`Fault`] seeds durable state that contradicts the decision. The runners
//! compare recovery with the model of an uninterrupted promote.

use super::*;
use crate::state::manager::Admission;
use crate::state::resume::{DecidedStage, Intent, ResumeError, Stop};
use crate::state::tests::support::admit_registered;

mod fixture;
mod runner;

pub(crate) use fixture::DecidedFixture;
pub(crate) use runner::{run_resume_equivalence, run_resume_stops};

/// The coordinates of each section that a case draws from.
const RESUME_CELLS: u8 = 4;

/// The cells of the two sections, one bit each in a [`Cut::Middle`] mask.
const RESUME_POOL: u8 = RESUME_CELLS * SECTIONS.len() as u8;

/// Where a crash stops the promote of one collection.
///
/// A promote writes the Committed row first. Its middle units then land in
/// any order, because split chunks run concurrently. It deletes the Staged
/// row last. A unit promotes one staged cell or erases one cell that a
/// section clear removes.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Cut {
    /// Before the Committed row.
    Start,
    /// After the Committed row and the middle units that the masks select.
    /// Bit `i` of `promoted` selects staged write `i`. Bit `i` of `erased`
    /// selects pool cell `i`, when a clear removes it.
    Middle { promoted: u8, erased: u8 },
    /// After the Staged row delete, so the promote finished.
    End,
}

/// Durable state that contradicts the decision in one collection.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Fault {
    /// A restore removed the stage, so no marker row names it. An older
    /// commit of the same input can remain.
    Neither(u8),
    /// Another attempt staged over the collection.
    Conflict(u8),
    /// One listed cell of the first collection holds its committed value.
    Missing(u8),
    /// One listed cell of the first collection holds a provisional value of
    /// another event.
    Foreign(u8),
}

/// One generated decided stage and the crashes that interrupt it.
#[derive(Clone, Debug)]
pub(crate) struct ResumeCase {
    /// The committed cells of each collection before the stage.
    base: [Vec<((u8, u8), u8)>; 2],
    /// The staged cells of the first collection. The second stages none.
    /// Half the cases add a wide run of cells to section 0, near or past the
    /// size of one read batch.
    writes: Vec<((u8, u8), Mutation)>,
    /// The cleared sections of each collection. The second clears one or
    /// more.
    clears: [Vec<u8>; 2],
    /// An earlier attempt of the same input committed the base.
    old_commit: bool,
    /// A checkpoint uses its stage ID as its event. This case has no earlier
    /// calls, so the source names no messages.
    checkpoint: bool,
    /// Where the first promote stops in each collection.
    first: [Cut; 2],
    /// Where the first recovery stops in each collection.
    again: [Cut; 2],
}

impl Cut {
    /// Runs this prefix of the promote of `marker` and `writes` on `store`.
    pub(crate) async fn apply<S: CellStore>(
        self,
        store: &S,
        collection: &CollectionRef,
        marker: &EventMarker,
        writes: &[(CellKey, ProvisionalWrite)],
    ) -> Result<(), S::Error> {
        let (promoted, erased) = match self {
            Self::Start => return Ok(()),
            Self::End => return store.commit_provisional(collection, marker, writes).await,
            Self::Middle { promoted, erased } => (promoted, erased),
        };
        write_evidence(store, collection, marker).await?;
        for (index, (cell, write)) in writes.iter().enumerate() {
            if promoted & (1 << (index % 8)) == 0 {
                continue;
            }
            match write.data() {
                Some(_) => {
                    store
                        .mark_resolved(collection, slice::from_ref(cell))
                        .await?;
                }
                None => {
                    store
                        .write_resolved(collection, &[(cell.clone(), None)], &[])
                        .await?;
                }
            }
        }
        for index in (0..RESUME_POOL).filter(|index| erased & (1 << index) != 0) {
            let cell = cell_in(index / RESUME_CELLS, index % RESUME_CELLS);
            let removed = marker.clears().iter().any(|clear| {
                clear.section() == cell.section
                    && clear.survivors().binary_search(&cell.coordinate).is_err()
            });
            if removed {
                store
                    .write_resolved(collection, &[(cell, None)], &[])
                    .await?;
            }
        }
        Ok(())
    }
}

impl Fault {
    /// The collection that this fault changes.
    fn target(self) -> usize {
        match self {
            Self::Missing(_) | Self::Foreign(_) => 0,
            Self::Neither(target) | Self::Conflict(target) => usize::from(target % 2),
        }
    }
}

/// Picks `Start`, `End`, or a middle cut with masks at either end or between.
impl Arbitrary for Cut {
    fn arbitrary(g: &mut Gen) -> Self {
        let mask = |g: &mut Gen| match u8::arbitrary(g) % 3 {
            0 => 0,
            1 => u8::MAX,
            _ => u8::arbitrary(g),
        };
        match u8::arbitrary(g) % 4 {
            0 => Self::Start,
            1 => Self::End,
            _ => Self::Middle {
                promoted: mask(g),
                erased: mask(g),
            },
        }
    }
}

impl Arbitrary for Fault {
    fn arbitrary(g: &mut Gen) -> Self {
        let value = u8::arbitrary(g);
        match u8::arbitrary(g) % 4 {
            0 => Self::Neither(value),
            1 => Self::Conflict(value),
            2 => Self::Missing(value),
            _ => Self::Foreign(value),
        }
    }
}

impl Arbitrary for ResumeCase {
    fn arbitrary(g: &mut Gen) -> Self {
        let cell = |g: &mut Gen| (u8::arbitrary(g) % 2, u8::arbitrary(g) % RESUME_CELLS);
        let base = [(); 2].map(|()| {
            (0..u8::arbitrary(g) % RESUME_POOL)
                .map(|_| (cell(g), u8::arbitrary(g)))
                .collect()
        });
        let mut writes: Vec<((u8, u8), Mutation)> = Vec::new();
        for _ in 0..=u8::arbitrary(g) % RESUME_POOL {
            let next = (cell(g), Mutation::arbitrary(g));
            if !writes.iter().any(|(written, _)| *written == next.0) {
                writes.push(next);
            }
        }
        // The wide run starts after the pool, so its cells are distinct.
        if bool::arbitrary(g) {
            let wide = CELL_BATCH.get() - 8 + usize::from(u8::arbitrary(g) % 120);
            let cells =
                (0..wide).map(|offset| ((0, RESUME_CELLS + offset as u8), Mutation::arbitrary(g)));
            writes.extend(cells);
        }
        let sections = |g: &mut Gen| (0..2).filter(|_| bool::arbitrary(g)).collect::<Vec<u8>>();
        let mut second = sections(g);
        if second.is_empty() {
            second.push(u8::arbitrary(g) % 2);
        }
        Self {
            base,
            writes,
            clears: [sections(g), second],
            old_commit: bool::arbitrary(g),
            checkpoint: bool::arbitrary(g),
            first: [Cut::arbitrary(g), Cut::arbitrary(g)],
            again: [Cut::arbitrary(g), Cut::arbitrary(g)],
        }
    }
}

/// Arms one cut for each collection of `refs`. Each promote of a collection
/// takes its cut once.
fn arm_cuts(handle: &PoisonHandle, refs: &[CollectionRef; 2], cuts: [Cut; 2]) {
    let cuts = refs
        .iter()
        .zip(cuts)
        .map(|(collection, cut)| (collection.id().name().clone(), cut))
        .collect();
    *handle.lock() = Some(Poison::Cuts(cuts));
}

/// Disarms the slot. Returns the number of cuts that no promote took.
fn disarm_cuts(handle: &PoisonHandle) -> usize {
    match handle.lock().take() {
        Some(Poison::Cuts(cuts)) => cuts.len(),
        _ => 0,
    }
}
