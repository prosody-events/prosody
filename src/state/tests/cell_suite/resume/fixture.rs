//! A decided stage over two collections, seeded at an interruption point.

use super::*;
use crate::decision::{Run, Source, Stage};
use crate::state::marker::{EventEvidence, LaterIds, ProvisionalStage};
use crate::state::registry::CollectionDefRegistry;
use crate::state::session::sealed::MessageMarker;

/// The committed cells of one collection, by `(section, coordinate)`.
type Model = BTreeMap<(u8, u8), Bytes>;

/// One decided stage of a message run over two collections of one key.
///
/// The first collection stages cells and can clear sections. The second
/// clears one or more sections and stages no cell. Seeding leaves both
/// collections staged, with no promote started. The model holds the
/// committed cells after an uninterrupted promote.
pub(crate) struct DecidedFixture {
    refs: [CollectionRef; 2],
    run: Run,
    event: EventRef,
    markers: [EventMarker; 2],
    writes: [Vec<(CellKey, ProvisionalWrite)>; 2],
    model: [Model; 2],
    registry: CollectionDefRegistry,
}

impl DecidedFixture {
    /// Commits the base of `case`, then stages the decided stage.
    pub(crate) async fn seed<S: CellStore>(store: &S, case: &ResumeCase) -> Result<Self> {
        let state_key = StateKey::new(Uuid::new_v4(), Arc::from("decided"));
        let names = [StateName::try_new("c0")?, StateName::try_new("c1")?];
        let refs = names.clone().map(|name| {
            CollectionRef::new(
                CollectionId::new(state_key.clone(), StateType::Application, name),
                None,
            )
        });
        let touched: Arc<[_]> = names
            .into_iter()
            .map(|name| (StateType::Application, name))
            .collect();
        let dedup_id = Uuid::new_v4();
        let event = EventRef::Message { dedup_id };

        let mut base = [Model::new(), Model::new()];
        for ((cells, model), collection) in case.base.iter().zip(&mut base).zip(&refs) {
            model.extend(cells.iter().map(|&(cell, value)| (cell, bytes(value))));
            let resolved: Vec<_> = model
                .iter()
                .map(|(&(section, coordinate), value)| {
                    (cell_in(section, coordinate), Some(value.clone()))
                })
                .collect();
            if case.old_commit {
                commit_earlier(store, collection, event, &resolved, &touched).await?;
            } else {
                store.write_resolved(collection, &resolved, &[]).await?;
            }
        }

        let evidence = evidence(touched.clone(), Some(dedup_id));
        let staged = [case.writes.as_slice(), &[]];
        let mut model = base.clone();
        let mut markers = Vec::with_capacity(2);
        let mut writes = Vec::with_capacity(2);
        for index in 0..2 {
            let (cells, cleared) = (staged[index], &case.clears[index]);
            let collection_writes: Vec<_> = cells
                .iter()
                .map(|&((section, coordinate), mutation)| {
                    let prev = base[index].get(&(section, coordinate)).cloned();
                    let write =
                        ProvisionalWrite::new(mutation.value(), Committed::new(prev), event);
                    (cell_in(section, coordinate), write)
                })
                .collect();
            let clears = cleared
                .iter()
                .map(|&section| {
                    SectionClear::frozen(SECTIONS[usize::from(section)], &collection_writes)
                })
                .collect();
            let marker = EventMarker::frozen(event, &collection_writes, clears, &evidence);
            store
                .write_provisional(&refs[index], listed(&marker, &collection_writes)?)
                .await?;

            model[index].retain(|(section, _), _| !cleared.contains(section));
            for &(cell, mutation) in cells {
                match mutation.value() {
                    Some(value) => model[index].insert(cell, value),
                    None => model[index].remove(&cell),
                };
            }
            markers.push(marker);
            writes.push(collection_writes);
        }

        let run = Run {
            key: state_key.key.clone(),
            source: Source::Messages {
                head: MessageMarker::new(dedup_id),
                later: LaterIds::default(),
            },
            stage: Stage::Staged {
                id: evidence.stage,
                collections: touched,
            },
            outputs: Vec::new(),
        };
        Ok(Self {
            refs,
            run,
            event,
            markers: pair(markers)?,
            writes: pair(writes)?,
            model,
            registry: CollectionDefRegistry::default(),
        })
    }

    /// Inspects the decided stage, as a new owner does.
    pub(crate) async fn inspect<S: CellStore>(
        &self,
        store: &S,
    ) -> Result<DecidedStage, ResumeError<S::Error>> {
        let segment_id = self.refs[0].id().state_key().segment_id;
        DecidedStage::inspect(store, &self.registry, segment_id, &self.run).await
    }

    /// Inspects the same run without a stage.
    pub(crate) async fn inspect_clean<S: CellStore>(
        &self,
        store: &S,
    ) -> Result<DecidedStage, ResumeError<S::Error>> {
        let clean = Run {
            stage: Stage::Clean,
            ..self.run.clone()
        };
        let segment_id = self.refs[0].id().state_key().segment_id;
        DecidedStage::inspect(store, &self.registry, segment_id, &clean).await
    }

    /// Promotes each collection through `store` and crashes it at its cut.
    /// `store` must wrap a [`FailingCellStore`] on `handle`.
    pub(crate) async fn interrupt<S: CellStore>(
        &self,
        store: &S,
        handle: &PoisonHandle,
        cuts: [Cut; 2],
    ) -> Result<()> {
        arm_cuts(handle, &self.refs, cuts);
        for index in 0..2 {
            let promote = store
                .commit_provisional(&self.refs[index], &self.markers[index], &self.writes[index])
                .await;
            ensure!(promote.is_err(), "a cut did not stop the promote");
        }
        ensure!(disarm_cuts(handle) == 0, "a cut did not finish");
        Ok(())
    }

    /// Seeds `fault` into a collection whose promote has not started.
    /// Returns the collection name and the stop that recovery must report.
    pub(crate) async fn seed_fault<S: CellStore>(
        &self,
        store: &S,
        fault: Fault,
    ) -> Result<(StateName, Stop)> {
        let index = fault.target();
        let (collection, marker) = (&self.refs[index], &self.markers[index]);
        let writes = &self.writes[index];
        let pick = |value: u8| {
            writes
                .get(usize::from(value) % writes.len().max(1))
                .ok_or_else(|| eyre!("the first collection stages no cell"))
        };
        let other = EventRef::Message {
            dedup_id: Uuid::new_v4(),
        };
        let stop = match fault {
            Fault::Neither(_) => {
                store.abort_provisional(collection, writes).await?;
                Stop::Missing
            }
            Fault::Conflict(_) => {
                let evidence = evidence(marker.touched().into(), marker.dedup());
                let conflict =
                    EventMarker::frozen(self.event, writes, marker.clears().to_vec(), &evidence);
                store
                    .write_provisional(collection, listed(&conflict, writes)?)
                    .await?;
                Stop::Conflict(evidence.stage)
            }
            Fault::Missing(value) => {
                let (cell, write) = pick(value)?;
                let prev = write.prev().cloned();
                store
                    .write_resolved(collection, &[(cell.clone(), prev)], &[])
                    .await?;
                Stop::Cell(cell.clone())
            }
            Fault::Foreign(value) => {
                let (cell, write) = pick(value)?;
                let foreign = [(
                    cell.clone(),
                    ProvisionalWrite::new(write.data().cloned(), Committed::new(None), other),
                )];
                let evidence = evidence(marker.touched().into(), None);
                let staged = EventMarker::frozen(other, &foreign, Vec::new(), &evidence);
                store
                    .write_provisional(collection, listed(&staged, &foreign)?)
                    .await?;
                store
                    .write_provisional(collection, ProvisionalStage::marker_only(marker))
                    .await?;
                Stop::Cell(cell.clone())
            }
            Fault::Event(_) => {
                let renamed: Vec<_> = writes
                    .iter()
                    .map(|(cell, write)| {
                        let prev = Committed::new(write.prev().cloned());
                        let write = ProvisionalWrite::new(write.data().cloned(), prev, other);
                        (cell.clone(), write)
                    })
                    .collect();
                let evidence = EventEvidence {
                    stage: marker.stage(),
                    touched: marker.touched().into(),
                    evidence_ttl: marker.evidence_ttl(),
                    dedup: marker.dedup(),
                    run: LaterIds::default(),
                };
                let renamed_marker =
                    EventMarker::frozen(other, &renamed, marker.clears().to_vec(), &evidence);
                store
                    .write_provisional(collection, listed(&renamed_marker, &renamed)?)
                    .await?;
                Stop::Event(other)
            }
        };
        Ok((collection.id().name().clone(), stop))
    }

    /// Checks that both collections hold the model, with a Committed row of
    /// the decided stage and no residue.
    pub(crate) async fn check<S: CellStore, P: ShapeProbe>(
        &self,
        store: &S,
        probe: &P,
    ) -> Result<()> {
        for index in 0..2 {
            let (id, model) = (self.refs[index].id(), &self.model[index]);
            let state = store.marker_state(id).await?;
            ensure!(state.staged.is_none(), "recovery left a Staged row");
            ensure!(
                state
                    .committed
                    .is_some_and(|committed| committed.certifies(&self.markers[index])),
                "the Committed row does not name the decided stage"
            );
            for section in 0..SECTIONS.len() as u8 {
                for coordinate in 0..RESUME_CELLS {
                    let read =
                        CellRead::<Values>::read(store, id, cell_in(section, coordinate).as_ref())
                            .await?;
                    ensure!(
                        read.0.get() == model.get(&(section, coordinate)),
                        "cell ({section}, {coordinate}) differs from the model"
                    );
                }
            }
            let rows: RowKeys = model
                .keys()
                .map(|&(section, coordinate)| row_key(&cell_in(section, coordinate)))
                .collect();
            ensure!(
                probe.cell_rows(id).await? == rows,
                "the row set differs from the model"
            );
            ensure!(probe.provisional_rows(id).await?.is_empty());
            ensure!(probe.unsettled_marker(id).await?.is_none());
        }
        Ok(())
    }

    /// The two collections of the stage.
    pub(crate) fn refs(&self) -> &[CollectionRef; 2] {
        &self.refs
    }
}

/// Stages `cells` under an earlier attempt of `event` and promotes them. The
/// Committed row of that attempt names another stage id.
async fn commit_earlier<S: CellStore>(
    store: &S,
    collection: &CollectionRef,
    event: EventRef,
    cells: &[(CellKey, Option<Bytes>)],
    touched: &Arc<[(StateType, StateName)]>,
) -> Result<()> {
    let writes: Vec<_> = cells
        .iter()
        .map(|(cell, value)| {
            let write = ProvisionalWrite::new(value.clone(), Committed::new(None), event);
            (cell.clone(), write)
        })
        .collect();
    let dedup = match event {
        EventRef::Message { dedup_id } => Some(dedup_id),
        EventRef::Timer(_) => None,
    };
    let marker = EventMarker::frozen(
        event,
        &writes,
        Vec::new(),
        &evidence(touched.clone(), dedup),
    );
    store
        .write_provisional(collection, listed(&marker, &writes)?)
        .await?;
    store
        .commit_provisional(collection, &marker, &writes)
        .await?;
    Ok(())
}

/// Converts the per-collection values into a pair.
fn pair<T>(values: Vec<T>) -> Result<[T; 2]> {
    values
        .try_into()
        .map_err(|_| eyre!("a decided fixture has two collections"))
}
