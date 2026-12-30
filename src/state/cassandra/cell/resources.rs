use super::CassandraStore;
use super::decode::PointRow;
use super::projection::CassandraProjection;
use super::read::{decode_point, fetch_batch, fetch_marker_state, fetch_point, page, take_row};
use super::ttl_seconds_to_duration;
use super::{
    Arc, CassandraCellResources, CassandraCellStoreError, CassandraSession, CellKey, CellQueries,
    CollectionId, Scan, Section, Stream, TryStreamExt, distinct, pin_mut, try_stream,
};
use crate::cassandra::errors::CassandraStoreError;
use crate::peer::router::grpc::state::Owners;
use crate::state::StateAccessError;
use crate::state::cached::{Cached, read_through};
use crate::state::cell::{Committed, resolve_outside};
use crate::state::cell_key::CellRef;
use crate::state::marker::ReaderEvidence;
use crate::state::resolve::sibling_committed;
use crate::state::store::{Answers, Durable, ReadBatch};
use crate::state_reader::{CellSource, CommittedCellSource};
use futures::try_join;
use std::future::ready;
use tokio::sync::TryLockError;
use tokio::time::{Duration, timeout};
use uuid::Uuid;

impl CassandraCellResources {
    /// Bundles the shared session and prepared cell statements.
    #[must_use]
    pub fn new(session: CassandraSession, queries: Arc<CellQueries>) -> Self {
        Self {
            session,
            queries,
            owners: Owners::default(),
        }
    }

    pub(crate) async fn advertise(
        &self,
        segment: Uuid,
        address: &str,
        token: Uuid,
    ) -> Result<(), CassandraStoreError> {
        self.session
            .execute_unpaged_discard(&self.queries.cells.advertise, (segment, address, token))
            .await
    }

    pub(crate) async fn owner(
        &self,
        segment: Uuid,
    ) -> Result<Option<(String, Uuid)>, CassandraStoreError> {
        Ok(self
            .session
            .session()
            .execute_unpaged(&self.queries.cells.owner, (segment,))
            .await?
            .into_rows_result()?
            .maybe_first_row()?)
    }

    async fn reader_evidence(
        &self,
        id: &CollectionId,
    ) -> Result<ReaderEvidence, CassandraCellStoreError> {
        // Outside readers do not use evidence TTL; version 1 therefore decodes
        // with None.
        let state = fetch_marker_state(&self.session, &self.queries, id, None).await?;
        let staged_committed = match &state.staged {
            Some(marker) => {
                sibling_committed(id, marker, |sibling| async move {
                    fetch_marker_state(&self.session, &self.queries, &sibling, None).await
                })
                .await?
            }
            None => false,
        };
        Ok(ReaderEvidence {
            state,
            staged_committed,
        })
    }

    /// Probe without a lock. A busy stripe or an unresolved stage permits
    /// a committed read but no fill. Bound the lookup, never the fjall write.
    pub(crate) async fn peer_read<
        P: CassandraProjection,
        G,
        A: FnOnce() -> Result<G, TryLockError>,
    >(
        &self,
        cache: &Cached<CassandraStore>,
        acquire: A,
        id: &CollectionId,
        cell: CellRef<'_>,
    ) -> Result<Option<P::Payload>, StateAccessError> {
        let acquire = || {
            let Ok(guard) = acquire() else { return None };
            Some(guard)
        };
        let load = |guard| async move {
            let row = fetch_point::<P>(&self.session, &self.queries, id, cell);
            let lookup = self.peer_miss::<P, _, _>(guard, id, cell, row);
            timeout(Duration::from_millis(250), lookup)
                .await
                .map_err(|_| StateAccessError::Unavailable)?
                .map_err(|e| StateAccessError::store(&e))
        };
        Ok(read_through(cache, id, cell, acquire, load)
            .await?
            .0
            .into_inner())
    }

    /// A late promotion deletes the stage last. Read evidence first so an
    /// earlier cell cannot enter fjall with a later, empty marker snapshot.
    pub(super) async fn peer_miss<P: CassandraProjection, F, G>(
        &self,
        guard: Option<G>,
        id: &CollectionId,
        cell: CellRef<'_>,
        row: F,
    ) -> Result<(Durable<P>, Option<G>), CassandraCellStoreError>
    where
        F: Future<Output = Result<Option<PointRow<P>>, CassandraCellStoreError>>,
    {
        let evidence = self.reader_evidence(id).await?;
        let value = project::<P>(cell, row.await?, &evidence)?;
        let fill = guard.filter(|_| evidence.state.staged.is_none());
        Ok((value, fill))
    }

    /// Reads one section's coordinates and returns answers in input order.
    pub(crate) async fn read_committed_many<P: CassandraProjection>(
        &self,
        id: &CollectionId,
        section: Section,
        batch: &ReadBatch<'_>,
    ) -> Result<Answers<Option<P::Payload>>, CassandraCellStoreError> {
        let coordinates = distinct(batch);
        let (mut rows, evidence) = try_join!(
            fetch_batch::<P>(&self.session, &self.queries, id, section, &coordinates),
            self.reader_evidence(id),
        )?;
        batch
            .read(|coordinate| {
                let key = CellRef {
                    section,
                    coordinate,
                };
                let answer = take_row(&mut rows, coordinate)
                    .map(decode_point::<P>)
                    .transpose()
                    .map(|cell| {
                        cell.and_then(|(cell, _)| resolve_outside(key, &cell, &evidence).cloned())
                    });
                ready(answer)
            })
            .await
    }

    /// Scans committed projections in coordinate order through one evidence
    /// snapshot.
    pub(crate) fn scan_committed<'a, P: CassandraProjection>(
        &'a self,
        id: &'a CollectionId,
        scan: Scan<'a>,
    ) -> impl Stream<Item = Result<(CellKey, P::Payload), CassandraCellStoreError>> + Send + use<'a, P>
    {
        try_stream! {
            let pages = page::<P>(&self.session, &self.queries, id, scan);
            pin_mut!(pages);
            let (evidence, mut row) = try_join!(self.reader_evidence(id), pages.try_next())?;
            while let Some((key, cell)) = row {
                if let Some(bytes) = resolve_outside(key.as_ref(), &cell, &evidence).cloned() {
                    yield (key, bytes);
                }
                row = pages.try_next().await?;
            }
        }
    }
}

impl CellSource for CassandraCellResources {
    type Error = CassandraCellStoreError;
}

impl<P: CassandraProjection> CommittedCellSource<P> for CassandraCellResources {
    async fn load(
        &self,
        id: &CollectionId,
        cell: CellRef<'_>,
    ) -> Result<Option<P::Payload>, Self::Error> {
        let (row, evidence) = try_join!(
            fetch_point::<P>(&self.session, &self.queries, id, cell),
            self.reader_evidence(id),
        )?;
        Ok(project::<P>(cell, row, &evidence)?.0.into_inner())
    }

    async fn load_many(
        &self,
        id: &CollectionId,
        section: Section,
        batch: &ReadBatch<'_>,
    ) -> Result<Answers<Option<P::Payload>>, Self::Error> {
        self.read_committed_many::<P>(id, section, batch).await
    }

    fn scan<'a>(
        &'a self,
        id: &'a CollectionId,
        scan: Scan<'a>,
    ) -> impl Stream<Item = Result<(CellKey, P::Payload), Self::Error>> + Send + use<'a, P> {
        self.scan_committed::<P>(id, scan)
    }
}

fn project<P: CassandraProjection>(
    cell: CellRef<'_>,
    row: Option<PointRow<P>>,
    evidence: &ReaderEvidence,
) -> Result<Durable<P>, CassandraCellStoreError> {
    let Some(row) = row else {
        return Ok((Committed::new(None), None));
    };
    let (value, ttl) = decode_point::<P>(row)?;
    let committed = resolve_outside(cell, &value, evidence).cloned();
    Ok((Committed::new(committed), ttl_seconds_to_duration(ttl)))
}
