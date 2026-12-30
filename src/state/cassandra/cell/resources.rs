use super::CassandraStore;
use super::projection::CassandraProjection;
use super::read::{decode_point, fetch_batch, fetch_marker_state, fetch_point, page, take_row};
use super::ttl_seconds_to_duration;
use super::{
    Arc, CassandraCellResources, CassandraCellStoreError, CassandraSession, CellKey, CellQueries,
    CollectionId, Scan, Section, Stream, TryStreamExt, distinct, pin_mut, try_stream,
};
use crate::cassandra::errors::CassandraStoreError;
use crate::state::StateAccessError;
use crate::state::cached::{Cached, read_through};
use crate::state::cell::{Committed, resolve_outside};
use crate::state::cell_key::CellRef;
use crate::state::marker::ReaderEvidence;
use crate::state::resolve::sibling_committed;
use crate::state::store::{Answers, Durable, ReadBatch};
use crate::state_reader::{CellSource, CommittedCellSource};
use crate::timers::duration::CompactDuration;
use futures::try_join;
use std::future::ready;
use tokio::sync::RwLock;
use tokio::time::{Duration, timeout};
use uuid::Uuid;

impl CassandraCellResources {
    /// Bundles the shared session and prepared cell statements.
    #[must_use]
    pub fn new(session: CassandraSession, queries: Arc<CellQueries>) -> Self {
        Self { session, queries }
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

    /// Bound the Cassandra lookup. A fjall write must finish under the stripe.
    pub(crate) async fn peer_read<P: CassandraProjection>(
        &self,
        cache: &Cached<CassandraStore>,
        id: &CollectionId,
        cell: CellRef<'_>,
        stripe: Option<&RwLock<()>>,
    ) -> Result<Option<P::Payload>, StateAccessError> {
        // Query hits need no stripe. A busy stripe permits an uncached read.
        let mut guard = None;
        let hold = &mut guard;
        let load = || async move {
            *hold = stripe.map(RwLock::try_write);
            let lookup = self.read_committed::<P>(id, cell);
            let mut answer = timeout(Duration::from_millis(250), lookup)
                .await
                .map_err(|_| StateAccessError::Unavailable)?
                .map_err(|e| StateAccessError::store(&e))?;
            if matches!(hold, Some(Err(_))) {
                answer.1 = Some(CompactDuration::new(0));
            }
            Ok::<_, StateAccessError>(answer)
        };
        Ok(read_through(cache, id, cell, load).await?.0.into_inner())
    }

    /// Reads one projection through commit evidence without a durable write.
    async fn read_committed<P: CassandraProjection>(
        &self,
        id: &CollectionId,
        cell: CellRef<'_>,
    ) -> Result<Durable<P>, CassandraCellStoreError> {
        let (row, evidence) = try_join!(
            fetch_point::<P>(&self.session, &self.queries, id, cell),
            self.reader_evidence(id),
        )?;
        let (value, ttl) = row.map(decode_point::<P>).transpose()?.unzip();
        let committed = value.and_then(|v| resolve_outside(cell, &v, &evidence).cloned());
        // Admission can reverse a staged clear. Do not cache its answer.
        let ttl = evidence.state.staged.map_or(ttl.flatten(), |_| Some(0_i32));
        Ok((Committed::new(committed), ttl_seconds_to_duration(ttl)))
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
        Ok(self.read_committed::<P>(id, cell).await?.0.into_inner())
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
