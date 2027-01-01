use super::projection::CassandraProjection;
use super::read::{decode_point, fetch_batch, fetch_marker_state, fetch_point, page, take_row};
use super::{
    Arc, CassandraCellResources, CassandraCellStoreError, CassandraSession, CellKey, CellQueries,
    CollectionId, Scan, Section, Stream, TryStreamExt, distinct, pin_mut, try_stream,
};
use super::{CassandraStore, Committed, ReadSource, ttl_seconds_to_duration};
use crate::state::cached::{Cached, expiry_at, warn_skip};
use crate::state::cell::resolve_outside;
use crate::state::cell_key::CellRef;
use crate::state::fjall::{CacheRead, Fill, FjallCellCache};
use crate::state::marker::ReaderEvidence;
use crate::state::resolve::sibling_committed;
use crate::state::store::{Answers, CellBuffer, ReadBatch};
use crate::state_reader::{CellSource, CommittedCellSource};
use futures::try_join;
use std::future::ready;

impl Cached<CassandraStore> {
    /// Reads share the assignment cache and never see a handler's dirty cells.
    pub(crate) fn query_cells(&self) -> CassandraCellResources {
        CassandraCellResources {
            session: self.lower.session.clone(),
            queries: self.lower.queries.clone(),
            source: ReadSource::Query(self.slot.clone(), self.stripes.clone()),
        }
    }
}

impl CassandraCellResources {
    /// Bundles the shared session and prepared cell statements.
    #[must_use]
    pub fn new(session: CassandraSession, queries: Arc<CellQueries>) -> Self {
        Self {
            session,
            queries,
            source: ReadSource::Standalone,
        }
    }

    /// Query scans can outlive the assignment. Never retain its keyspace.
    pub(crate) fn detached(&self) -> Self {
        Self {
            session: self.session.clone(),
            queries: self.queries.clone(),
            source: ReadSource::QueryScan,
        }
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

    fn probe(&self, id: &CollectionId) -> Option<(&FjallCellCache, Option<Fill>, u64)> {
        let ReadSource::Query(slot, stripes) = &self.source else {
            return None;
        };
        // A write that disables the cache must invalidate this fill or
        // finish before we check the slot.
        let fill = stripes.probe(id);
        let cache = slot.active()?;
        Some((cache, fill, cache.clock().now_ms()))
    }

    async fn projected<T>(
        &self,
        id: &CollectionId,
        rows: impl Future<Output = Result<T, CassandraCellStoreError>>,
    ) -> Result<(ReaderEvidence, T), CassandraCellStoreError> {
        // A promotion can clear a cell and remove its marker. Owner queries
        // must read the evidence before the cell to observe that clear.
        match self.source {
            ReadSource::Standalone => try_join!(self.reader_evidence(id), rows),
            ReadSource::Query(..) | ReadSource::QueryScan => {
                Ok((self.reader_evidence(id).await?, rows.await?))
            }
        }
    }

    /// Reads one projection through commit evidence without a durable write.
    async fn read_committed<P: CassandraProjection>(
        &self,
        id: &CollectionId,
        cell: CellRef<'_>,
    ) -> Result<Option<P::Payload>, CassandraCellStoreError> {
        let mut probe = self.probe(id);
        if let Some((cache, ..)) = &probe {
            match cache.get::<P>(id, cell).await {
                Ok(CacheRead::Hit((value, _))) => return Ok(value.into_inner()),
                Ok(_) => {}
                Err(error) => {
                    warn_skip("read", &error);
                    probe = None;
                }
            }
        }
        let row = fetch_point::<P>(&self.session, &self.queries, id, cell);
        let (evidence, row) = self.projected(id, row).await?;
        let (value, ttl) = project::<P>(row, cell, &evidence)?;
        if let Some((cache, Some(fill), now)) = probe
            && evidence.state.staged.is_none()
            && let Err(error) = cache
                .put_batch::<P>(
                    id,
                    [(cell, Committed::new(value.clone()), expiry_at(now, ttl))],
                    Some(fill),
                )
                .await
        {
            warn_skip("populate", &error);
        }
        Ok(value)
    }

    /// Reads one section's coordinates and returns answers in input order.
    pub(crate) async fn read_committed_many<P: CassandraProjection>(
        &self,
        id: &CollectionId,
        section: Section,
        batch: &ReadBatch<'_>,
    ) -> Result<Answers<Option<P::Payload>>, CassandraCellStoreError> {
        // Never combine a cache hit with a row from a later commit.
        let mut fill = None;
        if let Some((cache, ticket, now)) = self.probe(id) {
            match cache.get_batch::<P>(id, section, batch).await {
                Ok(probes) => {
                    if let Ok(hits) = probes.try_map(|probe| match probe {
                        CacheRead::Hit((value, _)) => Ok(value.get().cloned()),
                        _ => Err(()),
                    }) {
                        return Ok(hits);
                    }
                    fill = ticket.map(|ticket| (cache, ticket, now, probes));
                }
                Err(error) => warn_skip("read batch", &error),
            }
        }
        let coordinates = distinct(batch);
        let rows = fetch_batch::<P>(&self.session, &self.queries, id, section, &coordinates);
        let (evidence, mut rows) = self.projected(id, rows).await?;
        let mut missing =
            CellBuffer::with_capacity(if fill.is_some() { coordinates.len() } else { 0 });
        let answers = batch
            .read(|index, coordinate| {
                let key = CellRef {
                    section,
                    coordinate,
                };
                let answer = project::<P>(take_row(&mut rows, coordinate), key, &evidence).map(
                    |(value, ttl)| {
                        if let Some((_, _, now, probes)) = &fill
                            && !matches!(probes[index], CacheRead::Hit(_))
                        {
                            missing.push((
                                key,
                                Committed::new(value.clone()),
                                expiry_at(*now, ttl),
                            ));
                        }
                        value
                    },
                );
                ready(answer)
            })
            .await?;
        if let Some((cache, ticket, ..)) = fill
            && evidence.state.staged.is_none()
            && let Err(error) = cache.put_batch::<P>(id, missing, Some(ticket)).await
        {
            warn_skip("populate batch", &error);
        }
        Ok(answers)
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
            let (evidence, mut row) = self.projected(id, pages.try_next()).await?;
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
        self.read_committed::<P>(id, cell).await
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
    row: Option<super::decode::PointRow<P>>,
    cell: CellRef<'_>,
    evidence: &ReaderEvidence,
) -> Result<(Option<P::Payload>, Option<super::CompactDuration>), CassandraCellStoreError> {
    let Some(row) = row else {
        return Ok((None, None));
    };
    let (value, ttl) = decode_point::<P>(row)?;
    Ok((
        resolve_outside(cell, &value, evidence).cloned(),
        ttl_seconds_to_duration(ttl),
    ))
}
