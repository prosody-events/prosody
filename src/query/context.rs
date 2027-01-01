//! Read-only access to one key on the partition owner.

use super::Owner;
use crate::loader::KafkaLoader;
use crate::state::cassandra::CassandraCellResources;
use crate::state::cell::Projection;
use crate::state::cell_key::{CellKey, CellRef, Scan, Section};
use crate::state::collection::{StateSession, sealed};
use crate::state::descriptor::{Registered, StateDescriptor, StructuralIdentity};
use crate::state::registry::CollectionDef;
use crate::state::store::{Answers, ReadBatch};
use crate::state::{CollectionId, StateAccessError, StateKey, StateName, StateType};
use crate::state_reader::CommittedCellSource;
use crate::timers::{CompactDateTime, TimerType};
use crate::{Codec, JsonCodec, Key};
use educe::Educe;
use futures::{Stream, StreamExt};
use std::sync::{Arc, Weak};
use tokio::task::coop::cooperative;

/// Reads committed state and scheduled timers for the query key.
/// Ingestion can commit between reads. Handles expire when the query ends.
pub struct QueryContext<C: Codec = JsonCodec>(QuerySession<C>);

/// The session of a read-only collection handle. Only the query can bind a
/// handle.
#[derive(Educe)]
#[educe(Clone(bound()))]
pub struct QuerySession<C: Codec = JsonCodec> {
    owner: Arc<Owner>,
    key: Key,
    loader: KafkaLoader<C>,
    /// Only the dispatcher holds a strong reference. No handle extends the
    /// call.
    scope: Weak<()>,
}

impl<C: Codec> QueryContext<C> {
    pub(crate) fn new(owner: Arc<Owner>, key: Key, loader: KafkaLoader<C>) -> (Self, Arc<()>) {
        let guard = Arc::new(());
        (
            Self(QuerySession {
                owner,
                key,
                loader,
                scope: Arc::downgrade(&guard),
            }),
            guard,
        )
    }

    /// Binds a registered collection, including a private collection.
    ///
    /// # Errors
    ///
    /// Returns an error for an expired query or a registration mismatch.
    pub fn state<D: StateDescriptor>(
        &self,
        registered: Registered<D>,
    ) -> Result<D::Handle<QuerySession<C>>, StateAccessError> {
        registered.descriptor().bind(&self.0)
    }

    /// Returns scheduled times for this key in ascending order.
    ///
    /// # Errors
    ///
    /// Returns an error if the query ends or the timer lookup fails.
    pub async fn scheduled(
        &self,
        timer_type: TimerType,
    ) -> Result<Vec<CompactDateTime>, StateAccessError> {
        self.0.check()?;
        self.0
            .owner
            .timers
            .scheduled_times(&self.0.key, timer_type)
            .await
            .map_err(|e| StateAccessError::store(&e))
    }
}

impl<C: Codec> QuerySession<C> {
    fn check(&self) -> Result<(), StateAccessError> {
        if self.scope.strong_count() == 0 {
            return Err(StateAccessError::Terminated);
        }
        Ok(())
    }

    fn id(
        &self,
        state_type: StateType,
        name: &StateName,
    ) -> Result<CollectionId, StateAccessError> {
        self.check()?;
        Ok(CollectionId::new(
            StateKey::new(self.owner.segment, self.key.clone()),
            state_type,
            name.clone(),
        ))
    }
}

impl<C: Codec> sealed::Session for QuerySession<C> {
    type Engine = Self;
}

impl<C: Codec> StateSession for QuerySession<C> {
    type Loader = KafkaLoader<C>;

    fn loader(&self) -> &Self::Loader {
        &self.loader
    }
}

impl<C: Codec> sealed::ReadEngine<Self> for QuerySession<C> {
    type Plan = ();
    type ReadInner<'a> = ();

    fn verify_registration(
        session: &Self,
        name: &'static str,
        state_type: StateType,
        identity: &StructuralIdentity,
    ) -> Result<StateName, StateAccessError> {
        session.check()?;
        session
            .owner
            .registry
            .verify_state_registration(name, state_type, identity)
    }

    fn collection_def(session: &Self, state_type: StateType, name: &StateName) -> CollectionDef {
        session.owner.registry.def_for(state_type, name)
    }

    async fn begin_read(_: &Self) {}

    fn capture((): &()) {}

    async fn resume(_: &Self, (): &()) {}

    fn fence(session: &Self) -> Result<(), StateAccessError> {
        session.check()
    }
}

impl<C: Codec, P: Projection> sealed::Reads<Self, P> for QuerySession<C>
where
    CassandraCellResources: CommittedCellSource<P>,
{
    async fn read_point(
        session: &Self,
        _inner: &mut Self::ReadInner<'_>,
        state_type: StateType,
        name: &StateName,
        cell: CellRef<'_>,
    ) -> Result<Option<P::Payload>, StateAccessError> {
        CommittedCellSource::<P>::load(&session.owner.cells, &session.id(state_type, name)?, cell)
            .await
            .map_err(|e| StateAccessError::store(&e))
    }

    async fn read_batch(
        session: &Self,
        _inner: &mut Self::ReadInner<'_>,
        state_type: StateType,
        name: &StateName,
        section: Section,
        batch: &ReadBatch<'_>,
    ) -> Result<Answers<Option<P::Payload>>, StateAccessError> {
        CommittedCellSource::<P>::load_many(
            &session.owner.cells,
            &session.id(state_type, name)?,
            section,
            batch,
        )
        .await
        .map_err(|e| StateAccessError::store(&e))
    }

    fn page<'a>(
        session: &'a Self,
        (): &'a (),
        state_type: StateType,
        name: &'a StateName,
        scan: Scan<'a>,
    ) -> impl Stream<Item = Result<(CellKey, P::Payload), StateAccessError>> + Send + use<'a, C, P>
    {
        async_stream::try_stream! {
            let id = session.id(state_type, name)?;
            let rows = CommittedCellSource::<P>::scan(&session.owner.cells, &id, scan);
            futures::pin_mut!(rows);
            while let Some(row) = cooperative(rows.next()).await {
                yield row.map_err(|error| StateAccessError::store(&error))?;
            }
        }
    }
}
