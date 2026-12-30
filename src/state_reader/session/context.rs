//! Collection metadata and shared handles cloned into read sessions.

use crate::Key;
use crate::codec::Codec;
use crate::peer::router::grpc::state::Routes;
use crate::segment::partition_segment_id;
use crate::state::access::StateAccessError;
use crate::state::identity::{CollectionId, StateKey};
use crate::state::registry::CollectionDef;
use crate::state::{StateName, StateType};
use crate::state_reader::backend::ReaderBackend;
use crate::state_reader::cache::ReaderCache;
use crate::state_reader::partition_for_key;
use crate::state_reader::source::Source;
use crate::state_reader::{FallbackPolicy, StateReaderDependencies};
use std::marker::PhantomData;
use std::sync::Arc;
use std::time::Duration;

/// A collection definition whose inherited reader-cache policy is resolved.
#[derive(Clone, Copy)]
pub(crate) struct ReaderCollectionDef {
    pub(super) collection: CollectionDef,
    pub(super) read_cache_ttl: Option<Duration>,
}

impl ReaderCollectionDef {
    pub(crate) fn new(collection: CollectionDef, read_cache_ttl: Option<Duration>) -> Self {
        Self {
            collection,
            read_cache_ttl,
        }
    }
}

/// Everything a reader shares with every session it builds.
pub(crate) struct ReaderContext<C: Codec, B> {
    pub(crate) routes: Option<Arc<Routes>>,
    pub(crate) policy: FallbackPolicy,
    pub(crate) backend: Arc<B>,
    codec: PhantomData<fn() -> C>,
    pub(crate) cache: ReaderCache,
    pub(crate) def: ReaderCollectionDef,
    pub(crate) state_type: StateType,
    pub(crate) name: StateName,
}

impl<C: Codec, B: ReaderBackend<C>> ReaderContext<C, B> {
    pub(crate) fn collection_id(
        &self,
        source: &Source,
        key: Key,
    ) -> Result<CollectionId, StateAccessError> {
        let partition = partition_for_key(key.as_bytes(), source.partition_count)
            .map_err(|e| StateAccessError::store(&e))?;
        let segment = partition_segment_id(source.topic, partition, &source.group_id);
        Ok(CollectionId::new(
            StateKey::new(segment, key),
            self.state_type,
            self.name.clone(),
        ))
    }

    pub(crate) fn new(
        deps: &StateReaderDependencies<C, B>,
        def: ReaderCollectionDef,
        state_type: StateType,
        name: StateName,
    ) -> Self {
        Self {
            backend: deps.backend().clone(),
            routes: deps.routes.clone(),
            policy: FallbackPolicy::PreferOwner,
            codec: PhantomData,
            cache: deps.cache().clone(),
            def,
            state_type,
            name,
        }
    }
}

/// Cloning shares handles without requiring `C: Clone`.
impl<C: Codec, B> Clone for ReaderContext<C, B> {
    fn clone(&self) -> Self {
        Self {
            routes: self.routes.clone(),
            policy: self.policy,
            backend: self.backend.clone(),
            codec: PhantomData,
            cache: self.cache.clone(),
            def: self.def,
            state_type: self.state_type,
            name: self.name.clone(),
        }
    }
}
