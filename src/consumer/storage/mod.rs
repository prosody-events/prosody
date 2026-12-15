//! Typed consumer storage composition.
//!
//! One concrete component family binds trigger, defer, deduplication, loader,
//! and keyed-state providers. Runtime configuration never enters mode wiring.

use crate::cassandra::errors::CassandraStoreError;
use crate::consumer::middleware::defer::error::CassandraDeferStoreError;
use crate::loader::KafkaLoaderError;
use crate::timers::store::cassandra::CassandraTriggerStoreError;
use std::num::NonZeroUsize;
use thiserror::Error;

pub(crate) mod components;
pub(crate) use components::{ComponentsOf, ConsumerStorageBackend};

use crate::cassandra::{Ttl, TtlError};
use crate::otel::SpanRelation;

#[derive(Clone, Copy)]
pub(crate) struct ConsumerStorageInputs {
    pub(crate) dedup_ttl: Ttl,
    pub(crate) dedup_cache_capacity: NonZeroUsize,
    /// Capacity of each shared defer store cache. Only pipeline mode creates
    /// defer stores. The other modes pass zero, so their caches hold nothing.
    /// A zero is valid here, so a nonzero type would only give it a new name.
    pub(crate) defer_cache_size: usize,
    pub(crate) timer_spans: SpanRelation,
}

/// Errors that can occur during consumer storage creation.
#[derive(Debug, Error)]
pub enum StoreCreationError {
    /// Failed to create trigger store.
    #[error("failed to create trigger store: {0:#}")]
    TriggerStore(Box<CassandraTriggerStoreError>),

    /// Failed to initialize the shared Cassandra store: session creation or
    /// statement preparation for any of the stores it backs (message/timer
    /// defer, deduplication, keyed-state cell, identity, and publication).
    #[error("failed to initialize cassandra store: {0:#}")]
    Cassandra(Box<CassandraStoreError>),

    /// Failed to create segment store.
    #[error("failed to create segment store: {0:#}")]
    SegmentStore(Box<CassandraDeferStoreError>),

    /// Failed to create the Kafka message loader.
    #[error("failed to create message loader: {0:#}")]
    Loader(#[from] KafkaLoaderError),

    /// The deduplication TTL is outside the range that [`Ttl`] accepts.
    #[error("invalid deduplication TTL: {0:#}")]
    DeduplicationTtl(#[source] TtlError),
}

impl From<CassandraTriggerStoreError> for StoreCreationError {
    fn from(e: CassandraTriggerStoreError) -> Self {
        Self::TriggerStore(Box::new(e))
    }
}

impl From<CassandraStoreError> for StoreCreationError {
    fn from(e: CassandraStoreError) -> Self {
        Self::Cassandra(Box::new(e))
    }
}

impl From<CassandraDeferStoreError> for StoreCreationError {
    fn from(e: CassandraDeferStoreError) -> Self {
        Self::SegmentStore(Box::new(e))
    }
}
