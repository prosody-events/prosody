//! The dedup ids of the later messages of a run, as one durable blob.

use bytes::{BufMut, Bytes, BytesMut};
use thiserror::Error;
use uuid::Uuid;

/// The size of one id in bytes.
const ID: usize = size_of::<Uuid>();

/// The dedup ids of the messages after the head of a run, in offset order.
///
/// Each id takes 16 bytes, in the byte order of [`Uuid::as_bytes`]. A single
/// event has no later ids, which is an empty value and not a tombstone. The
/// Staged and Committed rows of a run carry them, so admission records the id
/// of every message that the run committed. The read validates stored bytes
/// through [`TryFrom<Bytes>`], and the write binds them through the
/// `SerializeValue` impl.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct LaterIds(Bytes);

impl LaterIds {
    /// The later ids of a single event: none.
    #[cfg(test)]
    pub(crate) const EMPTY: Self = Self(Bytes::new());

    /// Builds the later ids from `ids`, in order. It allocates once, at the
    /// exact size, and an empty `ids` allocates nothing.
    pub(crate) fn new<I: ExactSizeIterator<Item = Uuid>>(ids: I) -> Self {
        let mut bytes = BytesMut::with_capacity(ID * ids.len());
        for id in ids {
            bytes.put_slice(id.as_bytes());
        }
        Self(bytes.freeze())
    }

    /// The ids of the list, in offset order.
    pub(crate) fn ids(&self) -> impl Iterator<Item = Uuid> + '_ {
        self.0
            .as_chunks::<ID>()
            .0
            .iter()
            .copied()
            .map(Uuid::from_bytes)
    }

    /// The id at `index`, from zero.
    pub(crate) fn get(&self, index: usize) -> Option<Uuid> {
        let id = self.0.as_chunks::<ID>().0.get(index)?;
        Some(Uuid::from_bytes(*id))
    }

    /// The count of ids.
    pub(crate) fn len(&self) -> usize {
        self.0.len() / ID
    }

    /// Whether the list holds no id.
    pub(crate) fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// The first `count` ids, or the whole list when it holds fewer. It
    /// copies nothing.
    pub(crate) fn prefix(&self, count: usize) -> Self {
        Self(self.0.slice(..(ID * count).min(self.0.len())))
    }

    /// The bytes that the `run_dedup_ids` column stores.
    pub(crate) fn as_bytes(&self) -> &[u8] {
        &self.0
    }
}

impl TryFrom<Bytes> for LaterIds {
    type Error = LaterIdsError;

    fn try_from(bytes: Bytes) -> Result<Self, Self::Error> {
        if bytes.len().is_multiple_of(ID) {
            Ok(Self(bytes))
        } else {
            Err(LaterIdsError(bytes.len()))
        }
    }
}

/// Stored later ids whose length is not a multiple of 16 bytes.
#[derive(Clone, Copy, Debug, Error, PartialEq, Eq)]
#[error("stored later ids have {0} bytes, which is not a multiple of 16")]
pub struct LaterIdsError(usize);

#[cfg(test)]
mod tests;
