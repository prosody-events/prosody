//! The dedup ids of the later messages of a run, as one durable blob.

use crate::error::{ClassifyError, ErrorCategory};
use bytes::{BufMut, Bytes, BytesMut};
use thiserror::Error;
use uuid::Uuid;

/// The size of one id in a run list.
const ID: usize = size_of::<Uuid>();

/// The dedup ids of the messages after the head of a run, in offset order.
///
/// Each id takes 16 bytes, in the byte order of [`Uuid::as_bytes`]. A single
/// event has an empty list, which is a value and not a tombstone. The Staged
/// and Committed rows of a run carry the list, so admission records the id of
/// every message that the run committed. The read validates a stored list
/// through [`TryFrom<Bytes>`], and the write binds it through its
/// `SerializeValue` impl.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RunList(Bytes);

impl RunList {
    /// The list of a single event.
    #[cfg(test)]
    pub(crate) const EMPTY: Self = Self(Bytes::new());

    /// The list of `ids`, in their order. It allocates once, at its exact
    /// size, and an empty list allocates nothing.
    pub(crate) fn new<I: ExactSizeIterator<Item = Uuid>>(ids: I) -> Self {
        let mut bytes = BytesMut::with_capacity(ID * ids.len());
        for id in ids {
            bytes.put_slice(id.as_bytes());
        }
        Self(bytes.freeze())
    }

    /// The ids of the list, in offset order.
    pub(crate) fn ids(&self) -> impl ExactSizeIterator<Item = Uuid> + Clone + '_ {
        self.0
            .as_chunks::<ID>()
            .0
            .iter()
            .copied()
            .map(Uuid::from_bytes)
    }

    /// The count of ids.
    pub(crate) fn len(&self) -> usize {
        self.0.len() / ID
    }

    /// The first `count` ids and the ids after them. It copies nothing.
    pub(crate) fn split(&self, count: usize) -> (Self, Self) {
        let at = (ID * count).min(self.0.len());
        (Self(self.0.slice(..at)), Self(self.0.slice(at..)))
    }

    /// The bytes that the `run_dedup` column stores.
    pub(crate) fn as_bytes(&self) -> &[u8] {
        &self.0
    }
}

impl TryFrom<Bytes> for RunList {
    type Error = RunListError;

    fn try_from(bytes: Bytes) -> Result<Self, Self::Error> {
        if bytes.len().is_multiple_of(ID) {
            Ok(Self(bytes))
        } else {
            Err(RunListError(bytes.len()))
        }
    }
}

/// A stored run list whose length is not a multiple of 16 bytes.
#[derive(Clone, Copy, Debug, Error, PartialEq, Eq)]
#[error("a stored run list has {0} bytes, which is not a multiple of 16")]
pub struct RunListError(usize);

impl ClassifyError for RunListError {
    fn classify_error(&self) -> ErrorCategory {
        ErrorCategory::Permanent
    }
}

#[cfg(test)]
mod tests;
