//! The limits of transactional batches.
//!
//! Admission, batch formation, and the decision encoding use these
//! definitions and no others. A batch stops adding runs at the first limit.

use crate::consumer::startup::MaxUncommitted;

/// The largest count of ready runs of one source partition.
const READY_RUNS: usize = 64;

/// A count of records and of their bytes. The bytes of a record are its key,
/// its value when it has one, and the name and value of each header, before
/// compression. A tombstone counts as one record.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Budget {
    /// The count of records.
    pub(crate) records: usize,
    /// The count of bytes.
    pub(crate) bytes: usize,
}

/// The queued and in-flight transactional outputs of one client. It holds
/// eight full transactions.
pub(crate) const CLIENT: Budget = Budget {
    records: 8_192,
    bytes: 64 * 1024 * 1024,
};

/// The outputs of one transaction.
pub(crate) const TRANSACTION: Budget = Budget {
    records: 1_024,
    bytes: 8 * 1024 * 1024,
};

/// The largest count of distinct destination topics of one transaction.
pub(crate) const DESTINATIONS: usize = 32;

/// The largest encoded decision of one segment, in bytes.
/// [`Decision::encoded_len`](super::Decision::encoded_len) counts every
/// identity, marker reference, and output. An offset has a fixed width, so a
/// replacement with new offsets always fits the budget of its decision.
pub(crate) const DECISION_BYTES: usize = 64 * 1024;

/// The largest count of ready runs of one source partition: the smaller of 64
/// and the resolved `max_uncommitted`.
pub(crate) fn ready_runs(max_uncommitted: MaxUncommitted) -> usize {
    max_uncommitted.get().min(READY_RUNS)
}
