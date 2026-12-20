//! The limits of transactional batches.
//!
//! Admission, batch formation, and the decision encoding use these
//! definitions and no others. A batch stops adding runs at the first limit.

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

/// The outputs of one transaction.
pub(crate) const TRANSACTION: Budget = Budget {
    records: 1_024,
    bytes: 8 * 1024 * 1024,
};

/// The largest count of runs of one batch. Batch formation also takes no
/// more ready runs of one source partition than the resolved
/// `max_uncommitted`.
pub(crate) const RUNS: usize = 64;

/// The largest count of distinct destination topics of one transaction.
pub(crate) const DESTINATIONS: usize = 32;

/// The largest encoded decision of one segment, in bytes. Batch formation
/// adds [`Run::encoded_len`](super::Run::encoded_len) and
/// [`Destination::encoded_len`](super::Destination::encoded_len) before it
/// adds a run. They count every identity, marker reference, and output. An
/// offset has a fixed width, so a replacement with new offsets always fits
/// the budget of its decision.
pub(crate) const DECISION_BYTES: usize = 64 * 1024;
