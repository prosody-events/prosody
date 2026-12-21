//! The limits of transactional batches.
//!
//! Admission, batch formation, and the decision encoding use these
//! definitions and no others. A batch stops adding runs at the first target.
//! One call can exceed a target up to the [`Limits`] of its client, and then
//! runs alone.

use super::codec::OUTPUT;
use std::cmp::max;
use thiserror::Error;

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

/// The call, queue, decision and batch limits of one client.
///
/// **Invariant:** the call is at least [`TRANSACTION`], and the decision
/// limit holds the pointers of every record of the call.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Limits {
    call: Budget,
    decision: usize,
    ready_runs: usize,
}

/// The grouping target of one transaction. It is also the default and the
/// least call limit.
pub(crate) const TRANSACTION: Budget = Budget {
    records: 1_024,
    bytes: 8 * 1024 * 1024,
};

/// The least count of queued and in-flight transactional outputs of one
/// client.
pub(crate) const CLIENT: Budget = Budget {
    records: 8 * TRANSACTION.records,
    bytes: 8 * TRANSACTION.bytes,
};

/// The largest count of runs of one batch. Batch formation also takes no
/// more ready runs of one source partition than the resolved
/// `max_uncommitted`.
pub(crate) const RUNS: usize = 64;

/// The largest count of distinct destination topics of one transaction.
pub(crate) const DESTINATIONS: usize = 32;

/// The grouping target of one encoded decision, in bytes. It is also the
/// decision limit of the default call. The exact size of a planned decision
/// is [`Decision::header_len`](super::Decision::header_len) plus
/// [`Destination::encoded_len`](super::Destination::encoded_len) of each
/// distinct destination plus [`Run::encoded_len`](super::Run::encoded_len) of
/// each run. An offset has a fixed width, so a replacement with new offsets
/// always fits the budget of its decision.
pub(crate) const DECISION_BYTES: usize = 64 * 1024;

impl Limits {
    /// The grouping targets also serve as the default call limits.
    pub(crate) const DEFAULT: Self = Self {
        call: TRANSACTION,
        decision: DECISION_BYTES,
        ready_runs: RUNS,
    };

    /// The limits of a client whose calls can hold `call`. Each record above
    /// the default adds the encoded width of one output to the decision
    /// limit.
    ///
    /// # Errors
    ///
    /// Returns [`LimitsError`] when `call` is below [`TRANSACTION`], or when
    /// the decision limit overflows.
    pub(crate) fn new(call: Budget) -> Result<Self, LimitsError> {
        if call.records < TRANSACTION.records || call.bytes < TRANSACTION.bytes {
            return Err(LimitsError::Below(call));
        }
        let decision = (call.records - TRANSACTION.records)
            .checked_mul(OUTPUT)
            .and_then(|pointers| pointers.checked_add(DECISION_BYTES))
            .ok_or(LimitsError::Overflow(call))?;
        Ok(Self {
            call,
            decision,
            ready_runs: RUNS,
        })
    }

    /// Limits new batches across message and timer sources. Each source
    /// has its own permits. Recovery still accepts up to [`RUNS`] runs.
    pub(crate) fn with_max_uncommitted(mut self, max_uncommitted: usize) -> Self {
        self.ready_runs = RUNS.min(max_uncommitted);
        self
    }

    /// The most ready runs that can join one batch.
    pub(crate) fn ready_runs(self) -> usize {
        self.ready_runs
    }

    /// The largest outputs of one call.
    pub(crate) fn call(self) -> Budget {
        self.call
    }

    /// The largest queued and in-flight outputs of the client. The queue
    /// holds at least one call.
    pub(crate) fn queue(self) -> Budget {
        Budget {
            records: max(CLIENT.records, self.call.records),
            bytes: max(CLIENT.bytes, self.call.bytes),
        }
    }

    /// The largest encoded decision, in bytes.
    pub(crate) fn decision(self) -> usize {
        self.decision
    }
}

/// The space left for metadata after the pointers of `records` outputs.
pub(crate) fn metadata_budget(decision: usize, records: usize) -> usize {
    decision.saturating_sub(records.saturating_mul(OUTPUT))
}

/// The least call limit, in records, whose limits admit a decision of `len`
/// bytes with `records` outputs.
pub(crate) fn needed_records(len: usize, records: usize) -> usize {
    let pointers = len.saturating_sub(DECISION_BYTES).div_ceil(OUTPUT);
    max(records, TRANSACTION.records.saturating_add(pointers))
}

/// A call limit that a client cannot use.
#[derive(Clone, Copy, Debug, Error, PartialEq, Eq)]
pub(crate) enum LimitsError {
    /// The call limit is below the default.
    #[error(
        "a call limit of {} records and {} bytes is below the least limit of {} records and {} \
         bytes",
        .0.records, .0.bytes, TRANSACTION.records, TRANSACTION.bytes
    )]
    Below(Budget),
    /// The decision limit of the call does not fit in memory.
    #[error("a call limit of {} records needs a decision larger than memory", .0.records)]
    Overflow(Budget),
}
