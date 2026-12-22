//! Limits for one call and for all transactions of one client.

use super::{ConsumerConfiguration, ValidationError};
use crate::producer::transaction::{MAX_BYTES, check_call, metadata_budget};
use thiserror::Error;

/// The capacity for a selected handler. An explicit commit does not reset a
/// call's counters.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub struct TransactionalSendLimits {
    /// Maximum records in a combined batch.
    pub target_records: usize,
    /// Maximum bytes in a combined batch.
    pub target_bytes: usize,
    /// Maximum decision bytes in a combined batch.
    pub target_decision_bytes: usize,
    /// Maximum records from one handler call.
    pub call_records: usize,
    /// Maximum bytes from one handler call.
    pub call_bytes: usize,
    /// Maximum decision bytes at the configured record count.
    pub call_decision_bytes: usize,
    /// Maximum queued records per client.
    pub queue_records: usize,
    /// Maximum queued bytes per client.
    pub queue_bytes: usize,
    /// Maximum distinct output topics per transaction.
    pub destinations: usize,
    /// Maximum runs that can join one transaction.
    pub ready_runs: usize,
}

impl TransactionalSendLimits {
    /// Check one call. Count key, value and header bytes.
    ///
    /// # Errors
    /// Returns the first exceeded limit.
    pub fn check_call(
        &self,
        records: usize,
        bytes: usize,
        destinations: usize,
    ) -> Result<(), CallLimitError> {
        check_call(self.call_records, records, bytes, destinations)
    }

    /// Space for the encoded sources, collection names and topics after the
    /// offset reservation.
    #[must_use]
    pub fn metadata_bytes(&self, records: usize) -> Option<usize> {
        (records <= self.call_records).then(|| metadata_budget(records))
    }
}

pub(super) fn resolve(
    config: &ConsumerConfiguration,
) -> Result<TransactionalSendLimits, ValidationError> {
    let n = config.max_transactional_sends_per_call;
    if !(1024..=10_000).contains(&n) {
        return Err(ValidationError::new("max_transactional_sends_per_call"));
    }
    if config.max_transactional_bytes_per_call.get() != MAX_BYTES as u64 {
        return Err(ValidationError::new("max_transactional_bytes_per_call"));
    }
    Ok(TransactionalSendLimits {
        target_records: 1024,
        target_bytes: MAX_BYTES,
        target_decision_bytes: 128 * 1024,
        call_records: n,
        call_bytes: MAX_BYTES,
        call_decision_bytes: 128 * 1024 + 16 * (n - 1024),
        queue_records: n.max(8192),
        queue_bytes: 8 * MAX_BYTES,
        destinations: 32,
        ready_runs: super::startup::MaxUncommitted::without_scheduler(config)
            .get()
            .min(64),
    })
}

/// A call exceeds a supported limit.
#[derive(Clone, Copy, Debug, Error, PartialEq, Eq)]
#[error("The call needs {required} {field}. The limit is {available}.")]
pub struct CallLimitError {
    /// The unit of both counts.
    pub field: &'static str,
    /// The amount the call needs.
    pub required: usize,
    /// The supported maximum.
    pub available: usize,
}
