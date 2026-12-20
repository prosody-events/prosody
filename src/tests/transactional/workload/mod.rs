//! The large-call workload of transactional sends.
//!
//! One handler call changes both collections of the [`Fixture`] and holds
//! many small sends, each to its own key. The coordinator publishes them in
//! one Kafka transaction on the broker of `docker-compose.yaml`. The workload
//! measures the decision bytes, the transaction, the process memory, the
//! reservation of the records, and the delay of an ordinary record on the
//! destination partition and on a control partition.
//!
//! The record counts and limits come from the batch limits of the design.
//! [`Limits`] holds the call limit of a client. [`Case`] names each shape
//! that the release checks need. A case that needs a later change of the
//! stack runs only with `--run-ignored`, and its test names that change.
//!
//! The decision store is generic. These tests use the memory store, as the
//! testing rules require inside the crate. The final verification runs the
//! same steps over the Cassandra store through the client.
//!
//! [`Fixture`]: super::fixture::Fixture

use crate::decision::limits::{Budget, CLIENT, DECISION_BYTES, TRANSACTION};

mod counted;
mod dispatch;
mod kafka;
mod member;
mod reader;
mod tests;

/// The bytes of one decision pointer: the destination index, the partition,
/// the eight-byte offset and the record fingerprint.
const POINTER: usize = 32;

/// The call limit of a client: the most records and output bytes of one
/// handler call.
///
/// The defaults equal the grouping target. The client settings
/// `max_transactional_sends_per_call` and `max_transactional_bytes_per_call`
/// raise them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Limits(Budget);

/// One shape of the workload: the outputs of one call, and the call limit of
/// its client.
#[derive(Clone, Copy, Debug)]
pub(super) struct Case {
    /// The count of outputs of the call. Each has its own key.
    pub(super) records: usize,
    /// The padding bytes of each output value.
    pub(super) pad: usize,
    /// The call limit of the client.
    pub(super) limits: Limits,
}

impl Limits {
    /// The candidate maximum: 16,384 records and 16 MiB together.
    pub(super) const CANDIDATE: Self = Self(Budget {
        records: 16_384,
        bytes: 16 * 1024 * 1024,
    });
    /// The default call limit, which equals the grouping target.
    pub(super) const DEFAULT: Self = Self(TRANSACTION);
    /// The limit of the release requirement: 10,000 records and 8 MiB.
    pub(super) const REQUIRED: Self = Self(Budget {
        records: 10_000,
        bytes: TRANSACTION.bytes,
    });

    /// The records and bytes of the limit.
    pub(super) fn budget(self) -> Budget {
        self.0
    }

    /// The queued and in-flight outputs of one client: eight grouping
    /// targets, or one call when the call limit is larger.
    pub(super) fn client(self) -> Budget {
        Budget {
            records: CLIENT.records.max(self.0.records),
            bytes: CLIENT.bytes.max(self.0.bytes),
        }
    }

    /// The largest decision of one call: the grouping target, and one pointer
    /// for each record above the record target.
    pub(super) fn decision(self) -> usize {
        let above = self.0.records.saturating_sub(TRANSACTION.records);
        DECISION_BYTES + POINTER * above
    }
}

impl Case {
    /// A call between the required count and the candidate maximum.
    pub(super) const BETWEEN: Self = Self::small(12_000, Limits::CANDIDATE);
    /// The candidate corner: 16,384 records whose measured bytes come close to
    /// 16 MiB. Each record also carries its key and the framework headers.
    pub(super) const CORNER: Self = Self {
        records: 16_384,
        pad: 768,
        limits: Limits::CANDIDATE,
    };
    /// One record over the default limit. Admission rejects it before any
    /// decision.
    pub(super) const OVER: Self = Self::small(TRANSACTION.records + 1, Limits::DEFAULT);
    /// The release requirement: 10,000 small outputs in one call.
    pub(super) const REQUIRED: Self = Self::small(10_000, Limits::REQUIRED);
    /// The full grouping target under the default limit. It publishes today.
    pub(super) const TARGET: Self = Self::small(TRANSACTION.records, Limits::DEFAULT);

    /// `records` small outputs under `limits`.
    const fn small(records: usize, limits: Limits) -> Self {
        Self {
            records,
            pad: 0,
            limits,
        }
    }
}
