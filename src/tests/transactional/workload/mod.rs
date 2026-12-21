//! The large-call workload of transactional sends.
//!
//! One handler call changes both collections of the [`Fixture`] and holds
//! many small sends, each to its own key. The coordinator publishes them in
//! one Kafka transaction on the broker of `docker-compose.yaml`. The workload
//! measures the decision bytes, the transaction, the process memory, the
//! reservation of the records, and the delay of an ordinary record on the
//! destination partition and on a control partition.
//!
//! The record counts and call limits come from the batch limits of the
//! design. [`Case`] names each shape that the release checks need, and its
//! client [`Limits`] come from the crate. An independent formula checks the
//! decision limit of each case.
//!
//! The decision store is generic. These tests use the memory store, as the
//! testing rules require inside the crate. The final verification runs the
//! same steps over the Cassandra store through the client.
//!
//! [`Fixture`]: super::fixture::Fixture

use crate::decision::limits::{Budget, DECISION_BYTES, Limits, TRANSACTION};
use color_eyre::eyre::{Result, ensure};
use std::fmt::Write as _;
use std::io::{Write as _, stdout};

mod cancel;
mod contention;
mod counted;
mod dispatch;
mod first;
mod lanes;
mod member;
mod reader;
mod resend;
mod tests;

/// The bytes of one decision pointer: the destination index, the partition,
/// the eight-byte offset and the record fingerprint.
const POINTER: usize = 32;

/// The call limit of the release requirement: 10,000 records and 8 MiB.
const REQUIRED: Budget = Budget {
    records: 10_000,
    bytes: TRANSACTION.bytes,
};

/// The candidate maximum: 16,384 records and 16 MiB together.
const CANDIDATE: Budget = Budget {
    records: 16_384,
    bytes: 16 * 1024 * 1024,
};

/// One shape of the workload: the outputs of one call, and the call limit of
/// its client.
#[derive(Clone, Copy, Debug)]
pub(super) struct Case {
    /// The count of outputs of the call. Each has its own key.
    pub(super) records: usize,
    /// The padding bytes of each output value.
    pub(super) pad: usize,
    /// The extra padding bytes of the last output value.
    pub(super) rest: usize,
    /// The call limit of the client. The client settings
    /// `max_transactional_sends_per_call` and
    /// `max_transactional_bytes_per_call` set it.
    pub(super) call: Budget,
}

impl Case {
    /// A call between the required count and the candidate maximum.
    pub(super) const BETWEEN: Self = Self::small(12_000, CANDIDATE);
    /// The candidate corner: 16,384 records whose measured bytes come close to
    /// 16 MiB. Each record also carries its key and the framework headers.
    pub(super) const CORNER: Self = Self {
        records: CANDIDATE.records,
        pad: 768,
        rest: 0,
        call: CANDIDATE,
    };
    /// One record over the default call limit. Admission rejects it before
    /// any decision.
    pub(super) const OVER: Self = Self::small(TRANSACTION.records + 1, TRANSACTION);
    /// The release requirement: 10,000 small outputs in one call.
    pub(super) const REQUIRED: Self = Self::small(REQUIRED.records, REQUIRED);
    /// The full grouping target under the default call limit.
    pub(super) const TARGET: Self = Self::small(TRANSACTION.records, TRANSACTION);

    /// `records` small outputs under the call limit `call`.
    const fn small(records: usize, call: Budget) -> Self {
        Self {
            records,
            pad: 0,
            rest: 0,
            call,
        }
    }

    /// The client limits of the case. The decision limit must equal the
    /// independent [`decision_bytes`] of the design.
    pub(super) fn limits(self) -> Result<Limits> {
        let limits = Limits::new(self.call)?;
        let oracle = decision_bytes(self.call);
        ensure!(
            limits.decision() == oracle,
            "the decision limit is {}, not the {oracle} bytes of the design",
            limits.decision()
        );
        Ok(limits)
    }
}

/// The largest decision of a call limit, by the design: the grouping target,
/// and one pointer for each record above the record target. A limit of
/// 10,000 records gives 352,768 bytes.
fn decision_bytes(call: Budget) -> usize {
    DECISION_BYTES + POINTER * call.records.saturating_sub(TRANSACTION.records)
}

/// Writes one `tx-workload` line of `fields` on stdout, which CI keeps. Each
/// field is `key=value` with a stable key.
fn emit(fields: &[(&str, String)]) -> Result<()> {
    let mut line = String::from("tx-workload");
    for (key, value) in fields {
        write!(line, " {key}={value}")?;
    }
    writeln!(stdout().lock(), "{line}")?;
    Ok(())
}
