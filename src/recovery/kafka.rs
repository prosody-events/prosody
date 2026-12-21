//! The proof of Kafka outcomes from the brokers of the client.

use super::Prove;
use crate::decision::{Decision, SegmentKey};
use crate::loader::{Outcome, OutcomeError, OutcomeReader, Targets};
use std::sync::Arc;
use std::time::Duration;

/// The longest read of one proof. A proof that finds no complete evidence in
/// this time returns [`Outcome::Unresolved`], and recovery proves again.
const PROOF_WAIT: Duration = Duration::from_secs(10);

impl Prove for OutcomeReader {
    async fn prove(
        &self,
        segment: SegmentKey,
        decision: &Decision,
    ) -> Result<Outcome, OutcomeError> {
        // A decision without outputs had no transaction.
        let Some(targets) = Targets::new(segment, decision) else {
            return Ok(Outcome::Aborted(Vec::new()));
        };
        OutcomeReader::prove(self, &Arc::new(targets), PROOF_WAIT).await
    }
}
