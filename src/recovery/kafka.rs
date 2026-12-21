//! The proof of Kafka outcomes from the brokers of the client.

use super::Prove;
use crate::loader::{Outcome, OutcomeError, OutcomeReader, Targets};
use std::sync::Arc;
use std::time::Duration;

impl Prove for OutcomeReader {
    async fn prove(&self, targets: &Arc<Targets>, wait: Duration) -> Result<Outcome, OutcomeError> {
        OutcomeReader::prove(self, targets, wait).await
    }
}
