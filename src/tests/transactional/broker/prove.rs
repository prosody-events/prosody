//! The proof of the Kafka outcome of a decision from the log of the broker.

use super::{Broker, State};
use crate::decision::{Decision, RecordFingerprint, SegmentKey};
use crate::loader::{At, Outcome, OutcomeError, RawRecord, Reason};
use crate::record::{RECORD_ID_HEADER, RecordId};
use crate::recovery::Prove;
use std::str::from_utf8;

/// The outcome of `decision` in the log of `broker` now.
fn outcome(
    broker: &Broker,
    segment: SegmentKey,
    decision: &Decision,
) -> Result<Outcome, OutcomeError> {
    let entries = broker.log.entries.lock();
    let stop = |reason, at| OutcomeError::Stopped {
        segment,
        batch: decision.batch(),
        reason,
        at,
    };
    let (mut committed, mut aborted, mut open) = (0_usize, Vec::new(), false);
    let mut first = None;
    let outputs: Vec<_> = decision
        .runs()
        .iter()
        .flat_map(|run| &run.outputs)
        .collect();
    for output in &outputs {
        let at = At {
            topic: output.destination.name,
            partition: output.partition,
            offset: output.offset,
        };
        first.get_or_insert(at);
        let Some(entry) = entries.iter().find(|entry| {
            (entry.raw.topic, entry.raw.partition, entry.offset)
                == (at.topic, at.partition, at.offset)
        }) else {
            return Err(stop(Reason::Missing, at));
        };
        if fingerprint(&entry.raw) != Some(output.record) {
            return Err(stop(Reason::Mismatch, at));
        }
        match entry.state {
            State::Open => open = true,
            State::Committed => committed += 1,
            State::Aborted => aborted.push(entry.raw.clone()),
        }
    }
    match first {
        _ if open => Ok(Outcome::Unresolved),
        _ if aborted.len() == outputs.len() => Ok(Outcome::Aborted(aborted)),
        _ if committed == outputs.len() => Ok(Outcome::Committed),
        Some(at) => Err(stop(Reason::Mixed, at)),
        None => Ok(Outcome::Aborted(aborted)),
    }
}

impl Prove for Broker {
    /// Answers from the log now. A proof that finds an open transaction waits
    /// for the next change of a transaction state before it returns
    /// [`Outcome::Unresolved`], as a real proof waits for its reads.
    async fn prove(
        &self,
        segment: SegmentKey,
        decision: &Decision,
    ) -> Result<Outcome, OutcomeError> {
        let mut changes = self.log.changes.subscribe();
        let outcome = outcome(self, segment, decision);
        let unresolved = matches!(outcome, Ok(Outcome::Unresolved));
        self.log.proofs.send_modify(|proofs| {
            proofs.total += 1;
            proofs.unresolved += usize::from(unresolved);
        });
        if unresolved {
            // The sender lives in the log, so the wait ends at a change.
            drop(changes.changed().await);
        }
        outcome
    }
}

/// The fingerprint of the `record-id` header of `raw`.
fn fingerprint(raw: &RawRecord) -> Option<RecordFingerprint> {
    let (_, value) = raw
        .headers
        .iter()
        .find(|(name, _)| &**name == RECORD_ID_HEADER)?;
    let text = from_utf8(value.as_deref()?).ok()?;
    Some(RecordFingerprint::from(&RecordId::from(text)))
}
