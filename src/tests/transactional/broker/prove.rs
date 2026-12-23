//! The proof of the Kafka outcome of a decision from the log of the broker.

use super::{Broker, State};
use crate::decision::RecordFingerprint;
use crate::loader::{Outcome, OutcomeError, RawRecord, Reason, Replay, Targets};
use crate::record::{RECORD_ID_HEADER, RecordId};
use crate::recovery::Prove;
use std::str::from_utf8;
use std::sync::Arc;
use std::time::Duration;

/// The outcome of the outputs of `targets` in the log of `broker` now.
fn outcome(broker: &Broker, targets: &Targets) -> Result<Proof, OutcomeError> {
    let entries = broker.log.entries.lock();
    let outputs = targets.outputs();
    let (mut committed, mut aborted, mut open) = (0_usize, Vec::new(), false);
    let mut slots = Vec::new();
    for (slot, &(at, record)) in outputs.iter().enumerate() {
        let Some(entry) = entries.iter().find(|entry| {
            (entry.raw.topic, entry.raw.partition, entry.offset)
                == (at.topic, at.partition, at.offset)
        }) else {
            continue;
        };
        if fingerprint(&entry.raw) != Some(record) {
            return Err(targets.stop(Reason::Mismatch, at));
        }
        match entry.state {
            State::Open => open = true,
            State::Committed => committed += 1,
            State::Aborted => {
                slots.push(slot);
                aborted.push(entry.raw.clone());
            }
        }
    }
    match outputs.first() {
        _ if open => Ok(Proof::Unresolved),
        _ if committed == 0 => Ok(Proof::Replay(aborted, slots)),
        _ if aborted.is_empty() => Ok(Proof::Committed),
        Some(&(at, _)) => Err(targets.stop(Reason::Mixed, at)),
        None => Err(OutcomeError::Closed),
    }
}

/// The result of one proof, before an abort takes its permit.
enum Proof {
    Committed,
    Replay(Vec<RawRecord>, Vec<usize>),
    Unresolved,
}

impl Prove for Broker {
    /// Answers from the log now, under one of the proof permits of the
    /// broker. A replay keeps its permit. A proof that finds an open
    /// transaction waits for the next change of a transaction state before
    /// it returns [`Outcome::Unresolved`], as a real proof waits for its
    /// reads.
    async fn prove(
        &self,
        targets: &Arc<Targets>,
        _wait: Duration,
    ) -> Result<Outcome, OutcomeError> {
        let permit = (self.log.permits.0.clone())
            .acquire_owned()
            .await
            .map_err(|_| OutcomeError::Closed)?;
        let mut changes = self.log.changes.subscribe();
        let proof = outcome(self, targets);
        let unresolved = matches!(proof, Ok(Proof::Unresolved));
        self.log.proofs.send_modify(|proofs| {
            proofs.total += 1;
            proofs.unresolved += usize::from(unresolved);
        });
        if unresolved {
            drop(permit);
            // The sender lives in the log, so the wait ends at a change.
            drop(changes.changed().await);
            return Ok(Outcome::Unresolved);
        }
        Ok(match proof? {
            Proof::Committed => Outcome::Committed,
            Proof::Replay(records, slots) => Outcome::Replay(Replay::new(records, slots, permit)),
            Proof::Unresolved => Outcome::Unresolved,
        })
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
