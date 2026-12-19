//! The independent oracle of the transactional-send fixtures.
//!
//! The oracle reads the handler calls that committed, in commit order. It
//! computes the output records and the final committed state that a correct
//! run leaves. It shares no code with Prosody, so a fixture can compare a real
//! run with it.

use serde_json::Value;
use std::collections::BTreeMap;

/// A committed field of the fixtures: the ledger value of a key, or one entry
/// of the index of a key.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Field {
    /// The ledger value of the key.
    Ledger(String),
    /// The index entry of the key, by entry name.
    Index(String, String),
}

/// One change of a handler call, in call order.
#[derive(Clone, Debug)]
pub(super) enum Op {
    /// Sets the ledger value of the key.
    Ledger(Value),
    /// Sets one entry of the index of the key.
    Index(String, Value),
    /// Clears the whole index of the key. This is a section clear.
    ClearIndex,
    /// Sends one record with the key to the output topic. `None` is a
    /// tombstone.
    Send(Option<Value>),
}

/// One handler call for `key` that committed.
#[derive(Clone, Debug)]
pub(super) struct Call {
    pub(super) key: String,
    pub(super) ops: Vec<Op>,
}

/// What a correct run leaves.
#[derive(Debug, Default, PartialEq, Eq)]
pub(super) struct Outcome {
    /// The output records of each key, in send order.
    pub(super) outputs: BTreeMap<String, Vec<Option<Value>>>,
    /// The committed value of each field that a call touched. A cleared field
    /// is `None`.
    pub(super) state: BTreeMap<Field, Option<Value>>,
}

/// Computes the outcome of `calls`, which committed in this order.
pub(super) fn expect<'a>(calls: impl IntoIterator<Item = &'a Call>) -> Outcome {
    let mut outcome = Outcome::default();
    for Call { key, ops } in calls {
        for op in ops {
            match op {
                Op::Ledger(value) => {
                    let field = Field::Ledger(key.clone());
                    outcome.state.insert(field, Some(value.clone()));
                }
                Op::Index(entry, value) => {
                    let field = Field::Index(key.clone(), entry.clone());
                    outcome.state.insert(field, Some(value.clone()));
                }
                Op::ClearIndex => {
                    for (field, value) in &mut outcome.state {
                        if matches!(field, Field::Index(owner, _) if owner == key) {
                            *value = None;
                        }
                    }
                }
                Op::Send(payload) => {
                    let records = outcome.outputs.entry(key.clone()).or_default();
                    records.push(payload.clone());
                }
            }
        }
    }
    outcome
}
