//! The independent oracle of the transactional-send fixtures.
//!
//! The oracle reads the handler calls that committed, in commit order. It
//! computes the committed state that a correct run leaves. It shares no code
//! with Prosody, so a fixture can compare a real run with it.

use serde_json::Value;
use std::collections::BTreeMap;

/// The committed value of each field. A cleared field is `None`.
pub(super) type State = BTreeMap<Field, Option<Value>>;

/// A committed field of the fixtures: the ledger value of a key, or one entry
/// of the index of a key.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Field {
    /// The ledger value of the key.
    Ledger(String),
    /// The index entry of the key, by entry name.
    Index(String, String),
}

/// One state change of a handler call, in call order.
#[derive(Clone, Debug)]
pub(super) enum Op {
    /// Sets the ledger value of the key.
    Ledger(Value),
    /// Sets one entry of the index of the key.
    Index(String, Value),
    /// Clears the whole index of the key. This is a section clear.
    ClearIndex,
}

/// One handler call for `key` that committed.
#[derive(Clone, Debug)]
pub(super) struct Call {
    pub(super) key: String,
    pub(super) ops: Vec<Op>,
}

/// The state that `calls` leave when they commit in this order. It holds
/// each field that a call touched.
pub(super) fn expect<'a>(calls: impl IntoIterator<Item = &'a Call>) -> State {
    let mut state = State::new();
    for Call { key, ops } in calls {
        for op in ops {
            match op {
                Op::Ledger(value) => {
                    state.insert(Field::Ledger(key.clone()), Some(value.clone()));
                }
                Op::Index(entry, value) => {
                    let field = Field::Index(key.clone(), entry.clone());
                    state.insert(field, Some(value.clone()));
                }
                Op::ClearIndex => {
                    for (field, value) in &mut state {
                        if matches!(field, Field::Index(owner, _) if owner == key) {
                            *value = None;
                        }
                    }
                }
            }
        }
    }
    state
}
