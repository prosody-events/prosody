//! The identity of a record that Prosody sends from a handler.
//!
//! A replay of an event sends each of its records again, in order. A consumer
//! must then skip all of the replayed records or none of them. When it skips
//! only the records with an event id, an earlier record can become the last
//! state of its key. So each record that a handler sends carries an identity
//! in the [`RECORD_ID_HEADER`] header, and a replay sends the same identity
//! again. The dedup filter of a consumer reads that header first.

use crate::{Topic, UUID_STR_LEN};
use fixedstr::Flexstr;
use std::hash::Hasher;
use uuid::{Builder, Uuid};
use xxhash_rust::xxh3::Xxh3Default;

/// The header that holds the [`RecordId`] of a record.
pub(crate) const RECORD_ID_HEADER: &str = "record-id";

/// The identity of a record, as its [`RECORD_ID_HEADER`] holds it.
///
/// It is the payload's event id when the payload has one. Otherwise it is
/// [`derived`](Self::derived) from the event that sent the record. A replay of
/// that event derives the same identity for each record that it sends again.
/// Most identities are UUIDs, so the text stays inline.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct RecordId(Flexstr<UUID_STR_LEN>);

impl RecordId {
    /// The identity of the record that is send number `sends`, from zero, of
    /// the event `source` to `topic` and `key`. A replay of the event makes
    /// the same sends in the same order, so it derives the same identities.
    pub(crate) fn derived(source: Uuid, topic: Topic, key: &str, sends: u32) -> Self {
        let mut hasher = Xxh3Default::new();
        hasher.write(source.as_bytes());
        hasher.write_u32(topic.len() as u32);
        hasher.write(topic.as_bytes());
        hasher.write_u32(key.len() as u32);
        hasher.write(key.as_bytes());
        hasher.write_u32(sends);
        let id = Builder::from_custom_bytes(hasher.digest128().to_le_bytes()).into_uuid();
        Self(Flexstr::make(
            id.hyphenated().encode_lower(&mut Uuid::encode_buffer()),
        ))
    }

    /// The identity as text.
    pub(crate) fn as_str(&self) -> &str {
        self.0.as_str()
    }
}

impl From<&str> for RecordId {
    /// An identity from its text: an event id or a header value.
    fn from(id: &str) -> Self {
        Self(Flexstr::make(id))
    }
}

#[cfg(test)]
mod tests {
    use super::{RECORD_ID_HEADER, RecordId};
    use crate::Topic;
    use uuid::Uuid;

    /// The header name and the derived identity of a fixed send. A replay can
    /// run on a later release than the first attempt, so a change to either
    /// makes a consumer apply the replayed records again.
    #[test]
    fn a_derived_identity_is_frozen() {
        let source = Uuid::from_u128(0x0123_4567_89ab_cdef_0123_4567_89ab_cdef);
        let id = RecordId::derived(source, Topic::from("orders"), "customer-7", 2);
        assert_eq!(RECORD_ID_HEADER, "record-id", "the header name changed");
        assert_eq!(
            id.as_str(),
            "be71cf6b-f407-89cc-a198-1ea4de6627f4",
            "the derivation changed"
        );
    }
}
