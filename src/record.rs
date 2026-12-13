//! The identity of each record that Prosody sends.
//!
//! A replay of an event sends each of its records again, in order. A consumer
//! must then skip all of the replayed records or none of them. When it skips
//! only the records with an event id, an earlier record can become the last
//! state of its key. So each record carries an identity in the
//! [`RECORD_ID_HEADER`] header, and a replay sends the same identity again.
//! The dedup filter of a consumer reads that header first.

use crate::state::TimerEventRef;
use crate::{Topic, UUID_STR_LEN};
use fixedstr::Flexstr;
use std::hash::Hasher;
use uuid::{Builder, Uuid};
use xxhash_rust::xxh3::Xxh3Default;

/// The header that holds the [`RecordId`] of a record.
pub(crate) const RECORD_ID_HEADER: &str = "record-id";

/// The identity of a record, as its `record-id` header holds it.
///
/// A record whose payload has an event id takes that event id. Every other
/// record takes the identity that its sender gives. A handler's context
/// derives that identity from the event that it handles, so a replay of the
/// event sends the same identities. A send outside a handler has no such
/// event, so its caller must give an identity that a retry of the send
/// repeats. Most identities are UUIDs, so the text stays inline.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RecordId(Flexstr<UUID_STR_LEN>);

impl RecordId {
    /// The identity of a record whose payload has `event_id`: the event id,
    /// else `otherwise`. Every send picks its identity here.
    pub(crate) fn of(event_id: Option<&str>, otherwise: Self) -> Self {
        event_id.map_or(otherwise, Self::from)
    }

    /// The identity of send number `sends`, from zero, of the event `source`
    /// to `topic` and `key`. A replay of the event makes the same sends in the
    /// same order, so it derives the same identities.
    pub(crate) fn derived(source: Uuid, topic: Topic, key: &str, sends: u32) -> Self {
        let mut hasher = Xxh3Default::new();
        hasher.write(source.as_bytes());
        hasher.write_u32(topic.len() as u32);
        hasher.write(topic.as_bytes());
        hasher.write_u32(key.len() as u32);
        hasher.write(key.as_bytes());
        hasher.write_u32(sends);
        Self::uuid(hasher.digest128())
    }

    /// The identity as text.
    #[must_use]
    pub fn as_str(&self) -> &str {
        self.0.as_str()
    }

    /// The identity whose text is the version 8 UUID of `hash`.
    fn uuid(hash: u128) -> Self {
        Self::from(Builder::from_custom_bytes(hash.to_le_bytes()).into_uuid())
    }
}

/// The source of the sends of a timer handler: a hash of the timer's segment,
/// key, type, time, and tag. A retry of the fire has the same timer, so it
/// derives the same source.
pub(crate) fn timer_source(segment: Uuid, key: &str, timer: TimerEventRef) -> Uuid {
    let mut hasher = Xxh3Default::new();
    hasher.write(segment.as_bytes());
    hasher.write_u32(key.len() as u32);
    hasher.write(key.as_bytes());
    hasher.write_i8(timer.timer_type.into());
    hasher.write_u32(timer.time.epoch_seconds());
    hasher.write_i32(timer.tag);
    Builder::from_custom_bytes(hasher.digest128().to_le_bytes()).into_uuid()
}

impl From<Uuid> for RecordId {
    /// An identity whose text is `id` in lower-case hyphenated form.
    fn from(id: Uuid) -> Self {
        Self(Flexstr::make(
            id.hyphenated().encode_lower(&mut Uuid::encode_buffer()),
        ))
    }
}

impl From<&str> for RecordId {
    /// An identity from its text: an event id, a header value, or a caller's
    /// identity.
    fn from(id: &str) -> Self {
        Self(Flexstr::make(id))
    }
}

#[cfg(test)]
mod tests {
    use super::{RECORD_ID_HEADER, RecordId, timer_source};
    use crate::Topic;
    use crate::state::TimerEventRef;
    use crate::timers::TimerType;
    use crate::timers::datetime::CompactDateTime;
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

        let timer = TimerEventRef {
            timer_type: TimerType::Application,
            time: CompactDateTime::from(1_700_000_000_u32),
            tag: -7,
        };
        assert_eq!(
            timer_source(source, "customer-7", timer).to_string(),
            "be78664c-e64b-874d-8f15-b41e0d98c345",
            "the timer source changed"
        );
    }
}
