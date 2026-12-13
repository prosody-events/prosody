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
/// A record whose payload has an event id takes that event id. A handler's
/// context derives the identity of every other record from the event that it
/// handles, so a replay of the event sends the same identities. A direct send
/// has no such event, so it takes a [`Self::fresh`] identity. Most identities
/// are UUIDs, so the text stays inline.
///
/// A consumer skips each replayed record whose identity it recorded. The skip
/// is correct only when the delivered records of a failed flush are a prefix
/// of its records. A record that expires in the producer queue during a long
/// broker stall can leave a consumer on an older record.
///
/// The type is `pub` only because the `pub` trait [`Outbox`] names it. This
/// module is private, so the type is not part of the public API.
///
/// [`Outbox`]: crate::batch::Outbox
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RecordId(Flexstr<UUID_STR_LEN>);

impl RecordId {
    /// The identity of a record whose payload has `event_id`: the event id,
    /// else `otherwise`. Every send picks its identity here.
    pub(crate) fn of(event_id: Option<&str>, otherwise: Self) -> Self {
        event_id.map_or(otherwise, Self::from)
    }

    /// The identity of the record that `sender` sends for the event `source`
    /// to `topic` and `key`. A replay of the event makes the same sends in the
    /// same order, so it derives the same identities.
    pub(crate) fn derived(source: Uuid, sender: Sender, topic: Topic, key: &str) -> Self {
        let mut hasher = Xxh3Default::new();
        hasher.write(source.as_bytes());
        match sender {
            Sender::Handler(sends) => {
                hasher.write_u8(0);
                hasher.write_u32(sends);
            }
            Sender::FailureTopic => hasher.write_u8(1),
        }
        hasher.write_u32(topic.len() as u32);
        hasher.write(topic.as_bytes());
        hasher.write_u32(key.len() as u32);
        hasher.write(key.as_bytes());
        Self::uuid(hasher.digest128())
    }

    /// A new random identity for one direct send. The producer writes it into
    /// the record once, before its first attempt, so each retry of that send
    /// keeps it.
    pub(crate) fn fresh() -> Self {
        Self::from(Uuid::new_v4())
    }

    /// The identity as text.
    #[must_use]
    pub(crate) fn as_str(&self) -> &str {
        self.0.as_str()
    }

    /// The identity whose text is the version 8 UUID of `hash`.
    fn uuid(hash: u128) -> Self {
        Self::from(Builder::from_custom_bytes(hash.to_le_bytes()).into_uuid())
    }
}

/// The part of Prosody that sends a record for an event. Each part derives
/// its identities in its own domain, so no two parts share an identity.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Sender {
    /// Send number `n`, from zero, of the handler to one topic and key.
    Handler(u32),
    /// The failure topic, which sends one record for a failed event.
    FailureTopic,
}

/// The source of the sends of a timer handler: a hash of the timer's segment,
/// key, type, time, and tag. A retry of the fire has the same timer, so it
/// derives the same source. A deferred retry runs the stored timer, which
/// keeps the tag of the first fire.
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
    /// An identity from its text: an event id or a header value.
    fn from(id: &str) -> Self {
        Self(Flexstr::make(id))
    }
}

#[cfg(test)]
mod tests {
    use super::{RECORD_ID_HEADER, RecordId, Sender, timer_source};
    use crate::state::TimerEventRef;
    use crate::timers::TimerType;
    use crate::timers::datetime::CompactDateTime;
    use crate::{Key, Topic};
    use quickcheck_macros::quickcheck;
    use uuid::Uuid;

    /// The failure topic derives its identity in its own domain. So its
    /// record never takes the identity of a handler send to the same topic
    /// and key, whatever the send number.
    #[quickcheck]
    fn a_failure_record_never_takes_a_handler_identity(
        source: u128,
        topic: String,
        key: String,
        sends: u32,
    ) -> bool {
        let (source, topic) = (Uuid::from_u128(source), Topic::from(topic.into_boxed_str()));
        let key: Key = key.into();
        let failure = RecordId::derived(source, Sender::FailureTopic, topic, &key);
        [0, sends]
            .into_iter()
            .all(|sends| RecordId::derived(source, Sender::Handler(sends), topic, &key) != failure)
    }

    /// The header name and the derived identity of a fixed send. A replay can
    /// run on a later release than the first attempt, so a change to either
    /// makes a consumer apply the replayed records again.
    #[test]
    fn a_derived_identity_is_frozen() {
        let source = Uuid::from_u128(0x0123_4567_89ab_cdef_0123_4567_89ab_cdef);
        let id = RecordId::derived(
            source,
            Sender::Handler(2),
            Topic::from("orders"),
            "customer-7",
        );
        assert_eq!(RECORD_ID_HEADER, "record-id", "the header name changed");
        assert_eq!(
            id.as_str(),
            "8b633305-ea3b-816a-9718-5571f014ef3e",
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
