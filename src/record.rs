//! The identity of each record that Prosody sends.
//!
//! A replay of an event sends its records again. A consumer must then skip
//! each replayed record that it applied, and apply each other record. When it
//! skips only the records with an event id, an earlier record can become the
//! last state of its key. So each record carries an identity in the
//! [`RECORD_ID_HEADER`] header, and a replay of an identical record sends the
//! same identity again. The dedup filter of a consumer reads that header
//! first.

use crate::codec::Codec;
use crate::state::TimerEventRef;
use crate::{EventIdentity, Topic, UUID_STR_LEN};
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
/// handles, the position of the record, and the content of the record. The
/// position is the topic, the key, and the count of earlier sends of the
/// event to them. A direct send has no such event, so it takes a
/// [`Self::fresh`] identity. Most identities are UUIDs, so the text stays
/// inline.
///
/// A consumer skips each record whose identity it recorded. So when a retry
/// sends an identical record at the same position, the consumer skips it. It
/// applies a changed or moved record, possibly twice, and loses none. A record
/// with an event id is the same event at any position, so the consumer
/// applies it once, also when a retry moves it.
///
/// The skip is correct only when the delivered records of a failed flush are
/// a prefix of its records. A producer with no send timeout, as in pipeline
/// mode, never expires a record, so this holds. With a send timeout, a record
/// that expires in the producer queue during a long broker stall can leave a
/// consumer on an older record.
///
/// The type is `pub` only because the `pub` trait [`Outbox`] names it. This
/// module is private, so the type is not part of the public API.
///
/// [`Outbox`]: crate::batch::Outbox
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RecordId(Flexstr<UUID_STR_LEN>);

impl RecordId {
    /// Serializes `payload` into `buffer` with codec `C`, and returns the
    /// identity of its record. A payload with an event id takes the event id.
    /// Any other record takes `otherwise` of its serialized bytes. Every send
    /// of a payload picks its identity here.
    ///
    /// # Errors
    ///
    /// Returns the codec's error when the payload does not serialize.
    pub(crate) fn of<C>(
        payload: C::Payload,
        buffer: &mut Vec<u8>,
        otherwise: impl FnOnce(&[u8]) -> Self,
    ) -> Result<Self, C::Error>
    where
        C: Codec,
        C::Payload: EventIdentity,
    {
        let event_id = payload.event_id().map(Self::from);
        C::with_cached_local(|codec| codec.serialize(payload, buffer))?;
        Ok(event_id.unwrap_or_else(|| otherwise(buffer)))
    }

    /// The identity of the record that `sender` sends to `topic` and `key`,
    /// with the serialized payload `content`, or `None` for an excise.
    pub(crate) fn derived(sender: Sender, topic: Topic, key: &str, content: Option<&[u8]>) -> Self {
        let mut hasher = Xxh3Default::new();
        match sender {
            Sender::Handler { source, sends } => {
                hasher.write(source.as_bytes());
                hasher.write_u8(0);
                hasher.write_u32(sends);
            }
            Sender::FailureTopic { source } => {
                hasher.write(source.as_bytes());
                hasher.write_u8(1);
            }
        }
        hasher.write_u32(topic.len() as u32);
        hasher.write(topic.as_bytes());
        hasher.write_u32(key.len() as u32);
        hasher.write(key.as_bytes());
        match content {
            Some(payload) => {
                hasher.write_u8(1);
                hasher.write_u64(payload.len() as u64);
                hasher.write(payload);
            }
            None => hasher.write_u8(0),
        }
        Self::from(v8(hasher.digest128()))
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
}

/// The part of Prosody that sends a derived record, with the send source of
/// its event. See
/// [`MarkerIdentity::send_source`](crate::state::session::sealed::MarkerIdentity::send_source).
/// Each part derives its identities in its own domain, so no two parts share
/// an identity.
///
/// The type is `pub` only because the `pub` trait [`Outbox`] names it.
///
/// [`Outbox`]: crate::batch::Outbox
#[derive(Clone, Copy, Debug)]
pub enum Sender {
    /// Send number `sends`, from zero, of the handler of the event `source`
    /// to one topic and key.
    Handler { source: Uuid, sends: u32 },
    /// The failure topic, which sends one record for the failed event
    /// `source`.
    FailureTopic { source: Uuid },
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
    v8(hasher.digest128())
}

/// The version 8 UUID of `hash`. Every derived identity takes this step, so
/// the identities of a replay match those of its first attempt.
fn v8(hash: u128) -> Uuid {
    Builder::from_custom_bytes(hash.to_le_bytes()).into_uuid()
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
    /// and key with the same content, whatever the send number.
    #[quickcheck]
    fn a_failure_record_never_takes_a_handler_identity(
        source: u128,
        topic: String,
        key: String,
        sends: u32,
        content: Option<Vec<u8>>,
    ) -> bool {
        let (source, topic) = (Uuid::from_u128(source), Topic::from(topic.into_boxed_str()));
        let (key, content): (Key, _) = (key.into(), content.map(Vec::into_boxed_slice));
        let content = content.as_deref();
        let id = |sender| RecordId::derived(sender, topic, &key, content);
        let failure = id(Sender::FailureTopic { source });
        [0, sends]
            .into_iter()
            .all(|sends| id(Sender::Handler { source, sends }) != failure)
    }

    /// The header name and the derived identities of a fixed send and a
    /// fixed excise. A replay can run on a later release than the first
    /// attempt, so a change to any of them makes a consumer apply the
    /// replayed records again.
    #[test]
    fn a_derived_identity_is_frozen() {
        let source = Uuid::from_u128(0x0123_4567_89ab_cdef_0123_4567_89ab_cdef);
        let sender = Sender::Handler { source, sends: 2 };
        let id = |content| RecordId::derived(sender, Topic::from("orders"), "customer-7", content);
        assert_eq!(RECORD_ID_HEADER, "record-id", "the header name changed");
        assert_eq!(
            id(Some(br#"{"n":1}"#)).as_str(),
            "0a04d4af-f70e-89ee-9d38-f82a2e1d9001",
            "the derivation of a send changed"
        );
        assert_eq!(
            id(None).as_str(),
            "4a229e96-70ce-8a91-a44b-619a7365c4a2",
            "the derivation of an excise changed"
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
