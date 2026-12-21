//! The sends of the running handler call: the position of each send, and the
//! records and bytes that the call holds.

use super::Record;
use super::admission::{CallLimitError, check_call};
use crate::Topic;
use crate::error::{RetryAlert, log_at};
use crate::record::Sender;
use ahash::{HashMap, RandomState};
use smallvec::SmallVec;
use std::hash::Hasher;
use uuid::Uuid;
use xxhash_rust::xxh3::Xxh3Default;

/// The most distinct hashes of a topic and key that a call counts in a list.
/// A call with more moves its counts into an index.
const LISTED: usize = 64;

/// The distinct hashes that a call counts without a heap allocation. Most
/// calls send to a few keys.
const INLINE: usize = 8;

/// The one alert of a refused call. The limit is a setting of the process,
/// so the first refusal of the process logs at error, and later ones at warn.
static ALERT: RetryAlert = RetryAlert::new();

/// A count of records and of their bytes. The bytes of a record are those of
/// [`Outbox::bytes`](super::Outbox::bytes).
///
/// The type is `pub` only because the `pub` trait
/// [`Transactional`](crate::coordinator::Transactional) names it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Weight {
    /// The count of records.
    pub(crate) records: usize,
    /// The count of bytes.
    pub(crate) bytes: usize,
}

/// The sends of the running handler call, which give the positions of its
/// records. One call handles one event, so a retry or a split counts its
/// sends from zero. An identical record at the same position then repeats its
/// derived identity.
///
/// A call of a partition that sends transactionally also counts what it
/// holds, also the records that a whole commit of the call published. The
/// limit applies to the call, not to each transaction. The first record
/// that the count of [`Held`] refuses refuses the call, and the call then
/// holds no more records.
#[derive(Default)]
pub(super) struct CallSends {
    /// The send source of the call's event. See
    /// [`MarkerIdentity::send_source`](crate::state::session::sealed::MarkerIdentity::send_source).
    source: Uuid,
    pub(super) counts: Counts,
    /// The records, bytes and topics that the call holds, also the
    /// published ones.
    pub(super) held: Held,
    /// The limit that a record of the call broke.
    pub(super) refused: Option<CallLimitError>,
}

/// The records and bytes of some held sends, and their distinct topics. The
/// call counts its sends with it, and the held work counts the sends of the
/// open transaction with it. **Invariant:** the count always passes
/// [`check_call`] for the limit that [`Self::add`] took.
#[derive(Default)]
pub(super) struct Held {
    pub(super) weight: Weight,
    topics: SmallVec<[Topic; 4]>,
}

/// A count of [`Held`] at an earlier point, which [`Held::restore`] returns
/// to. A count only adds topics, so the count of topics marks them.
#[derive(Clone, Copy, Default)]
pub(super) struct Mark {
    weight: Weight,
    topics: usize,
}

/// The count of records for each hash of a topic and key in one call. Two
/// keys whose hashes match share a count. Their positions still repeat on a
/// retry, and their identities still differ, because each identity hashes
/// its topic and key.
///
/// A call sends to few keys, so a scan of a short list finds most counts. A
/// call with more than [`LISTED`] keys moves the list into an index, so each
/// send costs the same time. The index lives only as long as its call. Its
/// first insert allocates it, and it grows as a hash map grows.
pub(super) enum Counts {
    Listed(SmallVec<[(u64, u32); INLINE]>),
    Indexed(HashMap<u64, u32>),
}

impl CallSends {
    /// The sends of a new call of the event `source`.
    pub(super) fn new(source: Uuid) -> Self {
        Self {
            source,
            ..Self::default()
        }
    }

    /// The [`Sender`] of the next send of the call to `topic` and `key`.
    pub(super) fn sender(&mut self, topic: Topic, key: &str) -> Sender {
        let mut hasher = Xxh3Default::new();
        for part in [topic.as_bytes(), key.as_bytes()] {
            hasher.write_u32(part.len() as u32);
            hasher.write(part);
        }
        Sender::Handler {
            source: self.source,
            sends: self.counts.count(hasher.finish()),
        }
    }

    /// Counts one more record, `record` of `bytes`, against `limit`.
    ///
    /// # Errors
    ///
    /// The limit that the call broke, with this record or an earlier one.
    /// The call then counts nothing more.
    pub(super) fn admit(
        &mut self,
        record: &Record,
        bytes: usize,
        limit: Weight,
    ) -> Result<(), CallLimitError> {
        if let Some(error) = self.refused {
            return Err(error);
        }
        if let Err(error) = self.held.add(record.topic, bytes, limit) {
            log_at!(
                ALERT.once(),
                topic = %record.topic,
                key = %record.key,
                error = %error,
                "A handler call exceeded a transactional limit. Prosody retries the event until \
                 the call fits."
            );
            self.refused = Some(error);
            return Err(error);
        }
        Ok(())
    }

    /// Counts no held record.
    pub(super) fn clear(&mut self) {
        self.held.restore(Mark::default());
    }
}

impl Held {
    /// Counts one more record, to `topic` and of `bytes`, when the count
    /// with it fits `limit`.
    ///
    /// # Errors
    ///
    /// The limit that the count with the record breaks. The count does not
    /// change.
    pub(super) fn add(
        &mut self,
        topic: Topic,
        bytes: usize,
        limit: Weight,
    ) -> Result<(), CallLimitError> {
        let weight = Weight {
            records: self.weight.records.saturating_add(1),
            bytes: self.weight.bytes.saturating_add(bytes),
        };
        let new = !self.topics.contains(&topic);
        let destinations = self.topics.len() + usize::from(new);
        check_call(limit, weight.records, weight.bytes, destinations)?;

        self.weight = weight;
        if new {
            self.topics.push(topic);
        }
        Ok(())
    }

    /// The count now.
    pub(super) fn mark(&self) -> Mark {
        Mark {
            weight: self.weight,
            topics: self.topics.len(),
        }
    }

    /// Returns to the count of `mark`, which this count made.
    pub(super) fn restore(&mut self, mark: Mark) {
        self.weight = mark.weight;
        self.topics.truncate(mark.topics);
    }
}

impl Counts {
    /// Counts a send to the topic and key of `hash`. Returns the count of
    /// earlier sends of the call to them.
    fn count(&mut self, hash: u64) -> u32 {
        let sends = match self {
            Self::Indexed(index) => index.entry(hash).or_default(),
            Self::Listed(list) => match list.iter().position(|(held, _)| *held == hash) {
                Some(at) => &mut list[at].1,
                None if list.len() < LISTED => {
                    let at = list.len();
                    list.push((hash, 0));
                    &mut list[at].1
                }
                None => {
                    let mut index =
                        HashMap::with_capacity_and_hasher(2 * LISTED, RandomState::new());
                    index.extend(list.drain(..));
                    *self = Self::Indexed(index);
                    return self.count(hash);
                }
            },
        };
        *sends += 1;
        *sends - 1
    }
}

impl Default for Counts {
    fn default() -> Self {
        Self::Listed(SmallVec::new())
    }
}
