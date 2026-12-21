//! The sends of the running handler call: the position of each send, and the
//! records and bytes that the call holds.

use crate::Topic;
use crate::batch::BatchAccessError;
use crate::record::Sender;
use ahash::{HashMap, RandomState};
use smallvec::SmallVec;
use std::hash::Hasher;
use tracing::error;
use uuid::Uuid;
use xxhash_rust::xxh3::Xxh3Default;

/// The most distinct hashes of a topic and key that a call counts in a list.
/// A call with more moves its counts into an index.
const LISTED: usize = 64;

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

/// A handler call over its limit: the records and bytes that it needs, and
/// the limit of its call.
///
/// The type is `pub` only because the `pub` error
/// [`BatchAccessError`](crate::batch::BatchAccessError) holds it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Excess {
    /// The records and bytes of the call with the record that broke the limit.
    pub(crate) needed: Weight,
    /// The limit of the call.
    pub(crate) limit: Weight,
}

/// The sends of the running handler call, which give the positions of its
/// records. One call handles one event, so a retry or a split counts its
/// sends from zero. An identical record at the same position then repeats its
/// derived identity.
///
/// A call of a partition that sends transactionally also counts what it
/// holds, across its commits. **Invariant:** `held` never exceeds the limit
/// of its call. The first record over the limit refuses the call, and the
/// call then holds no more records.
#[derive(Default)]
pub(super) struct CallSends {
    /// The send source of the call's event. See
    /// [`MarkerIdentity::send_source`](crate::state::session::sealed::MarkerIdentity::send_source).
    source: Uuid,
    pub(super) counts: Counts,
    /// The records and bytes that the call held, also the ones that a commit
    /// of the call flushed.
    pub(super) held: Weight,
    /// The excess of the call, after a record broke the limit of the call.
    pub(super) refused: Option<Excess>,
}

/// The count of records for each hash of a topic and key in one call. Two
/// keys whose hashes match share a count. Their positions still repeat on a
/// retry, and their identities still differ, because each identity hashes
/// its topic and key.
///
/// A call sends to few keys, so a scan of a short list finds most counts. A
/// call with more than [`LISTED`] keys moves the list into an index, so each
/// send costs the same time. The index lives only as long as its call.
pub(super) enum Counts {
    Listed(SmallVec<[(u64, u32); 1]>),
    Indexed(HashMap<u64, u32>),
}

impl Weight {
    /// This weight with one more record of `bytes`, or `None` on overflow.
    fn add(self, bytes: usize) -> Option<Self> {
        Some(Self {
            records: self.records.checked_add(1)?,
            bytes: self.bytes.checked_add(bytes)?,
        })
    }

    /// Whether both counts are at most those of `limit`.
    pub(crate) fn fits(self, limit: Self) -> bool {
        self.records <= limit.records && self.bytes <= limit.bytes
    }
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

    /// Counts one more record of `bytes` against `limit`.
    ///
    /// # Errors
    ///
    /// Returns the [`Excess`] of the call, and counts nothing, when the call
    /// is refused or the record does not fit. The call is then refused.
    pub(super) fn admit(&mut self, bytes: usize, limit: Weight) -> Result<(), Excess> {
        if let Some(excess) = self.refused {
            return Err(excess);
        }
        let held = self.held.add(bytes);
        if let Some(held) = held.filter(|held| held.fits(limit)) {
            self.held = held;
            return Ok(());
        }

        let needed = held.unwrap_or(Weight {
            records: usize::MAX,
            bytes: usize::MAX,
        });
        let excess = Excess { needed, limit };
        error!(
            error = %BatchAccessError::CallLimit(excess),
            "Prosody refuses the sends of a transactional handler call over its limit. The \
             attempt fails and retries with backoff, and the key processes no later event \
             until the call fits."
        );
        self.refused = Some(excess);
        Err(excess)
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
