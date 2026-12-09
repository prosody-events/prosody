//! How a key takes its next unit of work when it becomes free: one message,
//! or a run of the messages in its queue.

use std::collections::VecDeque;
use std::fmt::{self, Debug, Formatter};

use educe::Educe;
use smallvec::{SmallVec, smallvec};

use crate::consumer::Keyed;

/// How a free key takes its next unit of work.
pub(crate) trait Gather<M>: Copy {
    /// The unit that one dispatch processes. A message that found its key
    /// free is a unit of one.
    type Unit: From<M>;

    /// The unit of the queue head `head`, which may take entries from the
    /// front of the rest of the key's `queue`.
    fn gather(self, head: M, queue: &mut VecDeque<M>) -> Self::Unit;
}

/// One message for each attempt. It contains no run code.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Singles;

/// Up to `limit` queued messages of one key for each attempt.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Runs {
    limit: usize,
}

/// A queue entry that can join a run: a message of a key, as opposed to an
/// excise or a timer.
pub(crate) trait QueueEntry: Keyed<Key: PartialEq> + From<Self::Message> + Sized {
    /// The message of an entry that can join a run.
    type Message: Keyed<Key = Self::Key>;

    /// The message of this entry, or the entry when it cannot join a run.
    fn into_message(self) -> Result<Self::Message, Self>;

    /// Whether `message` requests a result.
    fn requests_result(message: &Self::Message) -> bool;
}

/// The unit of work of a key under [`Runs`].
#[derive(Educe)]
#[educe(Debug(bound(M: Debug, M::Key: Debug)))]
pub(crate) enum Unit<M: QueueEntry> {
    /// One entry, processed alone.
    One(M),
    /// Two or more messages of one key.
    Run(Run<M::Message>),
}

/// Two or more messages of one key, in offset order.
///
/// A run is a prefix of its key's queue. Every message has the exact key of
/// the head, not only its hash, and only the last message can request a
/// result. Only [`Runs::gather`] and [`Run::cut`] make a run, so every run
/// holds these rules.
pub(crate) struct Run<T> {
    messages: RunBuf<T>,
}

/// The buffer of the messages of a run. It holds 16 messages inline, the run
/// length that the configuration guide recommends.
pub(crate) type RunBuf<T> = SmallVec<[T; 16]>;

/// The messages of a run after a cut: one message, or a run.
pub(crate) enum Rest<T> {
    /// One message, processed alone.
    One(T),
    /// Two or more messages.
    Run(Run<T>),
}

impl<M> Gather<M> for Singles {
    type Unit = M;

    fn gather(self, head: M, _queue: &mut VecDeque<M>) -> M {
        head
    }
}

impl Runs {
    /// The run strategy for `max_run_length`, or `None` at 1, where the
    /// partition dispatches singles. The configuration's range rule admits 1
    /// to 128, and it runs before this constructor.
    pub(crate) fn new(max_run_length: usize) -> Option<Self> {
        (max_run_length > 1).then_some(Self {
            limit: max_run_length,
        })
    }
}

impl<M: QueueEntry> Gather<M> for Runs {
    type Unit = Unit<M>;

    fn gather(self, head: M, queue: &mut VecDeque<M>) -> Unit<M> {
        let head = match head.into_message() {
            Ok(head) if !M::requests_result(&head) => head,
            Ok(head) => return Unit::One(head.into()),
            Err(head) => return Unit::One(head),
        };
        let Some(second) = next::<M>(queue, &head) else {
            return Unit::One(head.into());
        };
        let mut messages: RunBuf<_> = smallvec![head, second];
        while messages.len() < self.limit
            && !messages.last().is_some_and(M::requests_result)
            && let Some(message) = next::<M>(queue, &messages[0])
        {
            messages.push(message);
        }
        Unit::Run(Run { messages })
    }
}

impl<M: QueueEntry> From<M> for Unit<M> {
    fn from(message: M) -> Self {
        Self::One(message)
    }
}

impl<T> Run<T> {
    /// The messages, in offset order.
    pub(crate) fn messages(&self) -> &[T] {
        &self.messages
    }

    /// The messages, in offset order.
    pub(crate) fn into_messages(self) -> RunBuf<T> {
        self.messages
    }

    /// Splits the run after its first `count` messages: those messages, and
    /// the rest, if any. A suffix of a run is a run of the same key, so the
    /// rest keeps every rule of a run.
    pub(crate) fn cut(mut self, count: usize) -> (RunBuf<T>, Option<Rest<T>>) {
        let count = count.min(self.messages.len());
        let mut rest: RunBuf<T> = self.messages.drain(count..).collect();
        let rest = match rest.len() {
            0 => None,
            1 => rest.pop().map(Rest::One),
            _ => Some(Rest::Run(Self { messages: rest })),
        };
        (self.messages, rest)
    }
}

impl<T> Rest<T> {
    /// The messages, in offset order.
    pub(crate) fn into_messages(self) -> RunBuf<T> {
        match self {
            Self::One(message) => smallvec![message],
            Self::Run(run) => run.messages,
        }
    }
}

/// Logs the length and the key, never a payload.
impl<T: Keyed<Key: Debug>> Debug for Run<T> {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.debug_struct("Run")
            .field("len", &self.messages.len())
            .field("key", &self.messages.first().map(Keyed::key))
            .finish()
    }
}

/// Takes the queue front when it is a message with the exact key of `head`.
/// Any other entry stays at the front.
fn next<M: QueueEntry>(queue: &mut VecDeque<M>, head: &M::Message) -> Option<M::Message> {
    let entry = match queue.pop_front()?.into_message() {
        Ok(message) if message.key() == head.key() => return Some(message),
        Ok(message) => message.into(),
        Err(entry) => entry,
    };
    queue.push_front(entry);
    None
}

mod event;
#[cfg(test)]
mod tests;
