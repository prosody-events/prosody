//! How a key takes its next unit of work when it becomes free: one message,
//! or a run of the messages in its queue.

use std::collections::VecDeque;
use std::fmt::{self, Debug, Formatter};
use std::{slice, vec};

use crate::consumer::Keyed;
use educe::Educe;
use tracing::info;

/// How a free key takes its next unit of work.
pub(crate) trait Gather<M>: Copy {
    /// The unit that one dispatch processes.
    type Unit;

    /// The unit of a message that found its key free.
    fn single(self, message: M) -> Self::Unit;

    /// The unit of the queue head `head`, which may take entries from the
    /// front of the rest of the key's `queue`.
    fn gather(self, head: M, queue: &mut VecDeque<M>) -> Self::Unit;
}

/// One message for each attempt. It contains no run code.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct Singles;

/// Up to `limit` queued messages of one key for each attempt.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Runs {
    limit: usize,
}

/// A queue entry that can join a run: a message of a key, as opposed to an
/// excise or a timer.
pub(crate) trait Member: Keyed<Key: PartialEq> + From<Self::Message> + Sized {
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
pub(crate) enum Unit<M: Member> {
    /// One entry, processed alone.
    One(M),
    /// Two or more messages of one key.
    Run(Run<M::Message>),
}

/// Two or more messages of one key, in offset order.
///
/// A run is a prefix of its key's queue. Every message has the exact key of
/// the head, not only its hash, and only the last message can request a
/// result. Only [`Runs::gather`] and [`Run::rest`] make a run, so every run
/// holds these rules.
pub(crate) struct Run<T> {
    messages: Vec<T>,
}

/// The messages of a run after a cut: one message, or a run.
#[derive(Educe)]
#[educe(Debug(bound(T: Debug + Keyed<Key: Debug>)))]
pub(crate) enum Rest<T> {
    /// One message, processed alone.
    One(T),
    /// Two or more messages.
    Run(Run<T>),
}

impl<M> Gather<M> for Singles {
    type Unit = M;

    fn single(self, message: M) -> M {
        message
    }

    fn gather(self, head: M, _queue: &mut VecDeque<M>) -> M {
        head
    }
}

impl Runs {
    /// The run strategy for `max_run_length`, or `None` at 1, where the
    /// consumer dispatches singles. The configuration's range rule admits 1 to
    /// 128, and it runs before this constructor.
    pub(crate) fn new(max_run_length: usize) -> Option<Self> {
        if max_run_length <= 1 {
            return None;
        }
        info!(
            max_run_length,
            "Prosody processes up to max_run_length queued messages of one key in one attempt"
        );
        Some(Self {
            limit: max_run_length,
        })
    }
}

impl<M: Member> Gather<M> for Runs {
    type Unit = Unit<M>;

    fn single(self, message: M) -> Unit<M> {
        Unit::One(message)
    }

    fn gather(self, head: M, queue: &mut VecDeque<M>) -> Unit<M> {
        let head = match head.into_message() {
            Ok(head) if !M::requests_result(&head) => head,
            Ok(head) => return Unit::One(head.into()),
            Err(head) => return Unit::One(head),
        };
        let Some(second) = next::<M>(queue, &head) else {
            return Unit::One(head.into());
        };
        let mut messages = Vec::with_capacity(self.limit.min(queue.len() + 2));
        messages.extend([head, second]);
        while messages.len() < self.limit
            && messages
                .last()
                .is_some_and(|last| !M::requests_result(last))
            && let Some(message) = next::<M>(queue, &messages[0])
        {
            messages.push(message);
        }
        Unit::Run(Run { messages })
    }
}

/// The run strategy that a consumer with `max_run_length` 1 also takes. `None`
/// makes every unit a unit of one.
impl<M: Member> Gather<M> for Option<Runs> {
    type Unit = Unit<M>;

    fn single(self, message: M) -> Unit<M> {
        Unit::One(message)
    }

    fn gather(self, head: M, queue: &mut VecDeque<M>) -> Unit<M> {
        match self {
            Some(runs) => runs.gather(head, queue),
            None => Unit::One(head),
        }
    }
}

impl<T> Run<T> {
    /// The messages, in offset order.
    pub(crate) fn iter(&self) -> slice::Iter<'_, T> {
        self.messages.iter()
    }

    /// The messages, in offset order.
    pub(crate) fn into_messages(self) -> Vec<T> {
        self.messages
    }

    /// The messages that a cut left: a suffix of a run, so a prefix of the
    /// key's queue too.
    pub(crate) fn rest(mut rest: Vec<T>) -> Option<Rest<T>> {
        match rest.len() {
            0 => None,
            1 => rest.pop().map(Rest::One),
            _ => Some(Rest::Run(Run { messages: rest })),
        }
    }
}

impl<T> IntoIterator for Run<T> {
    type IntoIter = vec::IntoIter<T>;
    type Item = T;

    fn into_iter(self) -> Self::IntoIter {
        self.messages.into_iter()
    }
}

impl<'a, T> IntoIterator for &'a Run<T> {
    type IntoIter = slice::Iter<'a, T>;
    type Item = &'a T;

    fn into_iter(self) -> Self::IntoIter {
        self.iter()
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
fn next<M: Member>(queue: &mut VecDeque<M>, head: &M::Message) -> Option<M::Message> {
    let front = queue.pop_front()?;
    match front.into_message() {
        Ok(message) if message.key() == head.key() => Some(message),
        Ok(message) => {
            queue.push_front(message.into());
            None
        }
        Err(entry) => {
            queue.push_front(entry);
            None
        }
    }
}

mod event;
#[cfg(test)]
mod tests;
