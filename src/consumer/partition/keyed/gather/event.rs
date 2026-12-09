//! The events of a partition as queue entries of a run.

use super::QueueEntry;
use crate::consumer::message::{UncommittedEvent, UncommittedMessage};
use crate::timers::store::TriggerStore;

/// Only a message can join a run. An excise or a timer ends the run before
/// it, so their order with the run's messages holds.
impl<T, P> QueueEntry for UncommittedEvent<T, P>
where
    T: TriggerStore,
{
    type Message = UncommittedMessage<P>;

    fn into_message(self) -> Result<UncommittedMessage<P>, Self> {
        match self {
            Self::Message(message) => Ok(message),
            other @ (Self::Excise(_) | Self::Timer(_)) => Err(other),
        }
    }

    fn requests_result(message: &UncommittedMessage<P>) -> bool {
        message.message().response_requested()
    }
}

impl<T: TriggerStore, P> From<UncommittedMessage<P>> for UncommittedEvent<T, P> {
    fn from(message: UncommittedMessage<P>) -> Self {
        Self::Message(message)
    }
}
