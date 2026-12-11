//! The events of a partition as queue entries of a run.

use super::QueueEntry;
use crate::consumer::message::{UncommittedEvent, UncommittedRecord};
use crate::timers::store::TriggerStore;

/// A message or an excise can join a run. A timer ends the run before it, so
/// its order with the run's records holds.
impl<T, P> QueueEntry for UncommittedEvent<T, P>
where
    T: TriggerStore,
{
    type Member = UncommittedRecord<P>;

    fn into_member(self) -> Result<UncommittedRecord<P>, Self> {
        match self {
            Self::Message(message) => Ok(UncommittedRecord::message(message)),
            Self::Excise(excise) => Ok(UncommittedRecord::excise(excise)),
            timer @ Self::Timer(_) => Err(timer),
        }
    }
}
