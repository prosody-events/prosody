//! The path of a merger attempt through the leaf handler. The leaf gets the
//! demand of the attempt, as in production, and a record of its kind.

use super::script::{Attempt, Kind};
use super::subject::Subject;
use super::{FAILED, Outcome};
use crate::batch::Tables;
use crate::batch::tests::probe::{HANDLER, ProbeError};
use crate::consumer::DemandType;
use crate::consumer::event_context::EventContext;
use crate::consumer::message::{ConsumerMessage, ConsumerRecord};
use crate::consumer::middleware::FallibleHandler;
use crate::consumer::middleware::providers::LeafHandler;
use crate::consumer::middleware::run::RunSource;
use crate::timers::datetime::CompactDateTime;
use crate::timers::{TimerType, Trigger};
use crate::{Key, Offset, Topic};
use color_eyre::eyre::Result;
use serde_json::Value;
use std::future::ready;
use std::marker::PhantomData;
use tokio::time::sleep;
use uuid::Uuid;

/// The leaf handler of one attempt over the tables `T`.
pub(super) type Leaf<S, T> = LeafHandler<Scripted<S>, T, ()>;

/// The user's handler of one attempt: it waits the attempt's work, holds the
/// attempt's record in each used definition, and fails as the script says.
/// Its record's offset is the index of the call.
pub(super) struct Scripted<S: Subject> {
    id: usize,
    attempt: Attempt,
    handles: S::Handles,
    subject: PhantomData<fn() -> S>,
}

/// The records of one run, in call order. Each call has the demand of the
/// attempt. The dedup ids are the call indexes.
pub(super) struct Records {
    key: Key,
    /// The record of each call.
    calls: Vec<ConsumerRecord<Value>>,
    demand: DemandType,
    given: usize,
}

impl<S: Subject> Scripted<S> {
    /// The handler of attempt `id`, which holds its records in `handles`.
    pub(super) fn new(id: usize, attempt: Attempt, handles: S::Handles) -> Self {
        Self {
            id,
            attempt,
            handles,
            subject: PhantomData,
        }
    }

    /// Call `offset` of the attempt.
    async fn call<C: EventContext>(&self, context: C, offset: Offset) -> Result<(), ProbeError> {
        let attempt = self.attempt;
        HANDLER
            .scope((), async move {
                sleep(attempt.work).await;
                for def in (0..2).filter(|&def| attempt.uses[def]) {
                    S::hold(&context, &self.handles, def, self.id, attempt.poison[def]).await?;
                }
                let last = usize::try_from(offset).is_ok_and(|index| index + 1 == attempt.calls);
                if attempt.fails && last {
                    Err(FAILED)
                } else {
                    Ok(())
                }
            })
            .await
    }
}

impl<S: Subject> FallibleHandler for Scripted<S> {
    type Error = ProbeError;
    type Output = ();
    type Payload = Value;

    async fn on_message<C>(
        &self,
        context: C,
        message: ConsumerMessage<Value>,
        _demand_type: DemandType,
    ) -> Result<(), ProbeError>
    where
        C: EventContext<Payload = Value>,
    {
        self.call(context, message.offset()).await
    }

    async fn on_excise<C>(
        &self,
        context: C,
        message: ConsumerMessage<()>,
        _demand_type: DemandType,
    ) -> Result<(), ProbeError>
    where
        C: EventContext<Payload = Value>,
    {
        self.call(context, message.offset()).await
    }

    async fn on_timer<C>(
        &self,
        context: C,
        _trigger: Trigger,
        _demand_type: DemandType,
    ) -> Result<(), ProbeError>
    where
        C: EventContext<Payload = Value>,
    {
        self.call(context, 0).await
    }

    async fn shutdown(self) {}
}

impl Records {
    /// The records of the calls of `attempt`.
    pub(super) fn new(attempt: &Attempt) -> Result<Self> {
        let key = Key::from("merge");
        let calls = (0..attempt.calls)
            .map(|index| record(attempt.kind, &key, Offset::try_from(index)?))
            .collect::<Result<_>>()?;
        Ok(Self {
            key,
            calls,
            demand: attempt.demand(),
            given: 1,
        })
    }
}

impl RunSource for Records {
    type Payload = Value;

    fn key(&self) -> &Key {
        &self.key
    }

    fn limit(&self) -> usize {
        self.calls.len()
    }

    fn demand(&self, _call: usize) -> DemandType {
        self.demand
    }

    fn offset(&self, call: usize) -> Offset {
        Offset::try_from(call).unwrap_or(Offset::MAX)
    }

    fn known_ids(&self) -> impl Iterator<Item = Uuid> + Send + '_ {
        (1..self.calls.len()).map(id)
    }

    fn draining(&self) -> bool {
        false
    }

    fn head(&self) -> (ConsumerRecord<Value>, Uuid) {
        (self.calls[0].clone(), id(0))
    }

    fn next(&mut self) -> impl Future<Output = Option<(ConsumerRecord<Value>, Uuid)>> + Send {
        let index = self.given;
        let next = self.calls.get(index).cloned().map(|record| {
            self.given += 1;
            (record, id(index))
        });
        ready(next)
    }
}

/// Runs attempt `attempt` of one call through `leaf`, by the handler method
/// of its kind.
pub(super) async fn single<S, T, C>(
    leaf: &Leaf<S, T>,
    attempt: &Attempt,
    context: C,
) -> Result<Outcome<T>>
where
    S: Subject,
    T: Tables,
    C: EventContext<Payload = Value>,
{
    let key = Key::from("merge");
    let demand = attempt.demand();
    if attempt.kind == Kind::Timer {
        let trigger =
            Trigger::for_testing(key, CompactDateTime::from(1_000_u32), TimerType::default());
        return Ok(leaf.on_timer(context, trigger, demand).await);
    }
    Ok(match record(attempt.kind, &key, 0)? {
        ConsumerRecord::Message(message) => leaf.on_message(context, message, demand).await,
        ConsumerRecord::Excise(excise) => leaf.on_excise(context, excise, demand).await,
    })
}

/// The record of call `offset` of an attempt of kind `kind`. A timer attempt
/// is never a run, so it has a message record.
fn record(kind: Kind, key: &Key, offset: Offset) -> Result<ConsumerRecord<Value>> {
    let topic = Topic::from("merge");
    Ok(if kind == Kind::Excise {
        let excise = ConsumerMessage::for_testing(topic, 0, offset, key.clone(), ())?;
        ConsumerRecord::Excise(excise)
    } else {
        let message = ConsumerMessage::for_testing(topic, 0, offset, key.clone(), Value::Null)?;
        ConsumerRecord::Message(message)
    })
}

/// The dedup id of call `index`.
fn id(index: usize) -> Uuid {
    Uuid::from_u128(index as u128)
}
