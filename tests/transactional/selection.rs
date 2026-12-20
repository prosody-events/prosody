//! Which input topics send in Kafka transactions.
//!
//! One client subscribes to two input topics, `orders` and `returns`. The
//! handler of each record holds one send to the shared `notifications` topic,
//! with a key that names the input. Only `orders` is a selected input.
//!
//! The check processes the orders first, then the returns, and counts the
//! control markers on `notifications` after each phase. Each Kafka
//! transaction writes one control marker. The returns never add a marker.
//!
//! Today no input sends in a transaction, so the orders add no marker either.
//! The selection option of transactional sends changes the orders phase: each
//! transaction of an order then adds one marker.

use crate::common::TEST_RUNTIME;
use crate::common::kafka::create_topic_with_partitions;
use crate::output::{GUARD, Output, client};
use color_eyre::eyre::{Result, ensure, eyre};
use futures::{StreamExt, TryStreamExt, stream};
use prosody::JsonCodec;
use prosody::Topic;
use prosody::admin::ProsodyAdminClient;
use prosody::codec::UnitCodec;
use prosody::consumer::event_context::EventContext;
use prosody::consumer::message::ConsumerMessage;
use prosody::consumer::middleware::FallibleHandler;
use prosody::consumer::{DemandType, Keyed};
use prosody::error::{ClassifyError, ErrorCategory};
use prosody::high_level::{ClientHandler, Codecs};
use prosody::timers::Trigger;
use prosody::tracing::init_test_logging;
use serde_json::{Value, json};
use std::collections::BTreeSet;
use std::future::{Future, ready};
use thiserror::Error;
use tokio::sync::mpsc::{Receiver, Sender, channel};
use tokio::time::timeout;
use tracing::debug;
use uuid::Uuid;

/// The records of each input.
const RECORDS: u64 = 20;

/// The keys that the records of each input spread over.
const KEYS: u64 = 4;

/// The concurrent sends that write the input records.
const SENDS: usize = 16;

/// The handler of both inputs: one held send to `notifications`.
#[derive(Clone)]
struct Relay {
    orders: Topic,
    notifications: Topic,
    settled: Sender<()>,
}

/// A held send that failed.
#[derive(Debug, Error)]
#[error("the held send failed with a {0:?} error")]
struct RelayError(ErrorCategory);

impl FallibleHandler for Relay {
    type Error = RelayError;
    type Output = ();
    type Payload = Value;

    fn on_message<C>(
        &self,
        context: C,
        message: ConsumerMessage<Value>,
        _demand: DemandType,
    ) -> impl Future<Output = Result<(), RelayError>> + Send
    where
        C: EventContext<Payload = Value>,
    {
        let input = if message.topic() == self.orders {
            "order"
        } else {
            "return"
        };
        let key = format!("{input}-{}", message.key());
        ready(
            context
                .send(self.notifications, &key, message.payload().clone())
                .map_err(|error| RelayError(error.classify_error())),
        )
    }

    fn on_excise<C>(
        &self,
        _context: C,
        _message: ConsumerMessage<()>,
        _demand: DemandType,
    ) -> impl Future<Output = Result<(), RelayError>> + Send
    where
        C: EventContext<Payload = Value>,
    {
        ready(Ok(()))
    }

    fn on_timer<C>(
        &self,
        _context: C,
        _trigger: Trigger,
        _demand: DemandType,
    ) -> impl Future<Output = Result<(), RelayError>> + Send
    where
        C: EventContext<Payload = Value>,
    {
        ready(Ok(()))
    }

    async fn after_commit<C>(&self, _context: C, _result: Result<(), RelayError>)
    where
        C: EventContext<Payload = Value>,
    {
        if let Err(error) = self.settled.send(()).await {
            debug!(%error, "the check stopped before this settle");
        }
    }

    async fn shutdown(self) {}
}

impl ClientHandler for Relay {
    type Codecs = Codecs<JsonCodec, UnitCodec>;
}

impl ClassifyError for RelayError {
    fn classify_error(&self) -> ErrorCategory {
        self.0
    }
}

/// Only the selected input may send in a transaction. Today no input does.
#[test]
fn only_selected_inputs_send_in_transactions() -> Result<()> {
    init_test_logging();
    TEST_RUNTIME.block_on(async {
        let (orders, admin) = create_topic_with_partitions(1).await?;
        let (returns, _) = create_topic_with_partitions(1).await?;
        let notifications = Output::open().await?;
        let checked = Box::pin(check(orders, returns, &notifications)).await;
        notifications.close().await?;
        delete(admin, [orders, returns]).await?;
        checked
    })
}

/// Runs the orders phase and the returns phase, and checks the markers and
/// the records of each.
async fn check(orders: Topic, returns: Topic, notifications: &Output) -> Result<()> {
    let client = client::<Relay>(&[orders, returns]).await?;
    let (settled, mut settles) = channel(usize::try_from(RECORDS)?);
    let relay = Relay {
        orders,
        notifications: notifications.topic,
        settled,
    };
    client.subscribe(relay).await?;

    let phases = async {
        let mut seen = BTreeSet::new();
        let mut markers = 0;
        for (input, name, selected) in [(orders, "order", true), (returns, "return", false)] {
            stream::iter(0..RECORDS)
                .map(|seq| {
                    let key = format!("key-{}", seq % KEYS);
                    let payload = json!({ "id": Uuid::new_v4().to_string(), "seq": seq });
                    let client = &client;
                    async move { client.send(input, &key, payload).await }
                })
                .buffer_unordered(SENDS)
                .try_collect::<()>()
                .await?;
            wait_for_settles(&mut settles).await?;
            for _ in 0..RECORDS {
                let (key, payload) = notifications.next().await?;
                ensure!(
                    key.starts_with(name),
                    "{name} phase read a record for {key}"
                );
                seen.insert((key, payload["seq"].as_u64()));
            }

            let total = notifications.span()? - i64::try_from(seen.len())?;
            let added = total - markers;
            markers = total;
            ensure!(
                added == 0,
                "the {name} phase (selected: {selected}) added {added} control markers"
            );
        }
        ensure!(
            seen.len() == usize::try_from(RECORDS * 2)?,
            "the reader saw {} distinct records",
            seen.len()
        );
        Ok::<_, color_eyre::Report>(())
    }
    .await;
    client.unsubscribe().await?;
    client.shutdown().await?;
    phases
}

/// Waits for one settle of each record of a phase.
async fn wait_for_settles(settles: &mut Receiver<()>) -> Result<()> {
    for _ in 0..RECORDS {
        timeout(GUARD, settles.recv())
            .await
            .map_err(|_| eyre!("an input record never settled"))?
            .ok_or_else(|| eyre!("the handler stopped"))?;
    }
    Ok(())
}

/// Deletes the input topics.
async fn delete(admin: &ProsodyAdminClient, topics: [Topic; 2]) -> Result<()> {
    for topic in topics {
        admin.delete_topic(&topic).await?;
    }
    Ok(())
}
