//! A query can read two private collections and observe a commit between reads.

use crate::cart::CartHandlerError;
use crate::common::client::pipeline_client_for;
use crate::common::kafka::create_topic_with_partitions;
use crate::common::{TEST_KEYSPACE, test_cassandra_config, test_peer_config};
use crate::{KEY, fresh_subsystem};
use color_eyre::eyre::{Result, ensure};
use prosody::Topic;
use prosody::cassandra::{CassandraStore, TABLE_DEFERRED_TIMERS};
use prosody::consumer::middleware::defer::segment::Segment;
use prosody::peer::{GrpcRouter, Router};
use prosody::prelude::*;
use prosody::state::descriptor::{Registered, ValueDescriptor, value_state};
use prosody::state_reader::{PartitionCount, partition_for_key};
use prosody::timers::duration::CompactDuration;
use serde_json::{Value, json};
use std::future::ready;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Notify;
use tokio::time::timeout;
use uuid::Uuid;

const GUARD: Duration = Duration::from_mins(1);

#[derive(Clone)]
struct Cart {
    item: Registered<ValueDescriptor>,
    count: Registered<ValueDescriptor>,
    deferred: CompactDateTime,
    fire: CompactDateTime,
    committed: Arc<Notify>,
    read: Arc<Notify>,
    dirty: Arc<Notify>,
    release: Arc<Notify>,
}

impl FallibleHandler for Cart {
    type Error = CartHandlerError;
    type Output = Value;
    type Payload = Value;

    async fn on_message<C: EventContext<Payload = Value>>(
        &self,
        ctx: C,
        message: ConsumerMessage<Value>,
        _: DemandType,
    ) -> Result<Value, Self::Error> {
        ctx.state(self.item)?
            .set(message.payload()["item"].clone())
            .await?;
        ctx.state(self.count)?
            .set(message.payload()["count"].clone())
            .await?;
        if message.payload()["count"] == 1_i32 {
            ctx.schedule(self.fire, TimerType::Application)
                .await
                .map_err(|error| CartHandlerError::Schedule(error.to_string()))?;
        } else {
            self.dirty.notify_one();
            tokio::select! {
                () = self.release.notified() => (),
                () = ctx.on_cancel() => return Err(CartHandlerError::ChannelClosed),
            }
        }
        Ok(Value::Null)
    }

    async fn after_commit<C: EventContext<Payload = Value>>(
        &self,
        _: C,
        _: Result<Value, Self::Error>,
    ) {
        self.committed.notify_one();
    }

    fn on_excise<C: EventContext<Payload = Value>>(
        &self,
        _: C,
        _: ConsumerMessage<()>,
        _: DemandType,
    ) -> impl Future<Output = Result<Value, Self::Error>> + Send {
        ready(Ok(Value::Null))
    }

    fn on_timer<C: EventContext<Payload = Value>>(
        &self,
        _: C,
        _: Trigger,
        _: DemandType,
    ) -> impl Future<Output = Result<Value, Self::Error>> + Send {
        ready(Ok(Value::Null))
    }

    async fn shutdown(self) {}
}

impl ClientHandler for Cart {
    type Codecs = JsonCodecs;

    async fn on_query(
        &self,
        ctx: QueryContext<JsonCodec>,
        request: Query<Value>,
    ) -> Result<Value, Self::Error> {
        let item = ctx.state(self.item)?;
        let first = item.get().await?;
        self.read.notify_one();
        if request.payload == "item" {
            return Ok(json!(first));
        }
        self.dirty.notified().await;
        let during = item.get().await;
        self.release.notify_one();
        self.committed.notified().await;

        let next = item.get().await?;
        let count = ctx.state(self.count)?.get().await?;
        let timers = ctx.scheduled(TimerType::Application).await?;
        Ok(json!([
            request.topic.to_string(),
            request.key.as_ref(),
            request.headers,
            request.payload,
            first,
            during?,
            next,
            count,
            timers == [self.deferred, self.fire]
        ]))
    }
}

#[tokio::test]
async fn private_state_and_timers() -> Result<()> {
    let (topic, admin) = create_topic_with_partitions(2).await?;
    let outcome: Result<()> = async {
        let name = fresh_subsystem()?;
        let group = Uuid::new_v4().to_string();
        let owner = pipeline_client_for::<Cart>(&[topic], None, &group, Some(name.clone())).await?;
        let outcome: Result<()> = async {
            let caller =
                pipeline_client_for::<Cart>(&[topic], None, &group, Some(name.clone())).await?;
            let result = timeout(
                GUARD,
                Box::pin(scenario(&owner, &caller, topic, name, &group)),
            )
            .await;
            caller.shutdown().await?;
            result?
        }
        .await;
        owner.shutdown().await?;
        outcome
    }
    .await;
    admin.delete_topic(&topic).await?;
    outcome
}

async fn subscribe(owner: &CassandraHighLevelClient<Cart>) -> Result<Cart> {
    let cart = Cart {
        item: owner.register(value_state("item")).await?,
        count: owner.register(value_state("count")).await?,
        deferred: CompactDateTime::now()?,
        fire: CompactDateTime::now()?.add_duration(CompactDuration::new(600))?,
        committed: Arc::default(),
        read: Arc::default(),
        dirty: Arc::default(),
        release: Arc::default(),
    };
    owner.subscribe(cart.clone()).await?;
    Ok(cart)
}

async fn scenario(
    owner: &CassandraHighLevelClient<Cart>,
    caller: &CassandraHighLevelClient<Cart>,
    topic: Topic,
    name: SubsystemName,
    group: &str,
) -> Result<()> {
    let cart = subscribe(owner).await?;
    caller
        .send(topic, KEY, json!({"item":"apple","count":1_i32}))
        .await?;
    cart.committed.notified().await;

    seed_deferred(topic, group, cart.deferred).await?;

    let targets = [name, fresh_subsystem()?];
    let expired = caller
        .query([], topic, KEY, Value::Null, &targets, Duration::ZERO)
        .await?;
    ensure!(expired.len() == 2 && expired.values().all(|r| *r == Err(ResponseError::Timeout)));
    ensure!(matches!(
        caller
            .query([], topic, "", Value::Null, &targets, GUARD)
            .await,
        Err(RequestError::EmptyKey)
    ));

    // The owner can advertise its route after the first commit.
    let query = async |payload: &str| {
        loop {
            let replies = caller
                .query(
                    [("lang", "en")],
                    topic,
                    KEY,
                    json!(payload),
                    &targets,
                    GUARD,
                )
                .await?;
            if replies.get(&targets[0]) == Some(&Err(ResponseError::Unavailable)) {
                continue;
            }
            ensure!(
                replies.get(&targets[1]) == Some(&Err(ResponseError::Unavailable)),
                "{replies:?}"
            );
            return Ok::<_, color_eyre::Report>(replies);
        }
    };
    let update = async {
        cart.read.notified().await;
        caller
            .send(topic, KEY, json!({"item":"banana","count":2_i32}))
            .await?;
        Ok::<_, color_eyre::Report>(())
    };
    let (replies, ()) = tokio::try_join!(query("cart"), update)?;
    let expected = json!([
        topic.to_string(),
        KEY,
        [["lang", "en"]],
        "cart",
        "apple",
        "apple",
        "banana",
        2_i32,
        true
    ]);
    ensure!(
        replies.get(&targets[0]) == Some(&Ok(expected)),
        "{replies:?}"
    );

    let oversized = Value::String("x".repeat(4 * 1024 * 1024));
    let replies = caller
        .query([], topic, KEY, oversized, &targets[..1], GUARD)
        .await?;
    ensure!(replies.get(&targets[0]) == Some(&Err(ResponseError::TooLarge)));

    // Revoke the assignment while the handler waits for a second update.
    let blocked = caller.query([], topic, KEY, json!("cart"), &targets, GUARD);
    let (replies, stopped) = tokio::join!(blocked, async {
        cart.read.notified().await;
        owner.unsubscribe().await
    });
    stopped?;
    let replies = replies?;
    ensure!(
        replies.get(&targets[0]) == Some(&Err(ResponseError::Unavailable)),
        "{replies:?}"
    );

    // The caller takes ownership. A no-op excise signals that it can process
    // events.
    let successor = subscribe(caller).await?;
    caller.excise(topic, "probe").await?;
    successor.committed.notified().await;
    let replies = query("item").await?;
    ensure!(
        replies.get(&targets[0]) == Some(&Ok(json!("banana"))),
        "{replies:?}"
    );
    successor.read.notified().await;
    standalone(owner, topic, &targets[..1]).await
}

async fn standalone(
    client: &CassandraHighLevelClient<Cart>,
    topic: Topic,
    targets: &[SubsystemName],
) -> Result<()> {
    let store = CassandraStore::new(&test_cassandra_config()).await?;
    let router = GrpcRouter::new(&test_peer_config()?, store).await?;
    let requester = router
        .producer()
        .requester::<JsonCodec, JsonCodec>(client.producer().clone());
    let reply = requester
        .query([], topic, KEY, json!("item"), targets, GUARD)
        .await;
    router.shutdown().await?;
    ensure!(reply?.get(&targets[0]) == Some(&Ok(json!("banana"))));
    ensure!(matches!(
        requester
            .query([], topic, KEY, Value::Null, targets, GUARD)
            .await,
        Err(RequestError::ShuttingDown)
    ));
    Ok(())
}

async fn seed_deferred(topic: Topic, group: &str, deferred: CompactDateTime) -> Result<()> {
    // A deferred timer remains in the queue after its original row completes.
    let partition = partition_for_key(KEY.as_bytes(), PartitionCount::try_from(2_i32)?)?;
    let segment = Segment::new(topic, partition, Arc::from(group));
    CassandraStore::new(&test_cassandra_config())
        .await?
        .session()
        .query_unpaged(
            format!(
                "INSERT INTO {TEST_KEYSPACE}.{TABLE_DEFERRED_TIMERS} (segment_id, key, \
                 original_time, tag) VALUES (?, ?, ?, 1) USING TTL 600"
            ),
            (segment.id(), KEY, deferred.epoch_seconds().cast_signed()),
        )
        .await?;
    Ok(())
}
