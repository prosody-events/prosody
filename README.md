# Prosody

[![Documentation](https://img.shields.io/badge/docs-latest-blue.svg)](https://prosody-events.github.io/prosody/prosody/)
[![Build Status](https://github.com/prosody-events/prosody/actions/workflows/general.yaml/badge.svg?branch=main)](https://github.com/prosody-events/prosody/actions/workflows/general.yaml?query=branch%3Amain)
[![Docs Status](https://github.com/prosody-events/prosody/actions/workflows/documentation.yaml/badge.svg?branch=main)](https://github.com/prosody-events/prosody/actions/workflows/documentation.yaml?query=branch%3Amain)
[![Quality Status](https://github.com/prosody-events/prosody/actions/workflows/quality.yaml/badge.svg?branch=main)](https://github.com/prosody-events/prosody/actions/workflows/quality.yaml?query=branch%3Amain)
[![Coverage Status](https://github.com/prosody-events/prosody/actions/workflows/coverage.yaml/badge.svg?branch=main)](https://github.com/prosody-events/prosody/actions/workflows/coverage.yaml?query=branch%3Amain)
![Test Coverage](https://raw.githubusercontent.com/prosody-events/prosody/badges/main/coverage-badge.svg)

Event sourcing treats the log as the primary source of truth: each change is appended as an immutable record, and
consumers derive their own views by processing the stream. This model decouples producers from consumers — a new
consumer can be added without any producer changes, and a consumer can be rebuilt from scratch by replaying the log.

The pattern comes with operational constraints that the architecture does not answer on its own. The log delivers
messages at least once, so consumers must handle duplicates. Per-key ordering must be preserved, which means a failing
message cannot be skipped — without intervention, it blocks all subsequent messages for that key. Partitions are shared
across many keys, so a burst of activity on one key can delay every other key on the same partition. Under sustained
failure rates, retries generate their own demand and crowd out new work. Consumers that write back to the source need a
way to avoid processing their own events. Async event chains are also difficult to observe: correlating a single user
action across multiple downstream consumers requires explicit trace context propagation.

Prosody is a Kafka client library for Rust that addresses these constraints, backed by Cassandra for persistent state.
Deferred retry stores failing message offsets in Cassandra and schedules a timer, so a key can fail and recover without
blocking other keys or violating ordering. Fair scheduling prevents any single key from monopolizing partition capacity.
Idempotence records and source-system filtering reduce duplicate processing on a best-effort basis; deduplication state
is persisted to Cassandra across restarts and rebalances, but handlers must still be designed to be idempotent. OpenTelemetry integration propagates trace context through the full event
chain. Handler timeouts cancel handlers that exceed their deadline, preventing a single slow or hung handler from blocking concurrency for other keys indefinitely; stall detection identifies partitions that have stopped making progress so the orchestrator can restart the process before the lag becomes irrecoverable.

## Features

- **Kafka Consumer**: Per-key ordering with cross-key concurrency, offset management, consumer groups.
- **Kafka Producer**: Idempotent delivery with configurable retries.
- **Timer System**: Persistent scheduled execution backed by Cassandra or in-memory store.
- **Keyed State**: Durable Value, Map, Set, and Deque collections scoped to each Kafka message key.
- **Quality of Service**: Fair scheduling limits concurrency and prevents failures from starving fresh traffic. Pipeline
  mode adds deferred retry and optional monopolization detection.
- **Deferred Retry**: Moves transiently-failing keys to timer-based retry, unblocking the partition to continue
  processing other keys (Pipeline mode).
- **Message Deduplication**: Two-tier cache (in-memory + Cassandra) reduces duplicate processing on a best-effort basis. Source-system headers
  reduce producer/consumer loops. Handlers must still be designed to be idempotent.
- **Event Filtering**: Filters messages by event type prefix; unmatched events are committed without processing.
- **Health Probes**: Built-in `/readyz` and `/livez` HTTP endpoints for Kubernetes liveness and readiness checks.
- **Distributed Tracing**: OpenTelemetry integration for tracing message flow across services.
- **Backpressure**: Stops reading a partition when handlers fall behind, and bounds fetched and decoded records.
- **Mocking**: In-memory Kafka broker for tests.
- **High-Level Client**: Combines producer and consumer with timer support.
- **Requests**: Collects one typed response from each requested subsystem.
- **Failure Handling**: Pipeline (retry forever), Low-Latency (dead letter), Best-Effort (log and skip).

## Usage

### Kafka version

Prosody requires Kafka 4.0 or later. Consumers use the broker-side consumer
group protocol (KIP-848). The broker assigns partitions, and a rebalance
changes only the members whose partitions move. Brokers older than 4.0 do
not support this protocol. librdkafka does not fall back to the classic
protocol. A consumer that connects to an older broker logs a fatal error
and gets no partitions, so its readiness probe stays unready.

A consumer of two or more topics, or of a pattern, asks the broker for the
`range` assignor, which gives each consumer an equal share of each topic. A
consumer of one topic asks for `uniform`, which moves fewer partitions when
the group changes. Set `PROSODY_PARTITION_ASSIGNOR` to choose one yourself.
The broker must list the assignor in `group.consumer.assignors`, as it does
for both by default.

### Build prerequisites

Building Prosody compiles its peer wire contract, so the Protocol Buffers
compiler must be on `PATH`:

```bash
apt-get install -y protobuf-compiler   # Debian/Ubuntu
brew install protobuf                  # macOS
```

Add Prosody to your `Cargo.toml`:

```toml
[dependencies]
prosody = "0.1"
```

### Worker stack size (debug builds)

A debug build of Prosody polls deep async frames, from the handler through the timer store to the Cassandra driver. This depth can overflow the Tokio default worker stack of 2 MiB. `#[tokio::main]` uses that default. In a debug build, build the Tokio runtime yourself and set the worker stack size to at least 8 MiB:

```rust,no_run
# async fn run() {}
let runtime = tokio::runtime::Builder::new_multi_thread()
    .enable_all()
    .thread_stack_size(8 * 1024 * 1024)
    .build()?;
runtime.block_on(run());
# Ok::<(), std::io::Error>(())
```

A release build stays well below the default stack size, so it needs no change.

### High-Level Client Example

```rust,no_run
use prosody::prelude::*;
use serde_json::json;
use std::convert::Infallible;

#[derive(Clone)]
struct MyHandler;

impl FallibleHandler for MyHandler {
    type Payload = serde_json::Value;
    type Error = Infallible;
    type Output = ();

    async fn on_message<C>(
        &self,
        _context: C,
        message: ConsumerMessage<serde_json::Value>,
        _demand_type: DemandType,
    ) -> Result<(), Self::Error>
    where
        C: EventContext,
    {
        println!("Received: {message:?}");
        Ok(())
    }

    async fn on_timer<C>(
        &self,
        _context: C,
        trigger: Trigger,
        _demand_type: DemandType,
    ) -> Result<(), Self::Error>
    where
        C: EventContext,
    {
        println!("Timer fired for key: {}", trigger.key);
        Ok(())
    }

    async fn shutdown(self) {}
    async fn on_excise<C>(
        &self,
        _context: C,
        message: ConsumerMessage<()>,
        _demand_type: DemandType,
    ) -> Result<(), Self::Error>
    where
        C: EventContext,
    {
        println!("Excise key: {}", message.key());
        Ok(())
    }
}

impl ClientHandler for MyHandler {
    type Codecs = Codecs<JsonCodec, UnitCodec>;

    async fn on_query(&self, _: QueryContext<JsonCodec>, _: Query<Self::Payload>) -> Result<(), Self::Error> {
        Ok(())
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let kafka = KafkaCluster::new(vec!["localhost:9094".to_owned()])?;

    let mut consumer_config = ConsumerConfiguration::builder();
    consumer_config
        .group_id("my-group")
        .subscribed_topics(["my-topic".to_owned()]);

    let mut producer_config = ProducerConfiguration::builder();
    producer_config.source_system("my-source");

    let mut cassandra_config = CassandraConfigurationBuilder::default();
    cassandra_config.nodes(vec!["localhost:9042".to_owned()]);

    let consumer_builders = ConsumerBuilders {
        consumer: consumer_config,
        ..ConsumerBuilders::new()?
    };

    let client: CassandraHighLevelClient<MyHandler> = CassandraHighLevelClient::new(
        cassandra_config.build()?,
        &kafka,
        Mode::Pipeline,
        &mut producer_config,
        &consumer_builders,
    ).await?;

    client.subscribe(MyHandler).await?;

    client.send("my-topic".into(), "message-key", json!({"value": "Hello, Kafka!"})).await?;
    client.excise("my-topic".into(), "obsolete-key").await?;

    // Run your application logic here

    client.shutdown().await?;
    Ok(())
}
```

## Excise records

Call `excise(topic, key)` to send a Kafka record with a key and no payload. Use this record to delete the key from compacted views.

Each handler must implement `on_excise`. It receives `ConsumerMessage<()>`, which has no application payload.

## Requests

Requests let a producer ask named subsystems to process one Kafka event.
The request returns one outcome keyed by each subsystem name. Each outcome
reports success, handler failure, malformed data, a codec mismatch, or a
timeout.

A client can send requests without a subscription. Set `PROSODY_SUBSYSTEM`, or
set `KeyedStateConfiguration::subsystem`, to make a subscribed client answer
requests. A handler response uses the response codec in `ClientHandler::Codecs`.

Prosody delivers responses locally when the requester and responder share one
client. It routes other responses between live peers. See
[Requests](CONFIGURATION.md#requests) for network and cache settings.

```rust,no_run
# use prosody::prelude::*; use serde_json::{Value, json}; use std::time::Duration;
# async fn example<H: ClientHandler<Payload = Value, Output = Value, Codecs = JsonCodecs>>(client: &CassandraHighLevelClient<H>) -> Result<(), Box<dyn std::error::Error>> {
let subsystems = [SubsystemName::try_new("inventory")?];
let results = client
    .request(
        [("x-tenant", "north")],
        "orders".into(),
        "order-123",
        json!({"sku": "A-42"}),
        &subsystems,
        Duration::from_secs(2),
    )
    .await?;

for (subsystem, result) in results {
    match result {
        Ok(response) => println!("{response}"),
        Err(error) => eprintln!("{subsystem} failed: {error}"),
    }
}
# Ok(()) }
```

### Read-only queries

Use a query when a handler can safely run alongside ingestion for the same key.
The partition owner runs the handler without exclusive access to the key.
Use a Kafka request for state changes or for work that requires per-key order.

Call `client.query(headers, topic, key, payload, subsystems, timeout).await?`
on a Cassandra client. Each subsystem receives the query over direct gRPC.
The result has the same shape as a request. An unavailable owner returns
`ResponseError::Unavailable`. Prosody does not log queries to Kafka or replay them.

A standalone requester also supports `query` with the same arguments.
Use `router.producer().requester::<JsonCodec, JsonCodec>(producer)` with
a `GrpcRouter` for JSON messages and replies. Neither caller needs a consumer.
A `LocalRouter` has no partition directory and returns `Unavailable`.

Implement `on_query` on `ClientHandler`. The usual `subscribe` call
starts the handler for a configured subsystem. Use
`context.state(self.count)?.get().await?` to read a registered value.
Private collections need no publication. Use
`context.scheduled(TimerType::Application).await?` to list timers for the key.

The context permits only reads. Point and batch reads use and populate
the same local Fjall cache as ingestion. Scans read Cassandra. Each state
read sees committed data under the configured commit mode. Ingestion can
commit between reads, even within one collection operation. A large write
can span several Cassandra batches. A query can then read values from
different commits in one call. During promotion a scan or cache miss can
return a new value. A later cache hit can still return the previous value.

The scheduler omits a timer while it runs unless it has another delivery
for that timer. Queries list deferred application timers while they remain
in the retry queue. A timer change can precede the Kafka acknowledgement.

Use one consumer group per subsystem and topic. A directory lookup rejects
multiple groups. A cached route can still reach the previous group until
the route expires. Each encoded request and reply has a 4 MiB limit.
Larger messages return `ResponseError::TooLarge`.

Prosody sets no limit on concurrent queries per partition. The caller’s
deadline includes the wait for dispatch. A timeout or partition revoke can
cancel the handler.

## Keyed State

Keyed state gives every Kafka key its own durable working memory. Prosody automatically uses the current message or
timer key, so a handler can relate the current event to earlier events for that key. State survives restarts and
rebalances, and changes become visible only when the event succeeds by default.

Declare each Value, Map, or Deque collection once, register it before subscribing, and give the returned capability to
the handler. Most collections should have a TTL comfortably beyond the longest timer or workflow that uses them.

```rust,no_run
use prosody::state::descriptor::{Registered, StateDescriptor, ValueDescriptor, value_state};
use prosody::timers::duration::CompactDuration;
# use prosody::{codec::JsonCodecError, prelude::*, state::descriptor::CellStateError}; use serde_json::{Value, json};

#[derive(Clone)]
struct CountHandler {
    count: Registered<ValueDescriptor>,
}

# async fn example(client: &CassandraHighLevelClient<CountHandler>) -> Result<(), Box<dyn std::error::Error>> {
let count = value_state("count").ttl(CompactDuration::new(30 * 24 * 60 * 60));
let count = client.register(count).await?;
client.subscribe(CountHandler { count }).await?;
# Ok(()) } impl ClientHandler for CountHandler { type Codecs = Codecs<JsonCodec, UnitCodec>;
# async fn on_query(&self, _: QueryContext<JsonCodec>, _: Query<Self::Payload>) -> Result<(), Self::Error> { Ok(()) } }
# impl FallibleHandler for CountHandler { type Payload = Value; type Error = CellStateError<JsonCodecError>; type Output = (); async fn shutdown(self) {}
# async fn on_timer<C: EventContext>(&self, _: C, _: Trigger, _: DemandType) -> Result<(), Self::Error> { Ok(()) } async fn on_excise<C: EventContext>(&self, _: C, _: ConsumerMessage<()>, _: DemandType) -> Result<(), Self::Error> { Ok(()) }
# async fn on_message<C: EventContext<Payload = Value>>(&self, context: C, _: ConsumerMessage<Value>, _: DemandType) -> Result<(), Self::Error> {

// Inside CountHandler::on_message:
let count = context.state(self.count)?;
let current = count.get().await?.and_then(|value| value.as_u64()).unwrap_or(0);
count.set(json!(current + 1)).await?;
# Ok(()) } }
```

A state handle works only during the handler call that got it. Await all state work before the handler returns. A task that keeps a handle after the handler returns gets `Terminated`.

Keyed-state cache settings are listed in [CONFIGURATION.md](CONFIGURATION.md#keyed-state).

### Query collection state

`KeyQuery<KC, B>` defines a map or set query. The key codec `KC` must match the
collection. `B` selects bound storage. Typed fluent builders borrow bounds,
including `&str` for string keys. The stream retains those borrows.
Forward order is the default. Use `reverse()` for descending order and
`forward()` to restore ascending order. Direction changes preserve the bounds.
Start a fluent query with `entries`, `keys`, or `values`:

```rust,no_run
# use prosody::{prelude::*, state::{Utf8KeyCodec, descriptor::{MapDescriptor, Registered, map_state}}}; use serde_json::Value;
# async fn example<H: ClientHandler<Payload = Value, Output = Value, Codecs = JsonCodecs>>(client: &CassandraHighLevelClient<H>, context: impl EventContext<Payload = Value>, orders: Registered<MapDescriptor<Utf8KeyCodec>>) -> Result<(), Box<dyn std::error::Error>> {
# let map = context.state(orders)?;
# let reader = client.state(SubsystemName::try_new("checkout")?, map_state::<Utf8KeyCodec, JsonCodec>("orders")).await?;
use std::num::NonZeroUsize;

let page_size = NonZeroUsize::try_from(20_usize)?;
let entries = map.entries()
    .prefix("order:")
    .after("order:0042")
    .limit(page_size)
    .stream();

let committed_entries = reader.entries("customer-123")
    .prefix("order:")
    .reverse()
    .limit(page_size)
    .stream();
# Ok(()) }
```

Each fluent method consumes and returns the builder. Call `into_query()` to
extract reusable settings. Apply borrowed settings with `with_query(query)`.
For owned settings, use `with_query(query.borrowed())`.

Key reads reuse the thread-local encoding buffer pool. Each live stream retains
its buffer. Sequential reads reuse its capacity after the stream drops.
A cold pool, larger bounds, or overlapping streams can require allocation.

Query settings support Serde. Store owned settings when bounds must outlive their source.

`stream()` is synchronous and lazy. Standalone streams acquire their session
on the first poll. Acquisition and read errors appear as stream items.

Use `keys` to read map keys or set members. Set the next page's cursor with
`after`. Bound and prefix methods narrow the selection and never widen it, so
their order does not change the selected keys. `prefix` keeps only keys with
that prefix.
`range` uses ascending bounds; `from`, `after`, `to`, and `before` follow the
query direction.

Use `DequeQuery` for deque positions and read results with `values`.
Its bound methods use positions counted from the front. Deque queries have no
prefix operation. Erased APIs accept `ErasedKeyQuery`, the string specialization,
and the same `DequeQuery`. Language clients can wrap these owned builders.

### Reading another group's state

By default a collection is private to the consumer group that owns it. Mark a
collection `.published(true)` and give the owning consumer a `subsystem` name,
and other services can read that state without owning the partition or running
the write machinery. A published collection with no subsystem is rejected at
registration. The builder field falls back to `PROSODY_SUBSYSTEM` when unset.

```rust,no_run
# use prosody::{prelude::*, state::{config::KeyedStateConfiguration, descriptor::{StateDescriptor, ValueDescriptor, value_state}}}; use serde_json::Value;
# async fn example<H: ClientHandler<Payload = Value, Output = Value, Codecs = JsonCodecs>>(owner: &CassandraHighLevelClient<H>, context: impl EventContext<Payload = Value>, updated: Value) -> Result<(), Box<dyn std::error::Error>> {
// One descriptor configures both the owning handle and the published reader.
let current_order: ValueDescriptor = value_state("current-order").published(true);
let config = KeyedStateConfiguration::builder()
    .subsystem(Some(SubsystemName::try_new("checkout")?))
    .build()?;
// After constructing the owning client with `config`:
let registered_order = owner.register(current_order).await?;

// Inside the owner's handler, the current event supplies the state key.
let state = context.state(registered_order)?;
let value = state.get().await?;
state.set(updated).await?;
# Ok(()) }
```

Any other service reads it through the same high-level client, naming the
subsystem and the same collection shape:

```rust,no_run
# use prosody::{prelude::*, state::descriptor::{StateDescriptor, ValueDescriptor, value_state}}; use serde_json::Value;
# async fn example<H: ClientHandler<Payload = Value, Output = Value, Codecs = JsonCodecs>>(client: &CassandraHighLevelClient<H>) -> Result<(), Box<dyn std::error::Error>> {
# let current_order: ValueDescriptor = value_state("current-order").published(true);
// Outside a handler, each read supplies the state key explicitly.
let reader = client
    .state(SubsystemName::try_new("checkout")?, current_order)
    .await?;
let value = reader.get("customer-123").await?; // committed value from the owning group
# Ok(()) }
```

A reader observes only **committed** state — never an in-flight value and never
the reader's own writes — read from a single publication source per operation.
There is no ordering guarantee across sources.

Reads are cached for 5 seconds by default. Override the default per process
with `PROSODY_STATE_READ_CACHE_TTL` (`none` disables caching), or per
collection with `.read_cache(...)`, which always wins over the process
default. `PROSODY_STATE_OWNED_CACHE_SIZE` and
`PROSODY_STATE_READ_CACHE_SIZE` accept human-readable values such as `64 MiB`;
the read cache uses `PROSODY_STATE_OWNED_CACHE_SIZE` when set, or 1 MiB when
both size variables are unset. Pass
`ReadCachePolicy::Disabled` to `.read_cache(...)` when one
collection must always read the store despite an enabled process default. A
cached value was the store's committed answer within the last cache TTL. The
two TTLs never interact: `.ttl` bounds how long the owner's written state is
**retained** (Cassandra `USING TTL`, seconds granularity); `.read_cache` bounds
how **stale** this read-only client tolerates a cached value (sub-second
`Duration`s are fine).

**Standalone readers.** A process with no consumer of its own can build
`StateReaderDependencies::cassandra`, then pass it to `StateReaderClient::new`.
These dependencies start no Kafka client, and a reader over them cannot read a
Kafka message reference. Dependencies from
`StateReaderDependencies::cassandra_with_loader` read every cell type. The
high-level client shares one dependency family across its consumer and all
readers. A new reader thus never opens a second Cassandra session, Kafka
loader, or cache.

**Routing rows.** A reader finds the state of a collection through routing
rows. A consumer writes the row of a topic just before a handler for that topic
first writes the collection. A topic that never writes the collection gets no
row. Until the first write, a reader finds no source for the collection.

**Retiring a published collection.** Change the collection to
`.published(false)`. Keep its registration and the consumer's `subsystem` for
one complete stop-then-start deployment. Each consumer process then removes the
routing rows of its group for the collection when it first acquires a
partition. Deleting the registration or subsystem first strands the routing
rows. Routing rows and committed state have no automatic expiry, so other
groups can continue to discover and read the collection.

**Topics of a publishing consumer.** A publishing consumer reads the partition
count of each subscribed topic from the brokers when it starts. Construction
fails if a subscribed topic does not exist. Subscribe to literal topic names,
because a `^` pattern has no fixed topic set. Never increase the partition
count of a subscribed topic. The routing rows would then send readers to the
wrong partition.

## Batch objects and key runs

A batch object collects the writes that a handler gives to another system, such as bulk index lines or rows for one
transaction. Prosody flushes the object once, before it commits the source. Use one when each event needs a write to
another system, and that system takes many writes in one request.

Define each batch with `batch` or `batch_async`, and register the definitions with `subscribe_with`. The handler gets
one handle for each definition. In the handler, `context.batch(&handle, |object| ...)` runs a closure on the object of
the current attempt. `context.batch_async(&handle, async |object| ...)` does the same for a factory with I/O, such as a
database transaction. The object never leaves the closure.

A definition can have up to three bounds. The first bound that an object reaches decides:

- `max_size` is the largest size of one object, in the unit of `Measure::size`, such as bytes.
- `max_messages` is the most messages in one object.
- `max_wait` is the longest time that an attempt waits for other keys to join a group flush. It needs a batch that
  implements `Merge`.

A `commit()` flushes the current objects, and they retire. The next access makes a fresh object. In an attempt that
succeeds, Prosody flushes each object once. A flush can run again after a failure, so make it idempotent and take the
ids of the work from the messages.

A key run lets one batch object collect the work of several queued messages of one key. Runs are off by default. See
[Key runs](CONFIGURATION.md#key-runs) to turn them on. The `batch` module documentation has three examples: a bulk
indexer, a database transaction for each attempt, and a transaction that stays open between the two phases.

## Quality of Service

All modes use **fair scheduling** to limit concurrency and distribute execution time. Pipeline mode adds **deferred
retry** and optional **monopolization detection**.

### Fair Scheduling (All Modes)

The scheduler controls which message runs next and how many run concurrently.

**Virtual Time (VT):** Each key accumulates VT equal to its handler execution time. The scheduler picks the key with the
lowest VT. A key that runs for 500ms accumulates 500ms of VT; a key that hasn't run recently has zero VT and gets
priority.

**Two-Class Split:** Normal messages and failure retries have separate VT pools. The scheduler allocates execution time
between them (default: 70% normal, 30% failure). During a failure spike, retries get at most 30% of execution time—fresh
messages continue processing.

**Starvation Prevention:** Tasks receive a quadratic priority boost based on wait time. A task waiting 2 minutes
(configurable) gets maximum boost, overriding VT disadvantage.

**Decay:** VT decays exponentially (120s half-life). A key that monopolized 10 minutes ago has negligible penalty now.

### Deferred Retry (Pipeline Mode)

Moves failing keys to timer-based retry so the partition can continue processing other keys.

On transient failure: store the message offset in Cassandra, schedule a timer, return success. The partition advances.
When the timer fires, reload the message from Kafka and retry.

**Failure Rate Gating:** When >90% of recent messages fail, deferral disables. The retry middleware blocks the
partition, applying backpressure.

### Monopolization Detection (Pipeline Mode)

Rejects keys that consume too much execution time. It is off by default. A key with a steady backlog uses most of the
window, so detection would defer the keys that runs process fastest. Turn it on with `PROSODY_MONOPOLIZATION_ENABLED`
when a slow handler on one key must not hold the slots of its partition.

The middleware tracks per-key execution time in 5-minute rolling windows. Keys exceeding 90% of window time are rejected
with a transient error, routing them through defer.

## High-Level Client Modes

### Pipeline Mode

All messages must be processed. Retries indefinitely. Uses defer, and monopolization detection when you turn it on.

```text
Kafka → Retry → Defer → Monopolization → Deduplication → Cancellation → Scheduler → Timeout → Telemetry → Handler
```

| Layer          | Purpose                                                  |
|----------------|----------------------------------------------------------|
| Retry          | Retries transient errors indefinitely                    |
| Defer          | Stores failing messages for timer-based retry            |
| Monopolization | Rejects keys exceeding execution time threshold          |
| Deduplication  | Filters duplicate messages via local cache + Cassandra   |
| Cancellation   | Skips work once shutdown or cancellation is signaled     |
| Scheduler      | Enforces concurrency limits and VT-based priority        |
| Timeout        | Cancels handlers exceeding deadline                      |
| Telemetry      | Emits handler lifecycle events                           |

### Low-Latency Mode

Tries a few times, then routes failures to a dead letter topic.

- Retries up to `PROSODY_MAX_RETRIES` times, then writes to failure topic
- Fair scheduling limits how much time retries consume
- Use when you need to keep moving and can reprocess failures later

### Best-Effort Mode

Logs failures and moves on.

- No retries; failed messages are logged and committed
- Fair scheduling still enforces concurrency limits
- Use for development or when message loss is acceptable

## Configuration

Create one `KafkaCluster` from the addresses of the live brokers, or load it with `KafkaCluster::from_env()`.
Pass it to the client or use it to build the producer and consumer configurations.
For other settings, builders read environment variables for fields you leave unset.

For a full reference of all environment variables, see [CONFIGURATION.md](CONFIGURATION.md).

## Mock Kafka for Testing

Use `MemoryHighLevelClient` to test with mock Kafka and in-memory storage.
For low-level clients, pass the same `KafkaCluster::mock()` to the producer and consumer configuration builders.
The mock consumer creates its subscribed topics from the consumer configuration.

## Event Type Filtering

Prosody supports filtering messages based on exact event type prefixes, configured via `PROSODY_ALLOWED_EVENTS` or the
`ConsumerConfiguration` builder.

### Configuration

```sh
# Allow only events starting with exactly 'user.' or 'account.'
export PROSODY_ALLOWED_EVENTS=user.,account.
```

```rust,no_run
# use prosody::prelude::*;
# let kafka = KafkaCluster::new(vec!["localhost:9094".to_owned()])?;
let config = ConsumerConfiguration::builder()
    .allowed_events(vec!["user.".to_owned()])
    .build(&kafka)?;
# Ok::<(), Box<dyn std::error::Error>>(())
```

### Matching Behavior

Prefixes must match exactly from the start of the event type:

✓ Matches:

- `{"type": "user.created"}` matches prefix `user.`
- `{"type": "account.deleted"}` matches prefix `account.`

✗ No Match:

- `{"type": "admin.user.created"}` doesn't match `user.`
- `{"type": "my.account.deleted"}` doesn't match `account.`
- `{"type": "notification"}` doesn't match any prefix

If no prefixes are configured, all messages are processed. Messages without a `type` field are always processed.

## Message Deduplication

Prosody reduces duplicate message processing on a best-effort basis using two mechanisms: **source system deduplication**
and **idempotence deduplication**. Deduplication is not guaranteed — handlers must still be designed to be idempotent.

### Source System Deduplication

Prosody introduces the `source-system` header to prevent processing loops caused by messages being reprocessed by the
same system that produced them:

- **Producers** add a `source-system` header to all outgoing messages.
- **Consumers** check incoming messages for the `source-system` header.
- If a message's `source-system` header matches the consumer group, the message is skipped.

This ensures that messages re-emitted by a consumer (e.g., for retry or forwarding purposes) do not create infinite
processing loops. If your application is doing both consumption and production, the source system will default to your
consumer group identifier. If your application is only producing messages and never configures a consumer, you will need
to set the source system. To explicitly set the producer's source system identifier, configure:

```sh
export PROSODY_SOURCE_SYSTEM="my-service"
```

### Idempotence Deduplication (All Modes)

Every consumer mode includes a deduplication middleware that filters duplicate messages using a two-tier cache:

1. **Global cache**: A shared in-memory cache across all partitions for fast lookups. Survives partition reassignments within the same consumer instance.
2. **Persistent store**: A Cassandra-backed store that survives restarts and rebalances.

When a message arrives, the middleware computes a deterministic UUID by hashing the version, consumer group, topic,
partition, key, and the identity of the message. The identity is the `record-id` header. A message without the header
uses its `id` field, or its Kafka offset without one. It checks the local cache first, then Cassandra. If found in
either, the message is skipped. Otherwise, the message is processed and the UUID is recorded in both tiers. Other
messages can arrive between duplicates.

- **Store errors**: A failed Cassandra deduplication read returns a transient error before the handler runs.
  Successful settlement retries deduplication writes before it commits the source offset. Shutdown can stop these retries.
- **Cache-busting**: Changing `PROSODY_IDEMPOTENCE_VERSION` invalidates all previously recorded entries, causing
  messages to be reprocessed.
- **TTL expiry**: Dedup records in Cassandra expire after `PROSODY_IDEMPOTENCE_TTL` (default: 7 days).
- **Always on**: Deduplication cannot be disabled; `PROSODY_IDEMPOTENCE_CACHE_SIZE` must be at least 1.

Each record that Prosody sends carries a `record-id` header. Its value is the payload's `id` field. For a payload
without one, and for an excise, the value depends on the send:

- **Handler sends**: Prosody derives the value from the message or timer that the handler processes. When a failure
  makes Prosody process that event again, the handler sends each record again, in order, with the same values. A
  consumer then skips all of the repeated records, and each key keeps its last state.
- **Failure topic**: A failed message goes to the failure topic with a value that Prosody derives from that message.
- **Requests**: The value is the request id.
- **Client sends and excises**: Prosody makes a new random value for each call. Each retry inside the call keeps
  that value.

## Liveness and Readiness Probes

Prosody includes a built-in probe server that provides health check endpoints for consumer-based applications. The probe
server is tied to the consumer's lifecycle and offers two main endpoints:

1. `/readyz`: A readiness probe that checks if any partitions are assigned to the consumer. It returns a success status
   only when the consumer has at least one partition assigned, indicating it's ready to process messages.
2. `/livez`: A liveness probe that checks if any partitions have stalled.

A partition is considered "stalled" if it has not processed a message within a specified time threshold. This threshold
is determined by the `PROSODY_STALL_THRESHOLD` configuration. By default, this is set to 5 minutes, but it
can be customized to suit your application's needs. If a partition is detected as stalled, the liveness probe will fail,
potentially triggering a restart of the application by the orchestration system.

To configure the probe server:

- Set the `PROSODY_PROBE_PORT` environment variable to a valid port number to enable the server. By default, it uses
  port 8000.
- To disable the probe server, set `PROSODY_PROBE_PORT` to 'none'.
- Adjust the `PROSODY_STALL_THRESHOLD` to change the stall detection threshold. For example, setting it to
  "30s" would consider a partition stalled if it hasn't processed a message in 30 seconds.
- If the probe server is enabled, it will start when the consumer is subscribed and stop when it is unsubscribed.

Note: It's important to set the `PROSODY_STALL_THRESHOLD` to a value that's appropriate for your application's
message processing latency. Setting it too low might result in false positives for stalled partitions, while setting it
too high could delay the detection of actual issues.

These endpoints can be integrated with container orchestration systems like Kubernetes to manage the lifecycle of your
application based on its health and readiness status. They provide valuable information about the consumer's state,
helping to ensure robust and responsive Kafka-based applications.

## Timer System

Prosody includes a distributed timer system that allows you to schedule events for future execution. The timer system
supports:

- **Persistent Storage**: Timers are stored in persistent backends (Cassandra or in-memory for testing)
- **Distributed Processing**: Multiple consumer instances can process timers from the same storage
- **Slab-Based Partitioning**: Timers are organized into time-based slabs for efficient retrieval
- **Automatic Cleanup**: Successfully processed timers are immediately deleted; failed timers expire after configurable
  period

### Timer Configuration

The high-level client selects the timer store.

- `MemoryHighLevelClient` stores timers in memory.
- `CassandraHighLevelClient` stores timers in Cassandra.
- **Slab Size**: Configure time-based partitioning with `PROSODY_SLAB_SIZE` (default: 1 hour)
- **Retention**. Set `PROSODY_CASSANDRA_RETENTION` for timers, deferred messages and [pending sends](design/transactional-sends.md#retain-recovery-data). The default is one year.

### Usage in Handlers

Your event handlers can receive timer events through the `on_timer` method of the `FallibleHandler` trait, as shown in
the example above.

## Common Project Tasks

Prosody uses a Makefile to simplify common development tasks. Here are some useful commands:

### Setup

- `make bootstrap`: Install Rust and necessary development tools.
- `make up`: Start Kafka and related services using Docker Compose.

### Development

- `make update`: Update project dependencies.
- `make format`: Format Rust code and TOML files.
- `make build`: Build the project.
- `make check`: Check for compilation errors without building.
- `make check-watch`: Watch for changes and check for compilation errors.
- `make lint`: Run Clippy for linting.
- `make lint-watch`: Watch for changes and run Clippy.

### Testing

- `make test`: Run tests (starts Kafka services first).
- `make test-watch`: Watch for changes and run tests.
- `make coverage`: Generate code coverage report.

### Maintenance

- `make dependencies`: Check for unused dependencies.
- `make reset`: Stop and remove Docker containers and volumes.

### Utilities

- `make console`: Open the Kafka console in a web browser.

### Releases

Release Please opens a release PR from the Conventional Commits on `main`. Merge that PR to publish both crates.

- To publish an existing release again, for example after a fix to the release workflow, run the Release workflow
  from the GitHub Actions tab. Set `retry_version` to the version, such as `0.7.1`. The run builds the
  `prosody-v<version>` tag with the workflow on `main`, and skips crates that are already on crates.io.
- To force the next version, put a `Release-As: x.y.z` line in the body of a squash-merge commit.

## Architecture

Prosody processes Kafka messages with partition-level parallelism while guaranteeing ordered delivery for messages with
the same key.

For a detailed breakdown of the consumer architecture, message flow, and component organization, see
[ARCHITECTURE.md](ARCHITECTURE.md).

## License

This project is licensed under the MIT License - see the [LICENSE](./LICENSE) file for details.
