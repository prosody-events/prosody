# Configuration

Configure Prosody via environment variables or the builder pattern. Builders fall back to
environment variables for unset fields, so you can mix both approaches.

Each setting has one of these units:

- A duration takes a human-readable value such as `100ms`, `30s`, or `5m`.
- A byte size takes a value such as `128 KiB` or `50 MiB`. A bare number is bytes.
- A fraction takes a number from 0 to 1. For example, `0.9` is 90 percent.
- A count is a whole number of items, such as cache entries or retries.

A setting applies to the whole process, unless its description says "per partition".

Prosody checks the settings when it starts. A value that is out of range, a zero duration, or two
settings that conflict stop the startup with an error. A value that does not parse stops the
startup in every mode.

Shared deploy manifests often set a setting that the chosen mode does not read. Prosody then logs
one message at `info` level at startup, and ignores the value. To stop the message, do not set
the setting for services in that mode.

## Core

A client uses one Kafka cluster and one Cassandra cluster. Supply one list of Kafka bootstrap servers.
Use `KafkaCluster::new` for explicit addresses or `KafkaCluster::from_env` to read the environment once.
The producer, consumer, readers and telemetry use that cluster. Configure producer and consumer tuning separately.
Prosody does not compare cluster IDs. All addresses must belong to the same Kafka cluster.

For tests, use `MemoryHighLevelClient` or `KafkaCluster::mock()`.
When you use `KafkaCluster::from_env`, omit `PROSODY_BOOTSTRAP_SERVERS` if `PROSODY_MOCK=true`.
Do not specify Cassandra nodes for mock Kafka.
The client rejects conflicting settings before it connects.

| Environment Variable        | Description                                        | Default      | Consumer | Producer |
|-----------------------------|----------------------------------------------------|--------------|----------|----------|
| `PROSODY_BOOTSTRAP_SERVERS` | Kafka servers to connect to                        | -            | ✓        | ✓        |
| `PROSODY_GROUP_ID`          | Consumer group name                                | -            | ✓        |          |
| `PROSODY_KAFKA_RACK`        | Fetch from a replica in this rack (see [Rack affinity](#rack-affinity)) | - | ✓ |          |
| `PROSODY_KAFKA_CONNECTIONS_MAX_IDLE` | Close a broker connection after this long without traffic (see [Idle broker connections](#idle-broker-connections)) | - | ✓ | ✓ |
| `PROSODY_SUBSCRIBED_TOPICS` | Topics to read from                                | -            | ✓        |          |
| `PROSODY_PARTITION_ASSIGNOR` | Partition assignor to ask the broker for: `range` or `uniform` (see [Partition assignor](#partition-assignor)) | derived | ✓ |          |
| `PROSODY_ALLOWED_EVENTS`    | Only process events matching these prefixes        | (all)        | ✓        |          |
| `PROSODY_SOURCE_SYSTEM`     | Tag for outgoing messages (prevents reprocessing)  | `<group id>` |          | ✓        |
| `PROSODY_SUBSYSTEM`         | This consumer's request and published-state subsystem | - | ✓ |          |
| `PROSODY_MOCK`              | Use in-memory Kafka for testing                    | false        | ✓        | ✓        |
| `PROSODY_LOG`               | Log filter (e.g., `debug`, `prosody=debug`)        | `info`       | ✓        | ✓        |

`scylla` and `opentelemetry` log at `warn` by default. Each `PROSODY_LOG` directive replaces
the default for its target. A bare level below `warn` also applies to `scylla` and
`opentelemetry`.

## Consumer

| Environment Variable             | Description                                          | Default                |
|----------------------------------|------------------------------------------------------|------------------------|
| `PROSODY_MAX_CONCURRENCY`        | Max messages being processed simultaneously          | 32                     |
| `PROSODY_MAX_UNCOMMITTED`        | Max decoded messages in flight across all partitions (1 to 1,024) | derived (see below) |
| `PROSODY_PARTITION_PREFETCH`     | Bytes each partition fetches ahead of its handlers; also the fetch size of one partition (1 KiB to 1 GB) | 128 KiB |
| `PROSODY_FETCH_MAX_BYTES`        | Size limit of one fetch response from one broker (1 MB to 2 GiB less 512 bytes) | 50 MiB |
| `PROSODY_FETCH_WAIT`             | Longest time a broker holds a fetch request that finds no new records (1ms to 59s) | 500ms |
| `PROSODY_TIMEOUT`                | Cancel handler if it runs longer than this; must be above zero and below `PROSODY_STALL_THRESHOLD` | 80% of stall threshold |
| `PROSODY_COMMIT_INTERVAL`        | How often to save progress to Kafka; must be between 1ms and 24h | 1s |
| `PROSODY_POLL_INTERVAL`          | How often to serve Kafka events and store offsets (above zero) | 100ms        |
| `PROSODY_SHUTDOWN_TIMEOUT`       | Shutdown budget per partition; handlers complete freely before cancellation fires near the deadline (above zero). After a transactional batch that cannot finish, Prosody stops the event processing of the partition within this budget, and then starts it again | 30s |
| `PROSODY_STALL_THRESHOLD`        | Report unhealthy if a partition makes no progress for this long (1ms to 24h) | 5m |
| `PROSODY_STATISTICS_INTERVAL`    | How often librdkafka reports client statistics; must be between 1ms and 24h | 5s |
| `PROSODY_PROBE_PORT`             | HTTP port for health checks ('none' to disable)      | 8000                   |
| `PROSODY_FAILURE_TOPIC`          | Send unprocessable messages here (dead letter queue); low-latency mode only | - |
| `PROSODY_SLAB_SIZE`              | Timer storage granularity (at least 1s; rarely needs changing) | 1h           |
| `PROSODY_MESSAGE_SPANS`          | Span linking for message execution: `child` (child-of) or `follows_from`         | `child`       |
| `PROSODY_TIMER_SPANS`            | Span linking for timer execution: `child` (child-of) or `follows_from`           | `follows_from` |

Three settings bound the memory of records that wait for handlers:

- Fetched records take at most two times `PROSODY_PARTITION_PREFETCH` for each assigned partition. A partition can
  also hold one record batch that is larger.
- One fetch response takes at most `PROSODY_FETCH_MAX_BYTES`. It stays in memory until its partitions read their
  records.
- Decoded messages number at most `PROSODY_MAX_UNCOMMITTED`.

If you do not set `PROSODY_MAX_UNCOMMITTED`, Prosody uses the largest of these three numbers, up to 1,024:

- 64
- Two times `PROSODY_MAX_CONCURRENCY`
- Two times `PROSODY_MAX_RUN_LENGTH`, if you set it (see [Key runs](#key-runs))

With the default settings, the value is 64. If you set a value below `PROSODY_MAX_CONCURRENCY`, the consumer logs a
warning when it starts.

A partition that is behind can wait up to `PROSODY_FETCH_WAIT` for its next fetch. So it fetches
`PROSODY_PARTITION_PREFETCH` at least once per wait. A shorter wait shortens this delay, but an idle consumer sends
more fetch requests.

## Producer

| Environment Variable                | Description                                          | Default |
|-------------------------------------|------------------------------------------------------|---------|
| `PROSODY_SEND_TIMEOUT`              | Give up sending after this duration (above zero, or `none`); pipeline mode ignores it and sends without a time limit | 1s |

## Requests

Set these values with environment variables or `PeerConfiguration::builder()`.
An explicit builder value replaces its environment value.

| Environment variable | Default | Why it is needed | What it controls | Validation |
|---|---:|---|---|---|
| `PROSODY_PEER_BIND_ADDRESS` | Automatic | The peer server needs a reachable listener. | The socket address that the peer server binds. | Must be an IPv4 or IPv6 socket address. A network router binds the default interface address on port `9099` when this value is absent. On an unspecified IP address, such as `0.0.0.0` or `::`, the server accepts on every interface and publishes the default interface address of that family. Without `PROSODY_PEER_ADVERTISED_CONNECT`, a held port does not stop startup: the operating system selects a port, and Prosody logs it at the info level. A local router does not select an address. |
| `PROSODY_PEER_ADVERTISED_CONNECT` | unset | Peers on another network need an entry point. | The gRPC connect URI that remote peers use. | Must be a valid gRPC URI. |
| `PROSODY_PEER_NETWORK_NAME` | unset | A shared label identifies peers that can use direct addresses. | The network group used to choose a direct address or advertised endpoint. | Must not be empty when set. |
| `PROSODY_PEER_CACHE_CAPACITY` | 256 | Peer caches need a fixed memory bound. | The entry count for address and channel caches. | Must be greater than zero. |
| `PROSODY_PEER_REGISTRATION_TTL` | 30s | A lease removes dead peers after failures. | The Cassandra TTL and refresh pace for this peer registration. | From 5s through Cassandra's maximum TTL. Subsecond values round up. |

Set `PROSODY_SUBSYSTEM` to make the client answer requests for that subsystem.
Without it, the client consumes messages but does not answer requests. A
requester can target one or more subsystems in either configuration.

With no network name, Prosody always uses each peer's direct address. Equal
network names also use direct addresses. Different network names use only the
advertised connect URI. The response times out if that peer did not publish an
advertised URI.

## Retry

Retry backoff applies in pipeline and low-latency modes. Best-effort mode does not retry.

`PROSODY_MAX_RETRIES` applies only in low-latency mode. It is the count of retries before Prosody sends the message to `PROSODY_FAILURE_TOPIC`.

Pipeline mode retries a transient error without a limit. Deferral lets the other keys of the partition continue while a key waits for its next retry. To give up on a message, return a permanent error from the handler.

| Environment Variable      | Description                      | Default |
|---------------------------|----------------------------------|---------|
| `PROSODY_MAX_RETRIES`     | Low-latency retries before routing to the failure topic (count) | 3 |
| `PROSODY_RETRY_BASE`      | Wait this long before first retry (at least 1ms) | 20ms |
| `PROSODY_RETRY_MAX_DELAY` | Never wait longer than this (at least `PROSODY_RETRY_BASE`). After an outage, a partition can wait this long before it continues. | 30s |

## Deferral (Pipeline Mode)

| Environment Variable              | Description                                       | Default |
|-----------------------------------|---------------------------------------------------|---------|
| `PROSODY_DEFER_ENABLED`           | Enable deferral for new messages                  | true    |
| `PROSODY_DEFER_BASE`              | Wait this long before first deferred retry (at least 1s) | 1s |
| `PROSODY_DEFER_MAX_DELAY`         | Never wait longer than this (at least `PROSODY_DEFER_BASE`) | 24h |
| `PROSODY_DEFER_FAILURE_THRESHOLD` | Disable deferral when the failure rate reaches this fraction (0 to 1) | 0.9 |
| `PROSODY_DEFER_FAILURE_WINDOW`    | Measure failure rate over this time window (above zero) | 5m |
| `PROSODY_DEFER_STORE_CACHE_SIZE`  | Entries in each of the two Cassandra defer store caches of a consumer, one for messages and one for timers. All partitions of the consumer share them. | 8192 |

## Kafka Message Loader (All Modes)

The Kafka message loader is consumer-wide: it serves both deferred-message
reloads and keyed-state message resolution. It reads a message from an
in-memory cache first, then from a Cassandra cache that all consumers of the
group share, and then from Kafka. A deferral or a message-cell write puts the
message in both caches.

| Environment Variable               | Description                                                         | Default |
|------------------------------------|---------------------------------------------------------------------|---------|
| `PROSODY_LOADER_CACHE_SIZE`        | Decoded Kafka messages in the in-memory cache                       | 1024    |
| `PROSODY_LOADER_CASSANDRA_TTL`     | How long the Cassandra cache keeps a message. At least 1 minute.    | 7d      |
| `PROSODY_LOADER_SEEK_TIMEOUT`      | Timeout for Kafka seek operations when loading (above zero)         | 30s     |
| `PROSODY_LOADER_DISCARD_THRESHOLD` | Sequential reads before seeking (rarely needs changing)             | 100     |

## Keyed State

| Environment Variable                 | Description                                        | Default                  |
|--------------------------------------|----------------------------------------------------|--------------------------|
| `PROSODY_STATE_CACHE_DIR`            | Directory that holds the local keyed-state caches. Each consumer uses a fresh subdirectory and removes it when the consumer drops, so the mount needs no persistence. Production deployments **must** set it to a mounted path (e.g. a Kubernetes `emptyDir`). | `<temp>/prosody/keyed-state` |
| `PROSODY_STATE_OWNED_CACHE_SIZE`     | Capacity of the owning keyed-state cache, which is in memory. Keep it well below the memory limit of the process. When memory runs short, a process can stop making progress without being killed, also after an outage ends. Accepts sizes such as `64 MiB` or `500 MB`. | storage-engine default |
| `PROSODY_STATE_MEMTABLE_SIZE`        | Memory budget for the in-memory writes of all assigned partitions together. Each new partition assignment gets an equal share: the budget divided by the partitions the consumer holds or is about to hold, at most 64 MiB. A partition flushes to disk when its writes reach its share and keeps that share until it is revoked, so memory use can exceed the budget after the number of assigned partitions grows. Must be at least 8 MiB. Accepts sizes such as `256 MiB`. | 192 MiB |
| `PROSODY_STATE_READ_CACHE_SIZE` | Capacity of the read-only client's shared read-through cache. Accepts sizes such as `1 MiB`. | `PROSODY_STATE_OWNED_CACHE_SIZE` when set; otherwise 1 MiB |
| `PROSODY_STATE_READ_CACHE_TTL` | Default read-cache TTL for composed readers: how long a `StateReader` may serve a collection's reads from its cache before re-reading the store. A humantime duration (`5s`, `750ms`); `none` disables the inherited default. A descriptor can replace it with `.read_cache(duration)` or bypass it with `.read_cache(ReadCachePolicy::Disabled)`. Reader-only — never affects the owning consumer's writes or a collection's durable TTL. | 5s |

`PROSODY_SUBSYSTEM` names the service's published keyed state. Set it whenever
any collection uses `.published(true)`. Prosody trims the name and refuses a
blank value.

To make a published collection private, change it to `.published(false)` but
keep the collection registered and retain the same subsystem name for one
complete deployment. On startup, Prosody removes the collection from the
routing table. Removing the registration or subsystem at the same time leaves
stale routing information, so readers may continue to discover the collection.

## Deduplication (All Modes)

| Environment Variable             | Description                                         | Default |
|----------------------------------|-----------------------------------------------------|---------|
| `PROSODY_IDEMPOTENCE_CACHE_SIZE` | Dedup cache capacity, in entries, shared by all partitions (at least 1) | 8192 |
| `PROSODY_IDEMPOTENCE_VERSION`    | Version string for cache-busting dedup hashes       | 1       |
| `PROSODY_IDEMPOTENCE_TTL`        | TTL for dedup records in Cassandra. At least 1 minute. | 7d |

## Cassandra

Persistent storage for timers, deferral, deduplication, and keyed state. It is not needed when `PROSODY_MOCK=true`.

| Environment Variable           | Description                        | Default |
|--------------------------------|------------------------------------|---------|
| `PROSODY_CASSANDRA_NODES`      | Servers to connect to (host:port)  | -       |
| `PROSODY_CASSANDRA_KEYSPACE`   | Keyspace name                      | prosody |
| `PROSODY_CASSANDRA_USER`       | Username                           | -       |
| `PROSODY_CASSANDRA_PASSWORD`   | Password                           | -       |
| `PROSODY_CASSANDRA_DATACENTER` | Prefer this datacenter for queries | -       |
| `PROSODY_CASSANDRA_RACK`       | Prefer this rack for queries; needs `PROSODY_CASSANDRA_DATACENTER` (see [Rack affinity](#rack-affinity)) | - |
| `PROSODY_CASSANDRA_RETENTION`  | Retain timers, deferred messages and [pending sends](design/transactional-sends.md#retain-recovery-data). Minimum 1 minute. | 1y |

## Rack affinity

Traffic between racks or availability zones costs more and adds latency. Two settings keep reads
in the consumer's own rack:

- `PROSODY_KAFKA_RACK` becomes librdkafka's `client.rack`. The consumer and its message loader
  then fetch from a replica whose `broker.rack` has the same value (KIP-392). The brokers must
  set `replica.selector.class` to `org.apache.kafka.common.replica.RackAwareReplicaSelector`.
- `PROSODY_CASSANDRA_RACK` sends queries to nodes in this rack of
  `PROSODY_CASSANDRA_DATACENTER`. Set the datacenter too. A rack without a datacenter stops
  the startup with an error.

A value must equal the rack name that the brokers or the Cassandra nodes use. Kafka and
Cassandra can name the same zone differently, so the two settings are separate. Some cloud
providers give one zone a different name in each account. Name racks by a zone ID that is the
same in every account.

When no replica or node is in the rack, Prosody reads from other racks with no error. A
follower replica serves a record only after the leader's high watermark includes it, so a
fetch from a follower can add a small delay.

Each rack setting also has a `_FILE` form, for example `PROSODY_KAFKA_RACK_FILE`. It names a
file that holds the value, which Prosody reads once at startup. Use it when a setup step finds
the rack after the process environment is fixed. The plain variable has priority over the file.
Prosody trims the value from either source. A blank value or `none` means no rack.

## Idle broker connections

Some networks drop an idle TCP flow without notice. EC2 connection tracking on Nitro v6
instances, NAT gateways, and Network Load Balancers drop it after 350 seconds. Azure drops it
after 240 seconds. A request on a dropped flow gets no reply. librdkafka waits for
`socket.timeout.ms`, 60 seconds by default, and then connects again. A producer send that waits
for delivery waits the same time.

Prosody turns on TCP keep-alive for every broker connection. The host kernel sends the probes,
at the interval in its `net.ipv4.tcp_keepalive_time`, `tcp_keepalive_intvl`, and
`tcp_keepalive_probes` settings. librdkafka cannot set that interval. A probe interval below the
network's drop time keeps each flow open. Kubernetes can set these values for each pod with
`securityContext.sysctls`. At the Linux default of 2 hours, keep-alive has no effect.

When you cannot tune keep-alive, set `PROSODY_KAFKA_CONNECTIONS_MAX_IDLE`. The client then
closes a broker connection after that long without traffic, and connects again when it needs
that broker. Set it below the network's drop time, for example `230s` for a 350-second or a
240-second limit. The value must be between 62s and about 24 days. A shorter limit can close a
connection that waits for a reply.

The consumer, the producer, and each client that they create use the limit. An admin client
uses it only when the admin configuration comes from its builder. `AdminConfiguration::new`
sets no limit.

## Partition assignor

The broker assigns partitions to the consumers of a group (KIP-848). Each consumer asks for an
assignor by name:

- `uniform` gives each consumer an equal count of partitions, and moves few partitions when a
  consumer joins or leaves. It ignores topics, so one consumer can get most of the partitions of
  a busy topic and do much more work than the others.
- `range` gives each consumer an equal share of the partitions of each topic, so the work of
  each topic spreads evenly. It moves more partitions when a consumer joins or leaves, because a
  new consumer process gets a new member id. Each moved partition loads its state again on the
  new consumer.

If you do not set `PROSODY_PARTITION_ASSIGNOR`, a consumer of two or more topics uses `range`.
A consumer that subscribes to a pattern also uses `range`, because the pattern can match many
topics. A topic that starts with `^` is a pattern. A consumer of one topic uses `uniform`. With
one topic, both give the same balance, so `uniform` is better. The start log of each consumer
states the assignor, and whether Prosody chose it.

When the consumers of a group ask for different assignors, the broker uses the one that most of
them ask for. So a deploy that changes the topic count of a group changes its assignor when
most consumers run the new version. That change moves partitions once.

The broker must list the assignor in its `group.consumer.assignors` property. Kafka lists both
by default.

## Telemetry

Publishes message, timer, and producer lifecycle events to a Kafka topic:

| Environment Variable        | Description                                | Default                  |
|-----------------------------|--------------------------------------------|--------------------------|
| `PROSODY_TELEMETRY_ENABLED` | Enable the telemetry event emitter         | true                     |
| `PROSODY_TELEMETRY_TOPIC`   | Kafka topic to publish telemetry events to (not empty) | prosody.telemetry-events |

The emitter is disabled automatically when `PROSODY_MOCK=true`, regardless of
`PROSODY_TELEMETRY_ENABLED` — mock mode opens no real broker connection.

## Monopolization Detection (Pipeline Mode)

| Environment Variable                | Description                            | Default |
|-------------------------------------|----------------------------------------|---------|
| `PROSODY_MONOPOLIZATION_ENABLED`    | Enable hot key protection              | false   |
| `PROSODY_MONOPOLIZATION_THRESHOLD`  | Max handler time as a fraction of the window (0 to 1) | 0.9 |
| `PROSODY_MONOPOLIZATION_WINDOW`     | Measurement window (above zero)        | 5m      |
| `PROSODY_MONOPOLIZATION_CACHE_SIZE` | Max distinct keys to track (count)     | 8192    |

## Fair Scheduling (All Modes)

| Environment Variable               | Description                                                      | Default |
|------------------------------------|------------------------------------------------------------------|---------|
| `PROSODY_SCHEDULER_FAILURE_WEIGHT` | Fraction of processing time reserved for retries (0 to 1)        | 0.3     |
| `PROSODY_SCHEDULER_MAX_WAIT`       | Messages waiting this long get maximum priority (above zero)     | 2m      |
| `PROSODY_SCHEDULER_WAIT_WEIGHT`    | Priority boost for waiting messages (higher = more aggressive)   | 200.0   |
| `PROSODY_SCHEDULER_CACHE_SIZE`     | Max distinct keys to track (count)                               | 8192    |

## Key runs

While a handler processes a message, later messages with the same key wait in a queue. A run is a set of queued
messages with the same key that Prosody processes together. Prosody still calls the handler once for each message, in
order. Prosody saves the keyed-state changes and the offsets of the whole run together.

A batch object holds the work that a handler gives to another system, such as rows to insert. Its flush covers the whole
run. When a call fails, or the work of the run fails to save, Prosody processes each message of the run again, one at a
time.

Use runs when one key gets a backlog and each message costs a fixed amount of I/O.

| Environment Variable     | Description                            | Default |
|--------------------------|----------------------------------------|---------|
| `PROSODY_MAX_RUN_LENGTH` | Max records in one run, from 1 to 512  | Half of `PROSODY_MAX_UNCOMMITTED` |

A run takes only the records that already wait, up to `PROSODY_MAX_RUN_LENGTH`. For example, with a value of 32 and
80 messages queued for one key, Prosody processes runs of 32, 32, and 16. A record that deletes the key (an excise
record) joins a run as a message does. A run ends before a timer. A message that requests a response can be at any
position in a run. Prosody holds its response, and sends it with the other held sends of the run, at least once. The
response therefore leaves at the end of the run or at a `commit()`, not when its own call returns. A requester that
waits for a response in a long run waits longer. A run also ends after a call that brings a batch object to its
`max_size` or its `max_messages`. A run also ends when the next call could take the run past half of
`PROSODY_TIMEOUT`.

If you do not set `PROSODY_MAX_RUN_LENGTH`, the run length is half of `PROSODY_MAX_UNCOMMITTED`, and at least 1. With
the default settings, this is 32. If you set it, `PROSODY_MAX_UNCOMMITTED` must be at least two times the run length, or
the consumer does not start.

The value 1 turns runs off. A larger value lowers the cost of saving and flushing for each message of a key with a
backlog. A failure then makes Prosody process more messages a second time.

`PROSODY_MAX_UNCOMMITTED` is the most messages that a consumer can hold before it commits them. A run needs room for its
own messages and for the messages that wait behind it. So `PROSODY_MAX_UNCOMMITTED` must be at least two times the run
length. If it is lower, the consumer does not start. If you do not set it, Prosody chooses a value that obeys this rule.
`PROSODY_MAX_UNCOMMITTED` is never more than 1,024, so a run length above 512 does not start.

This release migrates each partition to timer segment version V5 when a consumer takes the partition. An older release
cannot process a V5 partition. During a rolling deploy, an older consumer that gets such a partition retries until the
deploy replaces it.

In pipeline mode, monopolization detection checks each run once, before its first call. When the key is over the
threshold, Prosody splits the run and processes each message alone. Prosody then checks each message. Direct mode always
processes each message alone.

## Topic Creation

For creating Kafka topics programmatically:

| Environment Variable               | Description                            | Default         |
|------------------------------------|----------------------------------------|-----------------|
| `PROSODY_TOPIC_NAME`               | Topic to create                        | -               |
| `PROSODY_TOPIC_PARTITIONS`         | Number of partitions                   | broker default  |
| `PROSODY_TOPIC_REPLICATION_FACTOR` | Number of replicas per partition       | broker default  |
| `PROSODY_TOPIC_RETENTION`          | Delete messages older than this        | cluster default |
| `PROSODY_TOPIC_CLEANUP_POLICY`     | Cleanup policy (delete, compact, both) | cluster default |
