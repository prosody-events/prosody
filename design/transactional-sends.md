# Publish Kafka records after keyed state commits

**Proposal** · [Implementation](https://github.com/prosody-events/prosody/issues/161) · [Verification](https://github.com/prosody-events/prosody/issues/172)

A handler can update a collection and send a notification about the change.
If the notification arrives too soon, a consumer can read stale state.

**Guarantee.** A `read_committed` consumer can
see a transactional send only after Prosody finishes every state
promotion in its batch. State can become visible before Kafka publishes.
Readers can see later changes. Kafka and Cassandra share no snapshot.

**Topic deletion and recreation are out of scope.** Operators must keep
each topic and its partitions intact until all pending work drains.
Prosody cannot detect a replacement topic with the same name.

**One decision controls recovery.** Before the decision write starts,
a failed attempt can abort and retry. Once the store saves the decision, the owner
must finish the entire batch. It cannot restore a member or rerun its
handler to reconstruct output. An uncertain write stops dispatch until
the owner resolves the decision.

**Cost on success.** Stage state and send records in parallel. Send each
payload once per successful flush. A retry of the current call after a
[context commit](#context-commits) can produce another flush.
Save the decision in [`pending_sends`](#pending-sends).
Add no recovery topic, lightweight transaction or per-batch read. Count only
logical operations in addition to normal state and deduplication work.

| Work | Kafka transactions | Extra decision writes |
| --- | ---: | ---: |
| Ordinary sends or a flush with no held sends | 0 | 0 |
| One isolated transactional batch | 1 | 2 |
| B consecutive batches on one source partition, then idle | B | B + 1 |

The last write sets `recovery_data` to empty bytes. Every partition
assignment adds one direct read of the row, including ordinary inputs.
It adds one clear when the row exists or the input is selected.
Count [one-time migration writes](#one-version-for-every-segment)
separately. Each producer initializes once.
Kafka also writes transaction markers.
The counts exclude protocol requests, replication and retries.

The decision grows with the number of runs, collections, destinations
and outputs. Its size does not depend on payload size. A larger batch
shares one decision and commit across more calls. It can also delay
visibility until the slowest member finishes.

## Why the decision precedes promotion

A handler can update two collections and send a notification for each.
If a consumer receives either notification too early, it can read old
state. A retry can also produce different output. For example, a handler
that already deleted a key might skip the tombstone on retry.

Suppose Kafka acknowledges a tombstone at offset 42. [Settlement](../src/consumer/middleware/settle/mod.rs)
currently promotes state before it writes the final dedup ID. A crash
between those steps loses the address. A new owner can recover the input
ID from state. It cannot derive offset 42.

An acknowledged offset identifies a record. It does not prove that Kafka
committed the transaction. The [librdkafka transaction API][producer]
does not let a new producer commit a previous producer's transaction
by offset or transactional ID.

Record the output addresses while every change is still provisional.
The decision tells the owner **what it must finish**. Only the existing
[collection markers](../src/state/marker/mod.rs) tell readers which
state has committed. Consumers of the output never consult the writer’s `pending_sends` row.

## Choose which handlers send transactionally

Select **input topics** on the [consumer builder](../src/consumer/config/mod.rs).
Suppose the handlers for `orders` and `returns` both send to `notifications`.
This example enables transactional sends only for `orders`.

```rust
builders.consumer
    .subscribed_topics(vec!["orders".to_owned(), "returns".to_owned()])
    .transactional_sends_from_topics(vec!["orders".to_owned()]);
```

An empty list is the default. All new sends then stay ordinary.
Selection never changes [migration or recovery](#one-version-for-every-segment).
The list never adds a subscription. A destination never selects the mode.

- Include held sends and excises for each selected input. Deferred
  messages, timers and context commits use their source partition's rule.
- Direct sends, replies, timer mutations, failure topics and user batch
  effects stay outside the transaction. Keep their existing retry rules.
  Keep application checks for gaps and newer versions.
- Require `Mode::Pipeline`, a producer and one Kafka cluster. Reject
  unknown inputs, duplicates and patterns in the selection.
- Require [`ReadCommitted` collections](../src/state/registry/definition.rs)
  without a data TTL. [Retain recovery data](#retain-recovery-data) for the longest outage you must support.

**Producer concurrency.** Set `max_concurrent_transactions` on the same
builder to cap concurrent transactions per client. The default is **2**.
Use **1** to serialize them. Accept a positive `u16`. Use
`PROSODY_MAX_CONCURRENT_TRANSACTIONS` as the environment default.
This limit never enables transactions.

**Choose the call limit.** Keep the default of 1,024 unless one handler
call needs more records. For example, an import can contain 5,000 orders.
If the handler sends one record per order, set the limit to 5,000.

```rust
builders.consumer
    .transactional_sends_from_topics(vec!["orders".to_owned()])
    .max_transactional_sends_per_call(5_000_usize);
```

Set the same limit on every owner. Choose a value from 1,024 to 16,384.
Count each `context.send()` and `context.excise()`, even for the same key.
A [context commit](#context-commits) publishes its own records and leaves
the count intact. In this example, record 5,001 fails the attempt.
Prosody retries the input. Earlier successful commits still stand.

A higher limit does not reserve space for the records at startup.
Calls above 1,024 records run alone and can delay other partitions
that share the queue. The target for small calls stays at 1,024.

Before activation, call `transactional_send_limits()` on the consumer
configuration. Use `check_call()` for the largest expected record count,
output size and number of destination topics. The 8 MiB limit includes
keys, values and headers before compression. Use `check_decision()` to
verify that the source key and other metadata fit the recovery record.

**Use the same rules with every store.** Memory and Cassandra run the
same validation, decision, promotion, recovery and error paths. Never
disable a feature or skip a check because a store uses memory. Run the
same cases on both. To test reassignment, give the next owner the same
memory stores. A process exit loses those stores.

## Read mixed traffic

Use `read_committed` on the [consumer](../src/consumer/wiring/runtime.rs)
and on external readers that process new events. Topic selection controls
only new sends.

The [Kafka loader](../src/loader/kafka/mod.rs) uses `read_uncommitted`
for exact offsets. Deferral and keyed state use offsets from records the
consumer already delivered. Recovery can also request the original bytes
of a record that Kafka aborted.

[Kafka][isolation] delivers ordinary records and committed transactional
records in partition order. It skips aborted records. An open transaction
delays later records on that partition, including ordinary records.
Keep the existing source offset commits separate from output transactions.

## Create transactional producers on demand

Share one [Deadpool][pool] pool per client for new transactional sends
and recovery resends. Keep a producer configured for each pending decision.
With an empty selection, only a recovery resend checks out a producer.
Use `max_concurrent_transactions` as `PoolBuilder::max_size`.
Reuse the [client's producer configuration](../src/high_level/construction.rs)
for its members. Ordinary sends always use the existing producer.
[rust-rdkafka][rust-producer] requires every send on a transactional
producer to join a transaction.

Start with zero members. Only a batch with transactional sends or a
recovery resend requests a producer. Use [`QueueMode::Lifo`][lifo]
to reuse the most recently returned producer first. This lets other
members expire after a burst. Create a member if none is available
and the pool has capacity. Otherwise wait for a lease.

Give each new member a unique `transactional.id`. Initialize it with
`init_transactions` before its first use. Keep the [ordinary pipeline's
unlimited delivery timeout](../src/producer/config/mod.rs) off these
producers. Let [librdkafka][librdkafka-config] derive the delivery
timeout from a finite `transaction.timeout.ms`. Never fall back to
ordinary sends after an error.

**One lease covers one whole transaction.** Keep transaction methods
internal to the [consumer](../src/consumer/mod.rs). Allow one request per
source partition at a time. Check ownership again after checkout.
Move the producer out of its [pool slot][object] before calling
`begin_transaction`. Return a private handle that owns both. Require
that handle for every transactional send.

Commit and abort consume the handle. The partition task owns completion
even if a caller cancels its wait. Return the producer only after
confirmed commit or abort. Release the lease before source retirement.
On interruption the slot stays empty. Make [recycle][recycle] reject it
locally. Never reuse an unresolved producer.

### Release idle producers

Record a monotonic timestamp when a producer returns to its slot.
Every minute, run [`Pool::retain`][retain] once per client with a pool.
Remove empty slots and producers idle for at least five minutes.
The pool can shrink to zero. Keep the configured maximum unchanged.

Only idle slots participate in the scan. Compare timestamps under the
pool lock. Drop removed producers outside the lock on a blocking thread.
Wait for cleanup before the next scan. Stop the task on client shutdown.

## Normal operation

**Skip transactions for runs without sends.** Use the existing
[`sends.is_empty()` check](../src/batch/held/mod.rs) at each flush,
including a context commit. Only the nonempty branch can request a
transaction. A tombstone counts as a send. Replies and timer changes
alone keep the ordinary path.

If no run has sends, omit the transaction batch entirely. Skip pool checkout,
transaction coordination and decision I/O. Keep ordinary state
promotion, deduplication and source commits. In a mixed group, exclude
independent runs without sends. Keep each key run intact if any call
in that run sent a record.

A key run contains consecutive calls for one key. A batch contains
one or more complete key runs from one source partition.
This keeps the decision in one segment row.
A single call counts as one run. A clean run has no state to promote.

Request a lease when the first run has sends. Stage state and run
independent work during checkout. After checkout, take the ready runs
that fit. Never wait to fill a batch. Freeze membership before the first
send. Keep one entry per key and preserve send order within each run.

### Batch limits

**Required outcome.** With the larger limit, one handler call can update
state and send 16,384 small records with distinct keys. One decision
covers all outputs. One Kafka transaction publishes them. A broker
abort requires a new transaction for the whole batch.

The **target** limits how much work Prosody combines. The **call limit**
bounds one call that runs alone. Both default to 1,024 records, 8 MiB
of output and a 64 KiB decision. A larger call never raises the target.

Resolve one set of limits per client. Let R and S denote the configured
record count and output bytes per call. Use checked arithmetic. Reject
unsupported settings before activation. Never round a request down.

| Scope | Effective limit |
| --- | --- |
| Ready runs per source partition | The smaller of 64 and the resolved [max_uncommitted](../src/consumer/config/startup.rs) |
| Combined work | 1,024 records, 8 MiB and a 64 KiB decision |
| One call | R records and S bytes |
| Queued and in-flight outputs per client | `max(8192, R)` records and `max(64 MiB, S)` bytes |
| Distinct destination topics per transaction | 32 |
| One decision | 64 KiB plus 32 bytes per record allowed above 1,024 |

The 8 MiB limit applies even at 16,384 records. Only the
[integrated measurements](#verify-large-calls) use a 16 MiB byte limit.

Count the key, nullable value and all header names and values before
compression. Include tombstones and framework headers. Measure each
held record once. Reuse the counts for grouping and reservation.
The header allowance must cover what the producer writes.
Enforce individual producer and broker limits independently.

Each pointer uses 32 bytes, including an eight-byte offset. With a limit
of 16,384 sends the decision can use 557,056 bytes. The pointers leave
32 KiB for source identities, destination names, stages and other metadata.
Derive the pointer width from the codec. Count the entire
[encoded decision](#decision-format) before allocation.
Replacing every offset with its largest value must preserve the size.

#### Keep a call intact

Use one admission rule for live and deferred messages, timers and
context commits. First check the call alone. Then check the combined
size, including the distinct destinations. Use the actual call boundary.
A context commit can have no completed message IDs.

| Result | Action before the first send |
| --- | --- |
| The call cannot fit alone | Reject the attempt before the decision. Retry the whole call with backoff. |
| The call fits alone but exceeds a target | Finish the earlier prefix first. Run this call alone. Close the batch to further joins. |
| Only the combination exceeds a target | Finish the current batch. Leave the next run queued. |
| The combination fits | Add the complete run. |

Use the existing split rule for a provisional run that crosses a target.
Cut only between calls. Restore the attempt before replay if necessary.
Never let later work pass the call. Never split its outputs, add an
implicit context commit or fall back to ordinary sends.

Represent these outcomes as alternatives. Carry the checked size with
admitted work. Only admitted work can reserve capacity.
Use the same prepare, decision and recovery paths for every
size. If staging reveals excess metadata, abort before the decision.
Restore provisional state. Retry a smaller group only if its individual
calls fit. Never retry a decided handler.

#### Bound memory before checkout

- **While the handler runs**, check each [send and excise](../src/batch/context.rs)
  synchronously. Stop retaining records at the call limit. A size error
  fails that call even if the handler ignores it. Discard its counts
  with its work. Bound each attempt by one prefix within the target
  plus the current call. Count attempts between calls and in waits
  against [input](../src/consumer/config/mod.rs) and
  [timer](../src/timers/uncommitted/mod.rs) permits. A scheduler permit
  covers only one call.
- **At admission**, reserve records and bytes for the whole run before
  checkout. Charge actual use. Never reserve the maximum for each small
  call. Block new admissions at capacity. Let earlier work drain. Never
  wait for space with a lease. Never hold capacity for one run while
  waiting for another to join.
  Release capacity when the records leave, including on cancellation.
- **During recovery**, bound concurrent batches before copying raw
  records. Check cumulative bytes before each copy. Keep the bound
  until the last copy leaves, including while a resend waits for capacity.
  Reserve the resend once. Preserve the decision on incompatible data.
  Never truncate a batch.

Account separately for producer buffers, delivery reports and decisions.
Keep [record ID counts](../src/batch/held/mod.rs) inline for a few keys.
For many keys, index the existing counts within the call. Preserve the
same send positions across retries and explicit commits. Release the
index at the end of the call.

### Execution order

| Step | Concurrent work | Required order |
| --- | --- | --- |
| Prepare | Send with [`acks=all`][acks] while keys stage state and run other batch work. Keep all deliveries in flight within the limits. | Require valid offsets, complete stages or clean results, and final success from every member. |
| Decide | Save all pointers in one decision write. Other keys can prepare their next runs. | Wait for the decision write before any promotion. |
| Promote | [Promote](../src/state/session/sealed/mod.rs) independent keys and collections concurrently. Start each promoted run's dedup writes as soon as its state finishes. | Wait for all collection writes and section clears before requesting Kafka commit. |
| Publish | Commit Kafka while outstanding dedup writes finish. | Resolve Kafka success before retiring any source. |
| Retire | Finish dedup and retire independent runs concurrently. Return the producer immediately after Kafka commit. | Each source waits for its required IDs. Retire the batch before the next decision or clear on its segment. |

Start by [enqueuing in call order](../src/batch/held/send.rs). Never
wait for one acknowledgment before enqueuing the next send when space
is available. Map each delivery report back to its original slot. A
slow report must not reorder pointers or repeated keys.

Reuse the [state concurrency limits](../src/state/mod.rs). Share a
bounded work budget across the batch. Avoid a task per record or a
separate full budget per key. Keep [marker writes](../src/state/cassandra/cell/store.rs)
in order. Independent chunks between markers can run together.

Keep the [existing dedup rules](../src/consumer/middleware/settle/sources.rs).
For a promoted run, write IDs concurrently. For a clean run, wait for
Kafka success and write IDs in input order. Commit sources in order
within each run. An ID suppresses handler replay. It never proves Kafka
publication. A crash with every ID present still requires recovery.

Keep the [parallel attempt work](../src/batch/tables.rs). The
[outbox](../src/producer/outbox.rs) must return delivery coordinates
to the partition task. Return delivery results to each attempt before
waiting for its final settlement. Otherwise the attempt and the task
can wait for each other. Start promotion only from a successful final
settlement. Keep the source guards and session permits until retirement.

Never hold a lease while waiting for another batch to obtain a producer.
Keep batch mergers within one transaction or flush separately.

### Handle failures at the decision boundary

A failed member aborts the whole Kafka transaction before the decision.
Abort Kafka while outstanding stage calls finish. Restore independent
keys concurrently after those calls stop. Wait for both cleanup paths
before retry. Retry transient failures under the existing policy.
Keep permanent rejection local to the failing input. Retry unaffected runs.

A rejected stage with sends fails preparation even for a single call.
Once the decision write starts, [resolve any uncertainty](#one-writer-per-segment).
After the decision, never return a failure to handler retry.

| [librdkafka result][producer] | Action |
| --- | --- |
| Retriable commit or abort | Retry the same operation on the same producer. Keep the lease. |
| Abort required | Abort the whole transaction. After a decision, preserve the decision and recover the batch. |
| Fatal error or unresolved outcome | Discard the producer. Recover the affected partition from the saved decision. |

Bound each blocking call and keep it off Tokio workers. A caller timeout
cannot release a lease while a blocking call still uses the producer.
If a transaction expires before the decision write, abort it. Each
member joins a fresh transaction with its staged work.

If a step fails after the decision, keep later events behind it. Prosody
replaces the partition worker and recovers the decision before dispatch.
The consumer keeps its Kafka assignment. Resume after the last contiguous
commit, or at the first record read if no offset committed.

### Context commits

A [whole context commit](../src/state/session/checkpoint.rs) follows the
same decision rule. Its [flush ticket](../src/batch/attempt.rs) precedes
staging today. Return delivery coordinates with the ticket so the
checkpoint can stage. Save the decision before inline promotion.
Publish before returning success. Retire only earlier completed calls.
The current call can run again. If it repeats the send, consumers can
receive the same logical output twice. A context commit gives at-least-once
delivery across retries of that call. Recovery must still finish the
original decision without another handler call.
Reject a collection commit with held sends before it takes work.
Count sends across explicit commits in the same call. A later rejection
cannot undo an earlier successful commit.

## Deduplication and ownership

The decision tells the owner which batch to finish. A message dedup ID
prevents another handler call after settlement. Keep these records separate.

### Pending sends

Create a separate Cassandra table for work that Prosody must finish
after an interruption. Use the existing keyspace. Register
`TABLE_PENDING_SENDS` with the [migration loader](../src/cassandra/migrator/loader/mod.rs).

```cql
CREATE TABLE pending_sends (
    segment_id uuid PRIMARY KEY,
    recovery_data blob
);
```

Each [segment ID](../src/segment/mod.rs) identifies one input topic,
partition and consumer group. Use the existing UUIDv5 for that segment.
Keep the batch ID inside the record. A segment has at most one batch
that Prosody must finish.

**How to read the row.** Check
`recovery_data` for the affected segment. A nonempty value can also
mean that the owner still has work in progress. It does not prove a failure.

| Value on a V6 segment | Meaning | Action |
| --- | --- | --- |
| Missing row or empty bytes (`0x`) | No saved batch needs recovery. | The owner can admit new work. |
| Valid nonempty record | Kafka may already have committed the batch. | Let Prosody [recover the batch](#recovery-before-dispatch). Never resend it manually. |
| Null value, damaged record or unknown format | Prosody cannot determine what remains. | Prosody stops dispatch for this segment and raises an alert. Preserve the evidence. |

Never delete or reset a row to resume service. Apply the same
[assignment rules](#one-version-for-every-segment) to both stores.

Apply [Cassandra retention](#retain-recovery-data) to each write.
Clearing a decision overwrites it with empty bytes. Keep the
[deduplication table](../src/cassandra/migrations/20260424_deduplication_unified_compaction.cql)
and its TTL unchanged.

### Decision format

Encode the decision directly into one buffer of the exact size. Use a
versioned binary format with fixed-width offsets. A replacement offset
must fit even when the original decision fills the [limit](#batch-limits).
Check lengths and counts before allocation. Apply the same validation
when you create or decode a decision.

| Scope | Store in the versioned blob |
| --- | --- |
| Batch | Batch ID and dedup version |
| Each distinct destination | Topic name |
| Each run | Source key, source identities to retire, stage ID and actual staged collections, or an explicit clean result |
| Each output of that run | Topic index, partition, offset and fingerprint of the existing record ID, in call order |

Keep the [run IDs](../src/state/marker/run/mod.rs), deferred identity
override and original timer identity with its tag. Include collections
with only clears. Store no cell values or payloads. Reuse the existing
[record ID](../src/producer/mod.rs). Add no headers or payload hash.
Keep every pointer, including repeated keys and tombstones.

### One writer per segment

Use the existing [partition ownership](../AGENTS.md).
For Cassandra, use the [existing session](../src/cassandra/mod.rs) at
`LOCAL_QUORUM` in the same data center. [Quorum overlap][quorum] covers
acknowledged writes. Let the driver assign timestamps. Await each update
before issuing another.

**Skip intermediate clears.** Once Kafka commits A, B can prepare while
A retires. Keep A's pointers until A retires and B finishes preparation.
Replace A with B in one update. Never promote B before that update
succeeds. If A fails to retire, abort B and recover A. If B fails to
prepare, finish A and retry eligible work. When the queue drains, write
an empty blob. Never clear unfinished work on shutdown.

**Unknown write outcome.** Stop dispatch on this segment. Retry the
same bytes to a known result while ownership holds. This applies to
decisions, replacement offsets and clears. Cancellation after a write
starts follows the same rule. Never infer failure from a timeout.

A crash before acknowledgment can leave a [partial write][repair].
No promotion or Kafka commit can start on that attempt. If the owner
cannot establish the decision under the existing handoff rules, stop
and preserve the evidence. Unless the row expired, an idle quorum read
proves that no decision was acknowledged, so the next owner can clear the
row.

## One version for every segment

[Segment version](../src/timers/store/mod.rs) V6 tells each owner to
check for pending sends. The version survives an idle period of any length.
Create or upgrade every segment to V6 on acquisition. Use the same path
for memory and Cassandra, even when the selection is empty.

1. Finish earlier migrations under exclusive ownership. Read the row
   directly once. Bypass the [deduplication cache](../src/consumer/middleware/deduplication/cassandra/mod.rs).
2. Validate the row. Treat absence as idle. Stop on a failed read or
   invalid data. Never create a row for an ordinary input.
3. Raise the segment to V6 if necessary. Never lower the version.
4. Pass the result to [recovery](#recovery-before-dispatch) without a
   second read. Admit new work only after the segment is idle.
5. Clear an idle row before admission when the row exists or the input is
   selected. A decision write with an unknown outcome can become visible
   after the read. The later clear replaces it.

## Recovery before dispatch

Recover in [`run_partition`](../src/consumer/partition/runtime.rs) after
timer acquisition and before [admission](../src/state/manager/admission.rs),
dedup filtering or dispatch. Ordinary admission can restore provisional
state when no collection has committed. That would destroy a decided batch.

On revocation, cancel the partition's wait for a producer. Drain active
work under the ownership contract before handoff. Never reuse another
client's `transactional.id` to recover a partition. [librdkafka][producer]
could fence that client during a transaction for another partition.

1. Use the [assignment result](#one-version-for-every-segment).
   An idle segment needs no transactional producer. Finish a saved batch
   even if its input leaves the selection. If the owner lacks a required
   capability, preserve the decision and stop admission.
   Apply fixed format ceilings before allocation. A smaller grouping
   target must never invalidate a stored decision. Keep the original
   membership. Never apply the grouping rule during recovery.
   Validate the decision version, destination names and partitions.
   Preserve the decision until all sources retire.
2. [Prove the outcome](#prove-the-kafka-outcome) without a lease.
   After a crash, recovery may have to wait for Kafka to abort the
   transaction after its [timeout][librdkafka-config]. Elapsed time alone cannot
   prove an abort.
3. If Kafka committed, skip directly to retirement. A commit proves
   the owner finished all promotions before the commit request.
4. Otherwise, finish the matching stages. If no record survives, skip
   the transaction and retire the sources.
5. Resend surviving records in their original order. Keep their destination
   partitions, keys, nullable payloads, headers and record IDs. Save the
   replacement offsets before requesting commit. Keep every source even
   if a run lost all its records.
6. Repeat retirement idempotently across independent keys. Complete
   missing dedup IDs and retire only matching timer attempts. Preserve
   the order of attempts at the same timer coordinate. Leave offsets to the
   [contiguous tracker](../src/consumer/partition/offsets/mod.rs).
   Never advance past an unfinished input. Clear the decision last.

### Finish a decided stage

The decision proves that all [stage writes](../src/state/session/stage.rs)
succeeded. Transactional collections have no data TTL. Cassandra normally writes
commit evidence, applies the changes and removes the staged marker in
[one batch](../src/state/cassandra/cell/batch.rs). If the changes exceed
the batch limits, these steps run separately.
Commit evidence can expire before the decision.

For each matching stage, finish the remaining provisional cells and
section clears. Reject a provisional cell from another event. If an
older commit marker remains, promotion cannot have started. Require
the complete stage in that case.

If both markers are absent, promotion finished and its evidence expired.
This rule requires intact keyed state. Never restore a subset of the
tables. If all outputs disappeared, a later event can already own the
key. Leave unrelated stages alone.

### Prove the Kafka outcome

Recovery uses the existing [loader](../src/loader/kafka/worker.rs).
It bypasses the caches and inspects the bytes before decoding.
One poll thread serves all requests.

- Check visibility with a private `read_committed` Kafka handle.
  Kafka sets isolation per handle. An open transaction keeps the check
  pending. A slow read keeps its progress.
- Verify each exact offset and record ID. A later record or a valid
  position past the offset proves a gap. An empty poll proves nothing.
  If retention removed even the last marker, the log start proves which
  offsets Kafka removed.
- For a gap, use the loader's `read_uncommitted` handle to check the
  full log. Resend only records that survived an abort.
- Log an error for each record absent from both views. Skip that record.
- Stop on conflicting identities or a mix of committed and aborted records.

Group offsets by destination partition. Read adjacent offsets in one
pass and restore call order from the saved slots. A retired batch can still
occupy the row while another key stages new work.

Complete the reads before opening a replacement transaction.

## Retain recovery data

Set `PROSODY_CASSANDRA_RETENTION` longer than the longest expected
interruption, including recovery time. The default is one year. Each
write to `pending_sends` uses that TTL. An expired decision looks like
an idle partition. After expiry, recovery can lose sends or leave only
some state changes in place.

Keep [destination records][topic-configs] for the same period. Account
for size limits and [compaction][manager]. Prosody reads the records
directly. It needs no permission to inspect topic settings.

Keep each destination topic and partition intact. Keep one ordered writer per compacted
destination key. A late tombstone could erase a newer writer's value.

## Feature composition

In the [independent review](../DELIVERY.md#feature-composition), trace one
held send across two collections. Can recovery repeat a decided handler,
publish before the last promotion or retire a source before Kafka success
and its required IDs? Trace both sides of the decision on both stores.
Include one large call between small calls. Verify the original order,
one decision for that call and full recovery after a broker abort.
Trace an upgrade with an empty selection. Interrupt it before and after
the V6 write. Reassign a pending batch to an owner with no selected inputs.
Verify recovery precedes admission and subsequent sends stay ordinary.
When both features coexist, include the [deferred trace](deferred-key-runs.md#verification-boundaries).

### Verify large calls

Use the existing handler with two collections in [verification][verification].
Compare uninterrupted publication with a broker abort after the decision.
Verify all 16,384 keys, values, headers and replacement offsets. Check
one visible copy per key, one handler call and ordered source progress.
Measure decision bytes, peak memory, transaction duration and the delay
to ordinary records on the same partition. Use a second partition as a
control. Separate the wait for abort from the time to resend.

Check each limit at equality and one unit over. Saturate the client
with other partitions. Verify progress and permit return on cancellation.
Check both 10,000 and 16,384 records before release. Repeat the affected
checks after a change to either limit.

## Rollout and rollback

Deploy committed readers first. Apply the [pending sends migration](../src/cassandra/migrations/20261220_create_pending_sends.cql).
Drain incompatible owners before any owner can write V6.
For a test deployment of the earlier draft, finish all format 2 decisions
before switching to format 3.
Verify retention and key order before enabling transactional sends.

The upgrade preserves the existing application timers and their indexes.
It requires no timer conversion. V6 requires each owner to check for pending sends.
An incompatible timer layout needs a separate migration and a way to
exclude readers that cannot interpret that layout.

**Activation limit.** Keep transactional sends off inputs that can reload
deferred application timers. The queue keeps a timer until its retry
commits. After a saved decision and a crash, recovery does not remove that
queue entry. So the timer can run again and publish its sends again. This
includes existing queues. See [the verification issue][verification].

**Rollback boundary.** A binary that cannot read V6 cannot acquire a V6
segment, even if the application never selects an input. The last safe
rollback to that binary is before the first V6 write. Disabling new
transactional sends does not reverse the upgrade.

Upgrade all owners to read larger decisions before raising the limits.
Drain pending work before lowering a limit, removing an input or
changing the dedup version. Keep a compatible owner available until
recovery and retirement finish.

Use the [verification issue][verification]
to record crash tests, compatibility checks and costs for one revision.

[verification]: https://github.com/prosody-events/prosody/issues/172
[topic-configs]: https://kafka.apache.org/43/configuration/topic-configs/
[acks]: https://kafka.apache.org/43/configuration/producer-configs/#producerconfigs_acks
[producer]: https://docs.confluent.io/platform/current/clients/librdkafka/html/rdkafka_8h.html
[rust-producer]: https://docs.rs/rdkafka/latest/rdkafka/producer/index.html#transactions
[pool]: https://docs.rs/deadpool/0.13.1/deadpool/managed/struct.PoolBuilder.html#method.max_size
[lifo]: https://docs.rs/deadpool/0.13.1/deadpool/managed/enum.QueueMode.html#variant.Lifo
[retain]: https://docs.rs/deadpool/0.13.1/deadpool/managed/struct.Pool.html#method.retain
[object]: https://docs.rs/deadpool/latest/deadpool/managed/struct.Object.html
[recycle]: https://docs.rs/deadpool/latest/deadpool/managed/trait.Manager.html#tymethod.recycle
[isolation]: https://kafka.apache.org/43/configuration/consumer-configs/#consumerconfigs_isolation.level
[librdkafka-config]: https://docs.confluent.io/platform/current/clients/librdkafka/html/md_CONFIGURATION.html
[manager]: https://github.com/apache/kafka/blob/4.3.1/storage/src/main/java/org/apache/kafka/storage/internals/log/LogCleanerManager.java
[quorum]: https://cassandra.apache.org/doc/latest/cassandra/architecture/dynamo.html
[repair]: https://cassandra.apache.org/doc/latest/cassandra/managing/operating/read_repair.html
