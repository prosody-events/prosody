# Preserve the next delivery of a deferred timer

**Proposal** · [Implementation and verification](https://github.com/prosody-events/prosody/issues/242) · [Transactional sends](transactional-sends.md#deferred-timers-at-their-own-fire-time)

The handler of deferred timer A can request delivery B at the same time T.
A crash must preserve B after success and leave A available after an abort.

**Keep A until the outcome is durable. Finish A before another event can
use the key.** A commit inside the handler leaves A eligible.

## Identity and ownership

The retry R wakes the key. The [reload](../src/consumer/middleware/defer/timer/handler/operations.rs)
selects A when R fires. Use the [tag](../src/timers/mod.rs) to check a
delivery at a known time. R and A have independent times and tags.
Read the current retry slot before the handler starts. Reuse that
snapshot for the next write. Only the current time and tag can dispatch.
A stale wakeup can repair the index but cannot run the handler.

Suppose R loads A at 10:00. The handler adds C at 09:00 and commits
state without a send. Recovery must finish 10:00 and leave C first.
Neither the current minimum nor the tag of R identifies A.

| Timer store | What it keeps |
| --- | --- |
| `deferred_timers`, at T | A and at most one waiting successor from an explicit commit |
| [`timer_typed_keys`](../src/timers/store/cassandra/state.rs), inline retry slot | The wakeup and an optional instruction to finish the preceding delivery |
| Slab index | Wakeups only |

Several times can each have a waiting successor. Only one call per key
can await a final outcome. One instruction per key therefore suffices.

## Apply timer calls

Fold [timer calls](../src/timers/change/mod.rs) at T separately. Hide A
in `scheduled()`. Show B once. Assign B a fresh tag distinct from A.
Preserve its tag and trace on repeated schedules. Never register B twice.

An explicit commit writes or cancels B on A's row. Skip unchanged writes.
The change takes effect at the timer write, even if a later step fails.
The final flush computes its result in memory and leaves that row alone.

| Explicit request | Final request at T | Success | Retry | Permanent failure |
| --- | --- | --- | --- | --- |
| None | None or cancel | Remove A | Keep A | Remove A |
| None | Schedule B | Install B | Keep A | Remove A |
| Waiting B | None or repeat | Install B | Keep A eligible and B waiting | Install B |
| Waiting B | Cancel | Remove A | Keep A eligible and B waiting | Install B |

Discard the final request on rejection or abort. Apply the failure policy
after abort. A permanent failure hook can cancel a surviving successor.
Block all such hooks while recovery owns the call. On a permanent
failure, use the queue mutation to commit the failure policy. Never
publish a success instruction for that path.

Protect A and R during both forms of clear. Write new schedules first.
Delete only gaps between protected times. A clear that spares only T
needs at most two ranges and no scan. Update the minimum in that batch.
Preserve the existing rules at other times. Never deliver a future timer
early. A second clear must also remove intervening schedules.

## Final settlement

Use the actual [stage](../src/state/session/lifecycle.rs) and prepared
sends after the flush. Topic selection alone cannot identify a transaction.

| Final call | Commit authority | Instruction if work remains | Instruction on drain |
| --- | --- | --- | --- |
| Transactional sends, with or without state | Final Kafka decision, after publication | `Kafka(R, A, result)` | None. The decision names A. |
| Staged state without transactional sends | First Committed marker for this stage | `State(stage, R, A, result)` | `State(stage, R, A, Remove)` |
| Neither | Queue mutation | None | None |

Each reference holds a time and tag. The segment and key are implicit.
The result is `Remove` or `Install(B)`. Only installation needs a tag
and trace for B. See the [Cassandra schema](#cassandra-schema).

A [context commit](../src/state/session/checkpoint.rs) never creates an
instruction. Ordinary sends and direct state writes retain their existing
delivery guarantees.

1. Determine whether work will remain. B or an earlier head guarantees it.
   Otherwise use the [successor search](#queue-reads). Keep its result.
2. For more work, include any instruction in the next retry’s existing
   [key write](../src/timers/store/cassandra/trigger_store/write.rs).
   Keep the backoff. Give the next retry a distinct identity.
3. If A stands alone and the result removes A, keep R.
   Update its inline slot only for a state instruction.
4. Confirm the required writes before the decision or first promotion.
   Hold dispatch for the key. A failed preparation leaves A eligible.
   The instruction alone proves nothing.
5. Finish A under the same owner after all required promotions and Kafka
   publication. For a call with neither, this write commits the result.
6. Retire only R. A completed move already retired its slab entry.
   Release its local permit without another delete. Preserve the new
   wakeup. Clear the Kafka decision last.

Before an independent queue commit, a crash can repeat the call. After
that write, a leftover wakeup sees the next timer or an empty queue.

## Recovery

Run [Kafka recovery](transactional-sends.md#recovery-before-dispatch)
before [key admission](../src/state/manager/admission.rs). Group the
committed deferred retries for a key. Reuse the [slot read](../src/timers/store/cassandra/queries.rs)
from [timer retirement](../src/timers/manager/mod.rs) for the group.
Inspect the slot even if the time changed. A message without a relevant
decision or committed retry needs no timer read.

- **Kafka.** Finish publication. Match R and A from the final decision.
  If R remains current, verify that A alone remains or the queue is empty.
  Only a drain retains R. Ignore R's instruction for the previous call.
  A different retry must carry the matching Kafka instruction.
  An empty queue after retirement needs no work. Stop on any conflict.
- **State.** Resolve all collections. Retain the stage UUID alongside R
  during admission. Require both to match the state instruction. Ignore
  older stages. Stop if one stage names two retries. A Staged row alone
  proves nothing. A collection cannot authorize a Kafka instruction.
  Never pass a deferred retry marker to generic timer retirement.
  It could delete a later retry.
- **No matching commit.** Keep the queue as written by explicit commits.
  The next retry write supersedes the instruction. No rollback write
  is necessary.

Resolve the instruction before admission marks the key ready, even if a
message arrives first. After a stop, block the key or force fresh admission.
Never reuse a cached admission result across an unresolved completion.

### Finish once

Use one operation in both stores for live settlement and recovery.
Reuse the selected row and next row only under uninterrupted ownership
and within their lifetime. After an uncertain write, invalidate the cache.
On recovery, read the head and completion stamp together. If the head
precedes T, read T directly. Verify A's tag before any mutation.
A missing or replaced A needs no change. Never recreate A from an old
callback.

Install B in place or remove A. Clear the waiting request and reset the
retry count. Change `next_timer` only if A held the minimum. Keep an
earlier head. Write the row and static fields in one partition mutation.
Delete the partition on drain.

A later append can reuse both T and the 32-bit tag. Match the state
instruction against `applied_stage_id` before the lookup at T. A match
stops replay. Replace the retry before the first insert of a fresh queue.
Kafka needs no stamp because the decision blocks later dispatch until
retirement.

### Retry coverage

The [slab partition](../src/cassandra/migrations/20251023_add_timer_types.cql)
is `(segment_id, slab_size, id)`. Keep a durable wakeup throughout.

- Within one slab, write the key slot first. Move the slab entry in one
  unlogged partition batch. For equal fire times, overwrite the entry in place.
- Across slabs, write the new key and slab entries together. Wait for both
  before deleting the old slab entry. Never batch across partitions.

An interruption before both writes succeed cannot leave a new decision
or promotion. If the slot points to a new retry, restore its slab entry
before discarding the old wakeup. Otherwise preserve R and discard the
unconfirmed duplicate. At the same time coordinate, repair by overwrite.
Never delete the replacement. Retire an orphan only after a confirmed drain.

## Cassandra schema

Use the existing partition keys, clustering order and timer indexes.
The [queue](../src/cassandra/migrations/20251223_create_deferred_timers.cql)
owns each explicit request. The [retry slot](../src/cassandra/migrations/20260217_add_singleton_slots.cql)
owns the instruction for the current attempt. The slab needs neither.

```cql
CREATE TYPE IF NOT EXISTS {{KEYSPACE}}.deferred_timer_successor (
    tag int,
    span frozen<map<text, text>>
);

CREATE TYPE IF NOT EXISTS {{KEYSPACE}}.deferred_timer_completion (
    retry_time int,
    retry_tag int,
    original_time int,
    original_tag int,
    stage_id uuid,
    successor frozen<deferred_timer_successor>
);

ALTER TABLE {{KEYSPACE}}.{{TABLE_DEFERRED_TIMERS}} ADD IF NOT EXISTS (
    successor frozen<deferred_timer_successor>,
    applied_stage_id uuid static
);

ALTER TYPE {{KEYSPACE}}.deferred_next_timer
    ADD IF NOT EXISTS successor frozen<deferred_timer_successor>;

ALTER TYPE {{KEYSPACE}}.key_timer_state
    ADD IF NOT EXISTS completion frozen<deferred_timer_completion>;
```

The queue row and its [head hint](../src/cassandra/migrations/20260409_add_deferred_next_hints.cql)
store the same successor. The row supplies its time. Keep the tag and
trace together in one frozen value. Use an empty map for an empty trace.
Write the completion only inside `state[DeferredTimer]` on
`timer_typed_keys`. Its outer time and tag identify the current wakeup.

| Field in `deferred_timer_completion` | Meaning |
| --- | --- |
| `retry_time`, `retry_tag` | The retry R that fired, even after another retry replaces it |
| `original_time`, `original_tag` | The delivery A that R selected |
| `stage_id` | UUID of the stage that must commit. Null requires a final Kafka decision. |
| `successor` | Install this delivery. Null means remove A. |

A null completion gives no instruction. Require all four identity
fields in a present completion. Reject a missing successor tag or
a tag equal to A's. Decode into the settlement variants above.
Use the existing [time codec](../src/cassandra/value.rs), signed
32-bit tags and the [stage UUID](../src/state/marker/mod.rs).
Preserve zero and negative tags. Never use a tag as a null sentinel.

### Write rules

- Write the row, its successor and any changed hint in one partition
  mutation. Give them one expiry. Use an insert for a new delivery so
  the row and its cells expire together. Omit unchanged columns or
  bind `UNSET`. Write null only to clear a previous successor.
- Set `applied_stage_id` with the state completion that leaves work.
  Keep its expiry at least as late as the instruction's expiry.
  Omit the column from unrelated writes. Delete the partition on drain.
- Overwrite the frozen retry slot in full. A later retry drops the
  previous instruction in that write. A repair must preserve both
  the instruction and its original deadline.
- Use separate TTLs in one unlogged batch if the head, retry count
  and stamp have different deadlines. Read the remaining TTL with
  each row probe. Never renew a timer when it becomes the head.

### Queue reads

Extend the [reverse read](../src/consumer/middleware/defer/timer/store/cassandra/queries.rs)
with `original_time` and `applied_stage_id`. Keep `LIMIT 1`.
A static row alone can have a null clustering column. Never infer a
live timer from a stamp. Repair an expired hint from live rows.

The assignment cache holds `OnlyHead` or `AtMost(i32)` for a live queue.
Only a write that proves a singleton can establish `OnlyHead`.
A reverse read gives `AtMost` the largest **signed** clustering value.
On append at another time, take the signed maximum of the old bound
and the new time. For `OnlyHead`, use the old head as the bound.
Deletions can leave it high. Discard the entry on eviction, uncertain
writes or loss of ownership.

Compare times in application order to check the head. An append before
the head, at the head or above the signed bound needs no probe.
Protect a waiting pair at the head. For any other possible duplicate,
read the exact row before replacing it. Preserve a waiting pair.
A queue with only the head needs no duplicate probe.

[Timer seconds](../src/timers/datetime/mod.rs) are unsigned. CQL sorts
`int` as signed. Seconds 2147483647 and 2147483648 sort in reverse order.
Equal head and signed maximum cannot prove that the queue has one row.

When removal needs the next delivery, use this order.

1. Skip the search if the cache proves that only A exists.
2. Search above T in its signed half with `LIMIT 1`. Skip this query
   if T equals the signed bound. For negative T, also require
   `original_time < 0`.
3. If nonnegative T has no later nonnegative row, probe
   `original_time < 0 LIMIT 1`. A negative T has no second range.

Use the same order for a minimum repair. Search nonnegative times
first. Split logical delete ranges at the sign boundary. For a clear
that protects only T, the two physical ranges around T still suffice.

## Request budget

The [current reload](../src/consumer/middleware/defer/timer/handler/operations.rs)
always schedules a retry before the queue write. On drain it then clears
that retry. Keep R to avoid the new retry and its removal.

These targets assume a warm key and one inline retry. Count one request
per partition batch. Exclude application work, slab metadata, promotion
and Kafka operations. No path adds a timer deduplication request.

| Successful path | Queue reads | Queue writes | Index writes |
| --- | ---: | ---: | ---: |
| Install B or remove A behind C | 0 | 1 | 2 within one slab, 3 across slabs |
| Advance to a later head | 1–2 | 1 | 2 within one slab, 3 across slabs |
| Drain with a state instruction | 0–2 | 1 | 3 |
| Other drain | 0–2 | 1 | 2 |
| Change the explicit request at T | 0 | 1 | 0 |
| Repeat an unchanged explicit request | 0 | 0 | 0 |

A known singleton needs no queue read. The usual advance needs one.
A stale upper bound can require both ranges. Drain removes both old
index entries. Only a state instruction adds a key update on drain.
Count cold reads, non-head probes, repairs and recovery separately. Reuse one queue store and cache per assignment for admission,
recovery and dispatch. Add no table, transaction, decision field or
keyed-state field.

## Retention and upgrade

The [marker TTL](../src/state/marker/mod.rs) can be shorter than
[timer retention](../src/cassandra/config.rs). A state instruction needs
proof through A's remaining lifetime plus clock margin. Freeze the
greater of that duration and the configured TTL in the existing
[stage evidence](../src/state/session/stage.rs). Do this before staging.
If sends can still change, cover the state-only outcome. Keep the
frozen TTL on recovery. Never extend A during final flush. Reject an
unrepresentable bound before commit.

Keep the instruction, queue and wakeup through the recovery window.
Check the actual remaining lifetime before preparation. Refresh short
coverage or stop before commit. Count any refresh as a repair.
Preserve the Kafka deadline. Never shorten retention or withdraw an
unresolved stage's last collection. Stop on incomplete admission, expired
proof, invalid data or ambiguous ownership. Never skip a failed marker read.

Transactional sends and deferred timer recovery ship in one release.
Both use segment V6. Keep intermediate builds out of service. They can
write the same version without the retry instruction.

1. Start from the released V5 layout. Apply the migration for
   `pending_sends` first. Check any existing timer declarations in
   `system_schema.types` and `system_schema.columns`. Stop on a
   different name, field order, type or column kind. In particular,
   reject the older `frozen<deferred_successor>` layout. Add the missing
   definitions only after this check. Wait for schema agreement.
   Verify the full layout.
   `IF NOT EXISTS` alone accepts an incompatible declaration.
2. Refresh driver metadata before statement preparation. Read an older
   row as A alone. Persist a missing tag before dispatch. Never derive
   A from an older retry marker. Drain old work under compatible owners.
3. Upgrade readers before activation. Exclude previous owners. Confirm
   the decision row before raising each input segment to V6. The same
   version protects decided batches and deferred timer completions.
   A V5 reader must refuse a V6 segment. After activation keep compatible
   readers and writers until all new work drains.

V5 can leave future timers behind a due queue head. Before activation,
resolve the [upgrade of existing queues](https://github.com/prosody-events/prosody/issues/242#decision-for-the-maintainer).
A scan of live retries cannot find queues whose retry already expired.

## Verification

Compare memory and Cassandra against the same history of explicit writes
and final outcomes. Interrupt each index write, decision, promotion,
queue mutation and retirement. Lose replies and restart twice with cold
caches. Check actual deliveries, tags, traces and coverage.

Exercise earlier and later timers, several waiting requests, a retry
without timer calls, repeated clears and cancellation from a failure hook.
Test tag reuse, short retention, stale proofs, changed ownership and old
records. Include a queue across the signed time boundary.
Measure requests, bytes and p99 latency through physical retirement
against the same workload without timer deduplication.
