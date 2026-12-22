# One schedule for application timers

**Proposal** · [Timer defect](https://github.com/prosody-events/prosody/issues/242) · [Transactional sends](transactional-sends.md#deferred-timers-at-their-own-fire-time)

A handler runs timer A at time T. It can request another delivery B at T.
A successful commit must preserve B until it runs, expires or the application
cancels it. An interruption can repeat an uncommitted call. Keep handlers
idempotent.

**The schedule for the key owns every application delivery.** Deferral
changes when the key can run. No timer moves between stores.

Optimize for **zero or one scheduled time per key**. An untouched key
costs nothing. A single time fits in one fixed row, including a successor
at that time. Only a second distinct time needs another row.

## Separate the decisions

| Question | Answer | Owner |
| --- | --- | --- |
| What exists? | An ordered set of times, each with one delivery and at most one successor | Schedule |
| When can it run? | The later of the first time and the retry deadline | Retry policy |
| Which call ran? | The selected delivery and, for a retry, the retry identity | Selection |
| What committed? | The final Kafka decision, a committed stage or the local schedule change | Settlement |
| How does the owner find work? | A time and key in the slab index | Scheduler |

A failed write can leave an obsolete wake in a slab. If that entry
can run a handler, a successful clear can resurrect a cancelled timer.
The scheduler can only ask the owner to inspect the key. A separate
deferred queue would require another decision about who owns A after
each partial transfer. Remove that decision and the transfer.

Keep deferred messages and state recovery independent. Use the same
schedule for normal timers, retries, commits and direct calls from hooks.
A change in the clock must never change the destination of a write.

## Identity and ownership

Use one serial owner for each key in the assignment. Its lifetime covers
selection through settlement. Cache eviction cannot create a second owner.
Bound active work by the existing permits. Keep snapshots in a bounded
assignment cache. Discard them on eviction, expiry, uncertain writes or
a change of owner. Fence or drain outstanding writes before handoff.
A cache lock cannot fence a late write from another owner. Stop the
partition if a timed-out write can still win.

Use these private Rust types at the boundaries. Keep their constructors
with the operation that establishes each invariant.

| Value | Construction and use |
| --- | --- |
| `Schedule::Empty \| Single(first) \| Many(first, last)` | Only `Many` permits a lookup for later times. Require last > first. |
| `Wake(key, at)` | The scheduler supplies a hint. It has no delivery method. |
| `Slot::One(A) \| Pair(A, B)` | One time holds both values. Require distinct tags. Each value owns its trace. |
| `Eligibility::Ready \| Retry(R, count)` | R has its own time and tag. Only the retry policy creates R. |
| `Source::Direct(A) \| Reload { retry: R, selected: A }` | Keep application and retry references distinct. Each reference has a time and tag. |
| `Selected` | Only the key owner can select a due source. Consume this value once. Do not implement `Clone` or `Copy`. |
| `ResultAtTime::Remove \| Install(B)` | Derive the result from the selected slot and the final request. |
| `Pending::Kafka(source, result) \| State(stage, source, result)` | A state instruction always has a stage UUID. A checkpoint cannot produce either instruction. |
| `Authorized` | Only a matching final proof can authorize a pending result. The local path consumes `Selected` directly. |

Decode storage values once. Reject malformed pairs, incomplete identities
and incompatible evidence. Types cannot prove that a read is current or
that a write survived a crash. Check ownership, time and evidence at I/O.

## Apply timer calls

Use one pure transition for both backends. Give it the current selection,
the affected slots, the retry policy and one command. Return the changes
to the key and the old and new wake times. Read neighbors only to
advance the head or bound a deletion. One executor applies the result.

Fold the [timer calls](../src/timers/change/mod.rs) in order. While A runs,
hide A from `scheduled()`. Show B once. List all other times once in
application order. Keep the tag and trace of B on a repeated schedule.
A cancel followed by a new schedule creates a new request.

An explicit [commit](../src/state/session/checkpoint.rs) saves or cancels
B on A's slot. Protect A through both forms of clear. Apply changes at
other times under the existing flush rules. A clear can discard the
whole tail except protected slots. A second clear also removes intervening
requests. Outside the call, a clear can remove A and B together.

Keep the final request at T tentative until settlement.

| Request at the last explicit commit | Final request | Success | Transient failure | Permanent failure |
| --- | --- | --- | --- | --- |
| None | None or cancel | Remove | A | Remove |
| None | Schedule B | B | A | Remove |
| B | None or repeat | B | A then B | B |
| B | Cancel | Remove | A then B | B |

A rejected final request has no effect. Apply the failure policy to the
last committed slot. Run failure hooks after settlement. A hook can cancel
a surviving B. Never run hooks while recovery owns the key.

On the first deferral, leave A in place. Set the retry deadline and
count on the key. On another failure, advance the backoff once.
Keep the gate when an earlier C arrives. At the deadline select the
earliest due delivery. Preserve the entire pair when C displaces A.
Several times can each have a pair.

On success or permanent removal, reset the count. For a retry with due
work left, use the initial retry delay and a fresh R. Release the gate
for future work. A normal completion leaves normal scheduling in effect.
A clear outside a call resets the gate. An empty schedule has no retry.
Never run a future timer early.

Serialize direct mutations through the same owner. Close admission when
the callback ends. Reject a retained context. Let the framework finish
each admitted write before another event uses the key. Never wait for
the caller to poll again. Reuse the owner task where possible. Bound
any separate task by admission. Keep list reads outside the write gate.

## Final settlement

Determine the authority from the actual sends and staged state.
A topic setting cannot establish the outcome.

| Final work | Before a durable outcome | Authority to finish |
| --- | --- | --- |
| Transactional sends, with or without state | Save the Kafka instruction | Publish the matching final decision and complete its promotions |
| Staged state alone | Save the state instruction before the first promotion | Match the committed stage and finish its promotions |
| Neither | Keep the result local | Apply one mutation to the key |

Only one call can await a decision for this key. Save one instruction
inside the schedule. Keep the selected slot, retry and wake intact.
The instruction names A even if a checkpoint made C the first timer.
A context commit never retires A. Ordinary sends retain their existing
guarantees.

## Recovery

Run [Kafka recovery](transactional-sends.md#recovery-before-dispatch)
for pending decisions even after deselection. Do this before
[key admission](../src/state/manager/admission.rs). Resolve a
relevant final source before a message, timer or hook can change the key.
Use the existing admission evidence. A message without timer evidence
or timer calls needs no schedule read.

1. For Kafka, match the final source, including R on reload. Finish
   publication and promotions. Keep the key closed until the decision
   clears or a later decision replaces it.
2. For state alone, match the stage UUID and the fired source from the
   committed markers. A retry marker identifies R. The instruction maps
   R to A. A staged row alone cannot authorize completion.
3. With proof, locate A by its original time. Check its tag. Replace
   or remove only A. Clear the instruction and update eligibility in
   that same key mutation. Use this operation for live completion too.
4. With no instruction, a replay has nothing to apply. Even reuse of
   the time and tag cannot revive the old instruction. Never route
   these markers through generic trigger retirement.
5. After a definite abort, retain the explicit changes. Discard the
   uncommitted instruction before another selection or in the next key
   write. Ignore historical markers for other stages. Stop on conflicting
   current evidence, failed reads or an unknown outcome.

For example, R loads A at 10:00. A schedules C at 09:00 and commits
state. After a crash the marker still names R. Recovery uses the matching
stage to finish 10:00. C remains first. A tag alone gives neither the
original time nor proof of this commit.

## Cassandra schema

Use one table for all application timers. Leave the existing
[`timer_typed_keys`](../src/cassandra/migrations/20251023_add_timer_types.cql)
to the other timer kinds after conversion. A static read there can
cross the entire history of a different timer kind. An independent
partition lets the last delivery delete the entire schedule safely.
This replaces the application rows in the key index and the deferred
queue. Never write the same schedule to both layouts.

```cql
CREATE TYPE timer_delivery (tag int, span frozen<map<text, text>>);
CREATE TYPE timer_slot (
    current frozen<timer_delivery>, successor frozen<timer_delivery>
);
CREATE TYPE timer_retry (at_time int, tag int, attempts bigint);
CREATE TYPE timer_finish (
    original_time int, original_tag int, stage_id uuid,
    successor frozen<timer_delivery>
);
CREATE TYPE timer_head (
    first_time bigint, last_time bigint,
    retry frozen<timer_retry>, pending frozen<timer_finish>
);
CREATE TABLE timer_schedule (
    segment_id uuid, key text, position bigint,
    head frozen<timer_head>, slot frozen<timer_slot>,
    PRIMARY KEY ((segment_id, key), position)
) WITH compaction = {'class':'UnifiedCompactionStrategy','scaling_parameters':'L10'};
ALTER TABLE timer_typed_slabs ADD (wake_offset int);
```

Apply the configured keyspace and table names. Store unsigned epoch
seconds as nonnegative `bigint` values for ordering. Reserve position
−1 for the first time. Use the existing seconds codec for the two
`int` references. Check all times and counts against the unsigned
32-bit range. Preserve signed tags, including zero. Use an empty map for
an empty trace.

### Zero or one time

Skip the store for a message without timer calls or relevant evidence.
On a cache miss, use one point read.

```cql
SELECT head, slot FROM timer_schedule
WHERE segment_id = ? AND key = ? AND position = -1;
```

| Result | Meaning | Work |
| --- | --- | --- |
| No row | Empty | Return no times. Skip an empty clear. |
| First equals last | Single | Answer, replace or drain from this row alone. |
| First precedes last | Many | Read other rows only as the operation requires. |

A cache miss never proves absence. A head without its first slot
requires expiry or corruption checks. Cache all three results under the
same ownership rules. A repeated schedule or an absent cancellation
needs no mutation. Create or replace a singleton with one `UPDATE`.
Overwrite its slot in place. Never delete and reinsert it to change
the time or tag. On drain, delete the partition once.

The first row holds the first slot and the two bounds. Every later row
holds only its slot at the actual time. Omit unused cells. Use `UPDATE`
with the remaining TTL. Write only changed cells unless the deadline
changes. A retry can change `head` alone. A new B can change `slot` alone.
The first time and payload must change together when the head moves.

A null retry means ready. Freeze R in the head during preparation.
A null pending field means no instruction. Within an instruction, a
null stage selects Kafka. A null successor means remove. Validate
the source before changing a slot. Keep nulls inside frozen values.

### More than one time

Update both bounds and affected slots in one partition mutation.
Use an unlogged batch for multiple statements. Bound each flush by
the store limit. Preserve the minimum and wake coverage at each step.

- On an earlier insert, move the old first slot to its actual time.
  On an append above the last time, update the upper bound. Neither
  operation needs a search. Check a possible duplicate inside the
  bounds with an exact read. Preserve any existing pair.
- To advance, read the next two times in one request. The first
  supplies the new head. The second bounds the dead gap after it.

```cql
SELECT position, slot FROM timer_schedule
WHERE segment_id = ? AND key = ? AND position > ? AND position <= ?
LIMIT 2;
```

Bind the previous first and last times. On cold reads, request the
remaining TTL with each value that can move. Promote the entire first
result. For a second result at C, delete `position >= 0 AND position < C`.
Without C, delete the full tail with `position >= 0`. This preserves
the fixed row. Missing expected rows require reconciliation.

- For an interior cancellation, find the nearest surviving time on
  each side. Exclude the fixed row. Use two bounded reads at most
  for the neighbors. An endpoint or cached neighbor can save a read.
  For a displaced selection, also verify its exact tag.
- Delete the entire gap between survivors. Leave the range open
  on a missing side, except for the fixed row. Update the last time
  when it changes. Exclude every retained or newly written slot.
  A delete of a single position can leave earlier tombstones visible.
- To clear a key, delete the partition. To replace all times with
  one, overwrite the fixed row and clear any tail in the same batch.
  Protect the active selection during a handler call.

Reuse the [gap rule](../src/timers/store/cassandra/mutators.rs) from the
current store. A later insertion below an earlier deletion can split
a gap. Cover that entire gap on the next deletion. Do not rely on
compaction or a query limit to bound the tombstone count.

## Wakeups

**Every nonempty key needs a discoverable hint at or before its next
eligible time.** Treat overdue work as due now. Keep one active hint
per key in steady state. Only the schedule authorizes delivery.

Reuse the [slab table](../src/cassandra/migrations/20251023_add_timer_types.cql).
Reserve storage kind 4 and clustering time 0 for a fixed row per key
in each slab. Write only `wake_offset`. Decode the unsigned bits as
seconds from the slab start. Reserve all one bits for `Inactive`.
Reject other offsets outside the slab. Check time arithmetic.

Move a wake within the slab by overwriting the offset. Deactivate a
wake by writing the live value −1. Never delete an individual hint.
Even one deletion per key can overwhelm a slab with many keys.
Discard inactive rows before constructing triggers or reading keys. Stream pages with bounded memory. Count inactive rows and bytes
as load costs.

Register the destination before use. Protect active and pending writes
from [cleanup](../src/timers/scheduler/actor/load.rs) and the watermark.
Notify the scheduler even for an already loaded slab. Hold dispatch
through the change.

| Change | Write order |
| --- | --- |
| Empty to live | Set the wake. Write the key. |
| Live to empty | Delete the key. Deactivate the wake. |
| Same time | Write the key only. |
| Earlier in one slab | Set the wake. Write the key. |
| Later in one slab | Write the key. Set the wake. |
| Different slabs | Set the new wake. Write the key. Deactivate the old wake. |

The earlier wake covers either schedule during a move within one slab.
On wake, resolve recovery first. If empty, deactivate the hint.
Otherwise restore the correct wake before retiring any stale hint.
Within one slab, overwrite the same row once. A second clear would
erase the repair. Requeue due work. Serialize repair with reuse.

Once every kind has finished, exclude new registrations during cleanup.
Clear the complete slab partition before removing its registration.
Reuse the [partition delete](../src/timers/store/cassandra/queries.rs).
The current metadata delete alone leaves the rows behind. Count one
extra request per completed slab. A restart can repeat cleanup.
Align hint expiry with the registration deadline. Do not load an
expired slab.

## Request budget

These are warm targets for application timers. Count one request per
partition batch. Add one point read for a cold schedule. Count each
explicit commit separately. Include physical retirement.

| Local operation | Reads | Key writes | Slab writes |
| --- | ---: | ---: | ---: |
| No timer work | 0 even on a cold key | 0 | 0 |
| List zero or one time, repeat or clear empty | 0 | 0 | 0 |
| Schedule the first timer | 0 | 1 | 1 |
| Change B at a checkpoint | 0 | 1 | 0 |
| Replace with unchanged wake | 0 | 1 | 0 |
| Move within one slab | 0 | 1 | 1 |
| Move across slabs | 0 | 1 | 2 |
| Drain | 0 | 1 | 1 |
| Append above the last time | 0 | 1 | 0 |
| Advance without a cached neighbor | 1 | 1 | 0 to 2 |

Add one preparation write for a final Kafka decision or staged state.
Keep ordinary sends, Kafka operations and state promotion separate.
Count registration, slab cleanup, pages, repairs and recovery explicitly.
A cold wake can add a read where dispatch previously trusted a slab.
Check latency as well as counts. Ordered writes can increase latency.

## Retention and upgrade

Use one retention policy per segment. Preserve original slot deadlines.
Keep the bounds through the last slot.
Use separate TTLs in the same batch when the deadlines differ. Never infer completion from TTL.
If the first slot expires, check for unresolved work before repair.
Seek beyond the expired prefix using the known retention cutoff.
Keep live later times. Remove the obsolete gap with the promotion.
Stop when the cutoff, coverage or outcome is uncertain. Retention
changes require a separate compatibility check.

Verify slot, wake and proof coverage after waits and before commitment.
Include clock margin. Preserve the Kafka deadline. For state alone,
freeze [marker retention](../src/state/session/stage.rs) through the
remaining lifetime of A plus margin. Reject unrepresentable TTLs.
An outage beyond retention can lose the only wake. There is no routine
startup scan for expired queues.

Transactional sends can ship independently. V6 protects `pending_sends`.
Use a later segment version for the incompatible timer layout.
Require older readers to refuse that version. Keep intermediate timer
builds out of service.

1. Check names, field order and column kinds before migration. Reject
   incompatible drafts. Wait for schema agreement and refresh metadata.
2. Stop old writers. Resolve pending work with compatible owners.
   Stream registered live application and retry hints once under
   exclusive ownership. Read each legacy key and its deferred timers.
3. Merge live times in unsigned order. Preserve tags, traces, counts
   and deadlines. Persist missing tags. Stop on ambiguous collisions.
   Stage bounded tail pages and the wake. Write the fixed row last.
   Keep old inputs unchanged. Verify completed keys before skipping
   them on restart. Exclude new hints from the legacy scan.
4. Verify coverage before switching versions. Roll back before the
   switch by removing staged data. Afterwards use compatible owners
   only. Retire legacy rows separately. Never downgrade a segment.

## Verification

Run [the key history property](../src/timers/store/cassandra/tests/tombstones.rs)
against the new operations. Include reinsertion below a previous delete,
a full tail drain, middle cancellation, expiry and another timer kind.
Trace actual store queries across flushes. Require point reads to avoid
the tail. Bound each crossed gap independently of prior mutations.

Compare both stores with an independent history of deliveries, tags,
traces and visible times. Preserve [the regressions](https://github.com/prosody-events/prosody/pull/245).
Interrupt every key and wake change. Lose replies and restart twice.
Include a stale clear, early C, reused tags, a message first, a late
hook and interrupted conversion. Verify ordinary operation without
transactional sends. Verify the optional Kafka path separately.

Measure empty and singleton workloads first. Include repeated single
replacements and drain followed by reuse. Include cold and warm
reads, bytes, writes, tombstone counts and p99 latency. Compare one hot
key with many cancellations across distinct keys. Count pages and
peak memory on reload. Include mixed timer kinds and slab reuse.
