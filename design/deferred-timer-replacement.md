# One schedule for application timers

**Proposal** · [Timer defect](https://github.com/prosody-events/prosody/issues/242) · [Transactional sends](transactional-sends.md#deferred-timers-at-their-own-fire-time)

A handler runs timer A at time T. It can request another delivery B at T.
A successful commit must preserve B until it runs, expires or the application
cancels it. An interruption can repeat an uncommitted call. Keep handlers
idempotent.

**The schedule for the key owns every application delivery.** Deferral
changes when the key can run. No timer moves between stores.

## Separate the decisions

| Question | Answer | Owner |
| --- | --- | --- |
| What exists? | An ordered set of times, each with one delivery and at most one successor | Schedule |
| When can it run? | The later of the first time and the retry deadline | Retry policy |
| Which call ran? | The selected delivery and, for a retry, the retry identity | Selection |
| What committed? | The final Kafka decision, a committed stage or the local schedule change | Settlement |
| How does the owner find work? | A time and key in the slab index | Scheduler |

A slab can contain an obsolete entry after a failed delete. If that entry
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
a change of owner.

Use these private Rust types at the boundaries. Keep their constructors
with the operation that establishes each invariant.

| Value | Construction and use |
| --- | --- |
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
to the key and the old and new wake times. Read a neighbor only when
the minimum can change. One executor applies the result.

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
before [key admission](../src/state/manager/admission.rs). Resolve a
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

## Wakeups

**Every nonempty key needs a discoverable hint at or before its next
eligible time.** Treat an overdue time as due now. Extra hints are safe.
Use one hint per key in steady state. The slab stores no application
payload. A change of tag at the same wake time costs no slab write.

Use the [scheduler](../src/timers/scheduler/actor/mod.rs) to register a
destination slab before use. Protect pending and active hints from slab
cleanup and the watermark. Notify the live scheduler even when it has
already loaded the slab. Hold dispatch through the change.

| Change | Write order |
| --- | --- |
| Empty to live | Insert the hint. Write the key. |
| Live to empty | Clear the key. Delete the hint. |
| Same wake time | Write the key only. |
| Earlier in one slab | Move the hint first. Write the key. |
| Later in one slab | Write the key first. Move the hint. |
| Different slabs | Insert the new hint. Write the key. Delete the old hint. |

Within one slab, insert and delete in one partition mutation. The earlier
hint covers either schedule if the owner stops between writes. Across
slabs each intermediate schedule retains its own hint. No atomic operation
across partitions is necessary.

On wake, resolve recovery first. Inspect the current schedule. If empty,
remove the hint. If the time differs, establish the correct hint before
removing the stale one. Requeue due work locally. Otherwise select only
a current, eligible delivery. Never take a tag or trace from the slab.
Serialize repair with reuse of the same coordinate.

For example, a move from 10:00 to 10:01 can stop after the key write.
The 10:00 hint must restore 10:01 before it disappears. A blind delete
would strand the key. If a later clear installs U, a stale hint for B
can only lead back to U.

## Cassandra schema

Extend [`timer_typed_keys`](../src/cassandra/migrations/20251023_add_timer_types.cql).
Keep its partition `(segment_id uuid, key text)`. Use two new columns.
The static value holds the minimum inline. Only later times use rows.
This keeps singleton changes free of clustering row churn.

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
CREATE TYPE application_schedule (
    first_time int, first_slot frozen<timer_slot>,
    retry frozen<timer_retry>, pending frozen<timer_finish>
);
ALTER TABLE timer_typed_keys ADD (
    application frozen<application_schedule> STATIC,
    slot frozen<timer_slot>
);
```

Qualify names with the configured keyspace. Use the existing table name
mapping. Reserve storage discriminator 4 for schedule rows and hints.
Keep it private to storage. Keep the [timer kinds](../src/timers/mod.rs)
and the Kafka codec unchanged.

- Use the existing seconds codec for the header and slab time. For tail
  clustering only, flip the high bit of unsigned seconds before binding
  `time int`. Signed ascending order then matches application order.
  A single `LIMIT 1` finds the next slot across 2038.
  Never apply this transformation to a slab time.
- A present slot requires a current delivery. Use an empty map for an
  empty trace. Accept all signed tags, including zero. Check the retry
  count against the unsigned 32-bit range.
- Null retry means ready. Freeze the current retry during preparation.
  It supplies R for a pending reload. Null pending means no instruction.
  In an instruction, null stage selects Kafka. Null successor means remove.
  Keep the explicit successor separate from the tentative result.
- Write the header and affected tail rows in one partition batch. Move
  the whole slot when the minimum changes. Clear only discriminator 4
  and its static value. Exclude retained rows from range deletes.
  Never delete another timer kind or rely on an insert to win a tie
  against a tombstone. Bound large flushes by the store limit. Each
  batch must preserve the minimum and its wake coverage.
- Leave `deferred_timers` read-only for conversion. Add no timer data to
  keyed state, `pending_sends` or the decision. There is no second queue,
  applied-stage column, durable head hint or timer deduplication request.

## Request budget

Count Cassandra requests through physical retirement. One partition
batch counts as one write. These are targets for a warm key. Exclude
slab registration, Kafka, state promotion and unrelated application
work. Report them separately.

| Change | Reads | Key writes | Slab writes |
| --- | ---: | ---: | ---: |
| Repeat a known request | 0 | 0 | 0 |
| Change B at a checkpoint or append a known new tail | 0 | 1 | 0 |
| First deferral or local replacement | 0 | 1 | 0 unchanged, 1 same slab, 2 across |
| Replacement with a final decision or staged state | 0 | 2 | 0 unchanged, 1 same slab, 2 across |
| Known singleton drain | 0 | 1 local, 2 with proof | 1 |
| Advance without a cached neighbor | 1 | 1 local, 2 with proof | 0 to 2 |

Count a checkpoint separately from the final result. A local replacement
needs one key write. An external commit needs a durable result before
the commit and a key change after it. Each affected slab partition
needs one mutation.

Read the static value once on a cold key. Replace the old deferred lookup
on normal dispatch. Cache a proven singleton or a known upper bound
for tail times. Learn these facts from writes or bounded probes.
Probe a possible duplicate at its exact time. Reuse a known neighbor
under uninterrupted ownership. Count recovery, repairs,
cold reads, large changes and listing separately. Page large results.
Keep unrelated paths free of extra requests.

## Retention and upgrade

Preserve each original expiry when a slot moves. Keep time, trace and
successor together. Use the remaining TTL for each slot. Never renew
a deadline on a rewrite. Use separate TTLs within a partition batch.
Expiry can discard that time. Keep outages and retry delays within
configured retention. An expired last hint can hide a
later timer. No routine startup scan repairs an outage beyond retention.

Cover the entire recovery interval with the key, selected slot, hints,
registration and proof. Check remaining lifetimes after a wait or batch
change and before commitment. Include clock margin. For state alone,
freeze sufficient [marker retention](../src/state/session/stage.rs)
before staging. Cover the remaining life of A plus clock margin.
Preserve the Kafka deadline. Stop before commitment if
coverage cannot hold. Never interpret expired evidence as an abort.

Require exclusive ownership and consistent reads after acknowledged
writes. Drain or fence outstanding writes before handoff. A timeout
cannot prove a write failed. Invalidate the snapshot and resolve the
outcome before reuse. Stop the partition if a late writer can still win.

Ship one V6 release with separate migrations for sends and timers.
Exclude intermediate V6 builds. The new layout requires a one-time
conversion of live application schedules.

1. Start from released V5. Apply the send migration. Check timer types,
   field order and column kinds before the timer migration. Reject
   incompatible draft layouts. Wait for agreement and refresh metadata.
2. Stop V5 writers. Resolve old work with compatible readers. Stream
   registered live application and retry hints once under exclusive
   ownership. Read the V5 key and any deferred rows for each such key.
   Skip expired work. Never infer the original delivery from R alone.
3. Merge live times in unsigned order. Preserve tags, traces, retry
   counts and remaining lifetimes. Persist missing tags. Stop on an
   ambiguous collision. Stage bounded tail pages and a hint under the
   new discriminator. Write the header last. Restart from the frozen V5
   input after interruption. Ignore new rows during this scan. Verify each
   completed key before skipping it.
4. Verify coverage and the send decision layout before raising the
   segment version. Keep V5 data intact through verification. Before
   activation, discard staged V6 data before returning to V5. After
   activation, refuse older owners and use only compatible V6 builds.
   Retire legacy rows separately after verification.

## Verification

Run the same command histories against memory and Cassandra. Compare
actual deliveries, tags, traces, eligibility and visible times against
an independent model. Preserve the regression cases from
[#245](https://github.com/prosody-events/prosody/pull/245).

Interrupt each wake change, key write, promotion and publication. Lose
replies. Restart twice with empty caches. Admit a message first. Repeat
a clear after a failed delete. Exercise same-time reuse, earlier C,
multiple pairs, checkpoint cancellation, a late hook and a changed batch.
Inject a blind cleanup and retirement of the minimum. Require both to
fail. Check expiry, legacy conversion, signed boundaries and rollback.

Measure requests, bytes, tombstones and p99 latency on the same machine
against the send baseline and the paused draft. Include a hot singleton,
large tails, cold dispatch, repairs and startup conversion. Verify the
joint release before activation.
