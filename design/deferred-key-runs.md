# Deferred key runs

**Proposed for [#179](https://github.com/prosody-events/prosody/issues/179).**
[Draft #159](https://github.com/prosody-events/prosody/pull/159) contains the
implementation under review.

A transient failure can leave many messages behind one key. A retry
timer can process a prefix of that queue in one run. This saves a timer
delivery and a settlement for each additional message in the prefix.

**Safety rule.** Keep every entry until settlement protects the completed
prefix. After a crash, the next owner must either recover its effects or
find the entry for retry. Never advance past unfinished work.

This rule requires exclusive ownership, an ordered queue and retained
records. Handlers can run more than once. Direct sends, external effects
and a commit inside the current call can repeat. A run gives no atomic
commit across Kafka, Cassandra and user services.

## Scope

Use the existing pipeline setting `max_run_length` for live and deferred
messages. Call its resolved value N. An unset value uses half the resolved
`max_uncommitted`, rounded down, with a minimum of one. For N above one,
startup requires at least 2N uncommitted slots. One selects single dispatch
for both paths. Single dispatch must use the same safe removal rule.

Only the retry timer for deferred messages starts a reload run.
A live arrival for a deferred key still joins the queue in order. Keep
application timers and deferred timers outside reload runs. Add no
setting, queue, durable split point or migration. Support transactional
sends when enabled. Keep the ordinary path available independently.

## How the parts fit together

Use the same call and settlement code for both sources. Change the source
to change how Prosody obtains records. Change the batch definition to
change how it flushes them. Neither choice determines the other.

| Component | Owns | Passes on |
| --- | --- | --- |
| Record source | Live records or a bounded read of the defer queue | Ordered records with identity and retry history |
| Run | Calls for one key, their limits and their outcome | Accepted prefix and reason to stop, or an aborted attempt |
| Batch | Work that successful calls hold for one definition | One object per key for an individual or group flush |
| Group | Membership, wait, limits and individual fallback | A flush result for each member |
| Send coordinator | Output delivery and the decision for a Kafka transaction | A publication result for each participating run |
| Settlement | State promotion, required IDs and source retirement | The result for each commit or abort hook |
| Defer queue | Replacement timer, retry count and removal | The next reachable head or an empty queue |

Keep source ownership explicit. A live run holds one offset guard per
record. A deferred run holds one fired trigger for the entire attempt.
Both use the same rule to accept calls. Only the owner knows how to
retire its source.

For example, keys A and B share a batch definition. Only A participates
in a Kafka transaction. Flush their objects separately. If both keys
join the same transaction, they can share a group. Changing only the
retry ordinal must never change either decision.

## One fire, one prefix

The partition keeps the key until all attempts and hooks finish.
Other keys can proceed. The fired trigger is the only source to settle.
A reloaded Kafka offset identifies a message. It grants no right to
commit a consumer offset.

1. Admit the key. Recover prior state before dispatch. Check that the
   trigger still needs delivery. Open a fresh session for each attempt.
2. Read the minimum offset and its retry count. Clean up an empty queue.
   Load the head by exact topic, partition and offset. Verify its key.
3. Set the session's message identity from the head. Supply failure
   demand with the stored retry count plus one. Saturate the count.
4. After head success, read up to N − 1 consecutive queue entries.
   A short slice must include every queued entry through its last offset.
   Stop loads before the retry bound. Load concurrently and deliver in
   order. Give each later call failure demand with retry one.
5. Stage and flush only the accepted calls. Write a replacement timer
   before settlement can retire the trigger. Use zero delay unless the
   next entry needs its first backoff. Return one completion token.
6. Settle the run. Ordinary settlement promotes state, records the IDs
   and attempts the trigger commit. Use [transactional settlement](#transactional-sends-from-deferred-messages)
   for a selected flush with sends. Release the session gate before the hook.
7. Spend the token to remove the prefix under the key's slot. Deliver
   the inner commit hooks in call order. Abort any discarded call.

A failed replacement write cannot authorize removal or consumption of
the last trigger. A bypassed result can still commit its source. Classify
a failed queue or timer operation separately from a permanent handler
rejection. Retry a transient infrastructure failure under the existing
policy. Abandon the delivery on an unrecoverable infrastructure fault.
Keep a durable trigger for redelivery, including on the single path.

Before a decision, a split restores the attempt and aborts its results in reverse order.
Release all speculative loads before another attempt. Admit the key
again before retry. Abandon on terminal failure or stopped recovery.
An invalidated context can still receive hooks. Check shutdown before
the first removal attempt and before each retry.

## Merge batches across keys

A batch that implements [`Merge`](../src/batch/mod.rs) can combine work
from different keys when its definition sets `max_wait`. Use one rule
for `Normal` and `Failure` demand. Remove the demand check from group
admission. Keep demand available to the handler, scheduler and telemetry.

A deferred key can join a live key or another deferred key. Each keeps
its own state, dedup IDs, timer and queue.

- Use the existing group at the end of a successful attempt. Apply the
  same rule to messages, excises and timers, including single dispatch.
  Keep explicit commits independent. Never submit a failed call's work.
- Keep the existing limits on messages, size, wait and capacity. A full
  object flushes alone. A zero wait permits an immediate group. Without
  `max_wait`, each key flushes its own object.
- If the group fails, return each object to its owner. Each member then
  flushes alone without a second group wait. A failed member cannot
  advance its queue through another member's success.
- Group only compatible objects. Never wait for another lease to form
  a group. User batch effects remain outside Kafka's guarantees.

## Transactional sends from deferred messages

A deferred run supports [transactional sends](transactional-sends.md).
Check the original input topic against
[`transactional_sends_from_topics`](transactional-sends.md#choose-which-handlers-send-transactionally).
A retry timer keeps that choice. The destination has no effect on it.
Apply the same rules to single dispatch and runs, in memory and on Cassandra.

Use ordinary settlement for an unselected input or a flush without held
sends. Add no transaction, producer checkout or decision write for that
flush. An excise counts as a send.

### Final flush

1. Keep the accepted prefix together as one run in the source partition's
   batch. Exclude discarded work and uncalled entries. Keep the message
   IDs in call order and the original timer identity with its tag.
2. Prepare the held sends and stage state concurrently. Return delivery
   coordinates to the attempt so that it can finish and write the
   replacement timer. Never wait for publication inside that preparation.
3. Require a successful replacement write and final success from every
   batch member before the coordinator saves the decision. If either
   fails before that write starts, abort the transaction and restore
   provisional state. Keep the queue reachable. Preserve earlier context commits.
4. Resolve an uncertain decision before any retry. Once the decision
   exists, finish the batch. Never split it, retry the handler or fall
   back to single dispatch to reconstruct its sends.
5. Promote every collection and finish every section clear before Kafka
   commit. Require confirmed publication and the run's required dedup
   IDs before retirement. Retire only the original timer attempt.
6. Return to the common commit hook. Keep the replacement until the
   store confirms an empty queue.

Apply the same [call limits](transactional-sends.md#batch-limits) to
deferred work. Finish the earlier prefix before a large call runs alone.
Keep the remaining entries reachable. Never split the outputs of a call.

After a crash, resolve the decision before admission or another fire.
Follow [batch recovery](transactional-sends.md#recovery-before-dispatch).
A committed transaction needs no resend. After an abort, recover state and
resend the entire decided batch. An unresolved outcome stops dispatch.

Recovery can lose the in-memory completion token. Preserve the replacement
timer when retiring the original tag. Let the next fire filter recorded
heads and remove them through ordinary covered completion. Never infer a
removal bound from a Kafka output offset. Retain the IDs until the queue
drains. Queue cleanup needs no second decision or durable removal cursor.

A deferred timer keeps its original tag until settlement. When its handler
requests another delivery at the same time, the queue row holds one
successor with a new tag. After a crash, the next owner checks the original
dedup ID before it retries or completes the delivery. A completion can
replace only the original tag.

A missing ID proves an abort only while the ID must still exist. Within
one assignment, use the shorter of the stored and configured retention
times. A previous owner could have recovered with a shorter retention
time. After reassignment, accept a miss only in the first minute after
the request. Allow the clock margin in the minimum retention time. Stop
the partition on a late miss. A recorded ID still proves completion.

### Commit inside a call

A [context commit](transactional-sends.md#context-commits) can publish a
flush while the handler still runs. Record only earlier completed calls.
Keep the current ID, the fired timer and queue removal out of that
retirement. The current call can repeat its sends on retry. A later
empty flush still needs the replacement timer before final settlement.

## Identity and ordering

Use the same message identity for a live call, a single reload and the
same call in a run. Derive each send from that call's identity. Keep the
record ID through both cache tiers. Load from Kafka when a legacy cache
row lacks required identity. Route excises and requests as on the live path.

Check the head and any known IDs together. Check an unknown ID before
its call. Never treat a failed read as a miss. Split a seen head to the
single filter. Stop before a later hit, repeated ID or failed check.
Never deduplicate distinct messages by key alone. Recheck drain after
an asynchronous lookup and before another call. A drain stops new work
while the accepted prefix can finish.

A whole context commit can record the IDs of earlier successful calls.
It excludes the current call. Recovery can skip those earlier calls
and execute the current call again. A collection commit does not retire
the run. Checkpoint effects cannot be undone by a later discard. Test
answers, rollback and repeated sends against this boundary.

Keep the offset list separate from the number of calls that returned
success. Only that count selects the final completed offset. A prefetched
record, a pulled record and a completed call are different facts.

## Failure decisions

These choices apply before the final decision write starts. An earlier
context commit keeps its own decision and recovery rules.

| Observation | Action |
| --- | --- |
| The head cannot enter a run, or a run cannot finish | Restore the attempt. Process the head through single dispatch in a fresh session. |
| The head fails transiently | Keep the head. Schedule its next backoff before increasing its retry count. |
| The head fails permanently | Restore its work. Record its ID on a best-effort basis. Complete only that head through the commit hook. |
| The head has a permanent load error or the wrong key | Log the loss. Follow the existing single-message skip policy with a covered removal. Never invoke the wrong handler. |
| A later load fails, lacks capacity or returns the wrong key | End before that entry. Let the head path classify it on a later fire. |
| A batch limit, drain or time budget stops the run | Complete only the accepted prefix. Leave the rest queued. |
| A later call fails and the leaf can discard it | Drop its uncommitted work and ID. Finish only the earlier calls. |
| A later call cannot be discarded or bypasses settlement | Abort the undecided attempt. Repeat the earlier prefix in a fresh session with fresh batch objects. |
| A terminal handler error stops the attempt | Abandon the fire without a completion token. |

A shorter attempt has an exclusive upper bound at the failed offset.
Each new bound must decrease. For a transient failure, carry the failed
offset into the shorter attempt. Apply its backoff and set retry count
one **only if that exact offset immediately follows the completed prefix**.
Otherwise discard the old failure. A later permanent error must run as
the head before it can remove that entry.

For example, the queue contains offsets 7, 19 and 42. Call 42 fails
transiently after it uses a batch object. The retry stops after 7.
Offset 19 must become the head with count zero. If the retry instead
completes 7 and 19, offset 42 gets count one and its first backoff.

## Removal and recovery

After a successful replacement write, create one non-cloneable `Completed`
token. It names the key, inclusive final offset and successor policy.
Select the retry policy once. Use that value for the delay and the
successor count. Do not store a second copy of the failed offset.
The abort hook drops the token. The commit hook can retry the removal.
Token ownership prevents two consumers of the result. It cannot prove
that a remote write failed or that a trigger commit reached storage.

For a nonempty suffix, find its first live offset above the bound.
In Cassandra, delete the prefix and update the static head and count
in one batch in that key's partition. Delete the partition if no entry
remains. Keep the probe and write under the same key owner. Do not infer the
successor from a partial offset slice. A cut can leave an unread entry. Invalidate
uncertain cached results. Clear the replacement timer only after confirmed
empty removal. Never let cleanup clear a later arrival's timer.

| Interruption | Required outcome on admission or redelivery |
| --- | --- |
| Before promotion, including a failed timer write | Restore uncommitted state. Keep the queue reachable. Respect earlier context commits. |
| After the first promotion, before all IDs exist | Resolve the remaining collections from committed evidence. Recover every completed ID before another handler call for it. |
| Clean state with only some IDs recorded | Filter the recorded entries. Unrecorded calls can repeat. Do not assume a state marker exists. |
| After the trigger commit attempt, before removal | The replacement timer covers the queue. Filter recorded heads through single dispatch. |
| A removal loses its acknowledgment | Reconcile from storage or repeat the same bound under ownership. Preserve the suffix and its count. |
| After empty removal, before timer cleanup | An orphan fire finds an empty queue and performs no handler work. |
| A repair repeats a running timer tag | Do not queue the running delivery twice. Preserve the correct replacement when tags differ. |

A crash before removal can lose the retry count of a later failure.
The covering backoff can delay the old head. After replay, the failed
message can start with count zero. Do not promise an exact retry count
across crashes. Rejected permanent-failure evidence can also allow replay.

Retain queue rows, timer rows, state evidence, dedup records and source
records through backlog drain and recovery. Reassignment time alone is
insufficient. A missing source record can cause a permanent skip.
Monitor skips, stalled heads and expired evidence. This design does not
repair previously lost entries or fence concurrent owners.

## Cost and limits

For B completed calls in a successful run, use one head lookup, at most
one offset slice, one settlement and one prefix removal. A Cassandra
removal can also need a successor probe. Count timer replacement and
empty cleanup separately. State writes, dedup checks and outputs still
depend on the calls. A failing head starts no later loads.

- Keep one ordered stream per attempt. Only the head may wait for a
  loader permit. Later loads take available permits or stop the prefix.
  Bound the stream by N − 1. Budget for the retained head as well.
  Account for clones held by a handler. A retained clone must not
  prevent an unrelated key from obtaining the last permit indefinitely.
  Release pending requests on cancellation. Check permit return after
  the Kafka worker processes cancellations.
- Futures advance when polled. Do not assume background progress during
  a handler call, one Kafka seek per run or a fixed speedup. Sparse
  offsets, early stops and cache misses change the cost.
- Use only the completed prefix for memory removal. With an ordered
  set, pop minima through the bound. A full retain scan revisits every
  survivor on each fire. Avoid arithmetic on the final offset.
- Live sources know their later IDs before dispatch. Reload sources
  discover them on demand. Carry that distinction into the fold so it
  need not search the known IDs for each live call. For a source with
  a known prefix, distinguish each pulled ID by its position. Keep the separate
  guard against repeated IDs within a run. Avoid a second per-key index.
- Repeated shorter attempts can execute N + (N − 1) + … + 1 calls.
  A final single fallback can add another call. Check this case before
  increasing N. Do not persist a retry bound to optimize it.

Compare N = 1 with the resolved default under identical load. Include
short and deep queues, dense and sparse offsets, cold and warm caches,
a failing head and a late failure. Measure calls and reads per completed
entry, wasted loads, seeks, peak permits, allocation, drain rate and p99
latency for other keys. Check live traffic separately. Keep optimizations
only when the evidence justifies their cost.

## Verification boundaries

Compare one real fire with single dispatch. Check the accepted offsets,
state, dedup IDs, retry count, next timer, answers and calls to each hook.
Allow intentional differences in run length, backoff and repeated work.
An apply hook is best effort. Never depend on it to recover a state write.

- Test a cold restart after the first of two collections commits. Exercise
  a section clear and a clean run. Keep dedup writes in order on a clean
  run. A partially recorded clean run has no marker for later IDs.
- Signal each requested interruption from the operation under test.
  A timeout without that signal fails the test. In a control with no
  crash, the first owner must drain the queue. Recovery by a second owner
  cannot establish progress by the first.
- Fail a timer write before application and after application with a
  lost reply. Verify coverage through the outer retry and settlement
  layers. Test same-time replacement and repair of the running tag.
- Pause a later ID read, request drain and release the read. Verify the
  next call never starts. Check one available permit with a retained
  message, cancellation and a second key.
- Verify that an injected defect changes the expected observation.
  Preserve the first failing input even if every smaller case passes.

Hold the schedule fixed. Change only the demand of each key. Check
that the same two objects merge and flush once with `max_wait`. Include a multi-call reload.
Fail the group and then fail one individual flush. Check both queues
and hooks separately. Compare with a definition that omits `max_wait`.
Measure group size, fallback rate and other keys' latency during retries.

For the combined path, queue 7, 19 and 42. Complete 7 and 19 with held
sends. Leave 42 queued. Pause a promotion and check that a committed
reader sees neither send. Interrupt before and after the decision, after
Kafka commit and before removal. Check the original tag, replacement,
IDs and progress of 42. Repeat with a context commit inside call 19.
Check a failed replacement, an empty flush and an unselected input.
Run the same cases on both stores.

## Feature composition

For the [independent review](../DELIVERY.md#feature-composition), follow
one fire from the queue head through a cross-key flush and settlement.
Trace a drain during a later read and a crash during timer replacement.
Can a call start after drain? Can a retained message prevent the next
load? Check that only the settled prefix can disappear and that a trigger
can still reach the first unfinished entry.

The second feature to integrate includes the [combined trace](#verification-boundaries)
in its review. Share that evidence across both features. Keep the first
feature independent until both implementations coexist.

## Compatibility and release

Verify both directions with retained data from version 0.10.0. Check
queue head and count, timer tags, legacy cache rows, stage markers and
the run IDs of a committed timer. No schema change can establish that
proof alone. An older owner can still remove an entry before settlement.
Use upgraded owners for the safety guarantee.

Custom Rust implementations of `MessageDeferStore` must implement
`complete_through` and `offsets_after`. These replace the old completion
and removal interface. Check explicit error types and wrappers, including
the completion parameter of `DeferError`. Document source changes in the
PR and release notes. Check the four bindings against the public API.

To disable both live and deferred runs, set `PROSODY_MAX_RUN_LENGTH=1`.
Single calls can still share a group. Omit `max_wait` to disable groups.
Drain or transfer ownership before a binary rollback. Verify retained data first. Keep a compatible fixed owner
available to finish recovery. Release and deployment require separate
decisions.
