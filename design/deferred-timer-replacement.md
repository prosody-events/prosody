# Preserve the next delivery of a deferred timer

**Proposal** · [Implementation and verification](https://github.com/prosody-events/prosody/issues/242) · [Transactional sends](transactional-sends.md#deferred-timers-at-their-own-fire-time)

A deferred application timer fires for a key at time T. Its handler asks
for another delivery at T to finish the work. A crash after commit can
leave the state complete and the next delivery missing. Recovery skips
the committed handler, so it cannot repeat the schedule.

## One row and one eligible delivery

Use the original application time T, even when the retry fires later.
The segment, key, timer type and time stay the same. Keep the current
tag A until the outcome is known. Only one delivery can run.

Keep at most one successor on the same deferred row. Give it a fresh
tag B distinct from A. Preserve B and its trace context on replay.
Repeated schedules of a waiting successor keep its tag. A late
completion of A must never remove B.

## Resolve the successor

Use one enum. Only the three variants with B carry successor data.
Each row below requires a different result for at least one outcome.

| Stored state | A retries | A succeeds |
| --- | --- | --- |
| Empty | No successor | Remove A |
| Adding(B) | Discard B | Replace A with B |
| Waiting(B) | Keep B waiting | Replace A with B |
| Cancelling(B) | Keep B waiting | Remove A |

Use [the existing timer changes](../src/timers/change/mod.rs) to find
the final request at T. Include schedules, cancellations and both forms
of clear. Keep writes before clears. Preserve A and the retry that covers
it. Never also register B with the timer manager. In `scheduled()`, hide
the current delivery and show a requested successor once.

An explicit commit applies its timer changes at the timer write.
A schedule establishes Waiting. A cancellation establishes Empty.
The current handler can still run again. A later permanent failure
retains the last applied timer change. Timer writes stay outside Kafka.
If another part of the commit fails after the timer write, that write
can still take effect.

At the final flush, a new schedule changes Empty to Adding.
A cancellation changes Waiting to Cancelling. Skip unchanged results.
Write the change alongside the other flush work. Require success before
the decision, first promotion or final dedup write. A rejection or
permanent failure discards only the tentative change. Resolve it before
a failure marker can obscure the outcome.

## Recovery

Finish [send recovery](transactional-sends.md#recovery-before-dispatch)
and keyed-state admission first. Reuse the dedup result for A.

- On a confirmed hit, skip the handler and apply the success column.
- On a confirmed miss, restore Adding to Empty or Cancelling to Waiting
  before A runs again. A later attempt might make no timer calls.
- On incomplete admission, a read error or expired evidence, preserve
  the row and stop the affected owner. Never infer an abort from missing
  evidence outside the recovery window.

Bound a safe miss by the original write time and the shortest applicable
dedup retention. A retry must not extend that window. Resolve the row
before a later operation can overwrite the same coordinate.

Under the existing key owner, replace A in place and reset the retry
count. Update the queue head only if it names A. Preserve an earlier
head and keep retry coverage even when B is the only row.
After an uncertain write, invalidate the cache and read the row again.
If A is gone or the tag changed, do not repeat its removal or recreate it.

## Storage and cost

Use the same transitions in memory and Cassandra. Store the optional
successor on the clustering row. Include it in the existing minimum
hint and cache when that row is first. Update the row and any affected
static fields in one partition mutation. Keep their expiry consistent.
A single successor per key cannot cover changes at different times.

Read older rows as Empty. Upgrade readers and exclude incompatible
writers before the first successor write. After that write, retain
compatible owners until all successor state drains. Keep one segment
format across input selections.

Add no table, Kafka transaction, decision field or separate dedup query.
Keep ordinary paths free of extra store requests. For one new successor
at final flush, target two queue mutations. Prepare B, then replace A.
Skip the successor probe when B takes the row. Count effective changes
at explicit commits and repairs after aborted attempts separately.

## Verification

Extend the existing reload, crash and store equivalence properties.
Inspect raw tags and actual deliveries before any deduplication of times.
Check zero sends, ordinary sends and transactional sends with clean
and staged state. Interrupt both sides of the decision and recovery.
Lose a write reply and replay completion after B has become active.

Check a permanent failure after an explicit commit. Abort a later
cancellation, then retry without timer calls. Exercise an earlier head,
a later row, clears, cache eviction, expired evidence and older rows.
Compare both stores. Measure request counts, bytes and p99 latency
against the same workload before the fix.
