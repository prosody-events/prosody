//! A commit or an abort follows the decision table for librdkafka results,
//! and the pool lends a producer again only after a confirmed outcome. A
//! send that fails or stops never commits.

use super::{Call, Owner, Script, Scripted, pool, record};
use crate::Topic;
use crate::producer::transaction::{SendError, TransactionError};
use color_eyre::Result;
use color_eyre::eyre::{bail, ensure};
use futures::FutureExt;
use quickcheck::{Arbitrary, Gen};
use quickcheck_macros::quickcheck;
use std::sync::Arc;
use std::time::Duration;
use tokio::runtime::Builder;
use tokio::time::timeout;

/// The records of each send in [`ends_keep_the_producer`].
const RECORDS: usize = 4;

/// The outcome that the decision table gives.
#[derive(Debug, PartialEq, Eq)]
enum Outcome {
    Ended,
    Aborted,
    Unresolved,
}

/// Where a caller stops a transaction.
#[derive(Clone, Copy, Debug)]
enum Stop {
    /// It drops the future of a commit after a complete send.
    Commit,
    /// The full queue refuses record `n` of the send. The caller drops the
    /// future of the abort.
    Refused(usize),
    /// It cancels the send while the delivery of record `n` waits.
    Cancelled(usize),
}

impl Arbitrary for Scripted {
    fn arbitrary(g: &mut Gen) -> Self {
        *g.choose(&[Self::Retriable, Self::Abortable, Self::Unknown])
            .unwrap_or(&Self::Retriable)
    }
}

impl Arbitrary for Stop {
    fn arbitrary(g: &mut Gen) -> Self {
        let n = usize::arbitrary(g) % RECORDS;
        *g.choose(&[Self::Commit, Self::Refused(n), Self::Cancelled(n)])
            .unwrap_or(&Self::Commit)
    }
}

/// The outcome and the calls of an end with the scripted `failures`.
///
/// A retriable failure retries the same call. An abortable commit aborts, and
/// the commit then ends as aborted. Any other failure leaves the outcome
/// unknown.
fn model(commit: bool, failures: &[Scripted]) -> (Outcome, Vec<Call>) {
    let mut failures = failures.iter();
    let mut calls = vec![Call::Begin];
    let mut call = if commit { Call::Commit } else { Call::Abort };
    loop {
        calls.push(call);
        match failures.next() {
            None if call == Call::Commit || !commit => return (Outcome::Ended, calls),
            None => return (Outcome::Aborted, calls),
            Some(Scripted::Retriable) => {}
            Some(Scripted::Abortable) if call == Call::Commit => call = Call::Abort,
            Some(_) => return (Outcome::Unresolved, calls),
        }
    }
}

/// An end returns the outcome of the decision table, and makes each call on
/// the same producer. The next lease reuses that producer only when Kafka
/// confirmed the outcome. Otherwise the pool creates a new one.
///
/// Falsify: return an unresolved producer to its slot, give up on a
/// retriable failure, or skip the abort after an abortable commit.
#[quickcheck]
fn ends_follow_the_table(commit: bool, failures: Vec<Scripted>) -> Result<()> {
    let runtime = Builder::new_current_thread().enable_time().build()?;
    runtime.block_on(async {
        let failures = failures.into_iter().take(4).collect::<Vec<_>>();
        let script = Arc::new(Script::default());
        script.failures.lock().extend(failures.iter().copied());
        let transactions = pool(1, &script)?;
        let requester = transactions.requester(Owner::default());

        let lease = requester.begin(transactions.reserve(&[]).await?).await?;
        let ended = if commit {
            lease.commit().await
        } else {
            lease.abort().await
        };
        let outcome = match ended {
            Ok(()) => Outcome::Ended,
            Err(TransactionError::Aborted(_)) => Outcome::Aborted,
            Err(TransactionError::Unresolved(_)) => Outcome::Unresolved,
        };
        let (expected, calls) = model(commit, &failures);
        assert_eq!(outcome, expected, "the end left the table");
        assert_eq!(script.calls_of(0), calls, "the end left its producer");

        script.failures.lock().clear();
        let next = requester.begin(transactions.reserve(&[]).await?).await?;
        let created = if expected == Outcome::Unresolved {
            2
        } else {
            1
        };
        assert_eq!(
            script.created(),
            created,
            "the pool reused the wrong producer"
        );
        next.abort().await?;
        Ok(())
    })
}

/// The producer stays leased until the end of its transaction completes, also
/// when the caller stops its wait. A send that fails, or that the caller
/// cancels while a delivery waits, never commits: its transaction aborts.
///
/// Falsify: return the slot to the pool before the end completes, return the
/// lease from a failed send, commit in `Failed::abort`, or commit when a lease
/// drops.
#[quickcheck]
fn ends_keep_the_producer(stop: Stop) -> Result<()> {
    let runtime = Builder::new_current_thread().enable_time().build()?;
    runtime.block_on(async {
        let mut delays = vec![Duration::ZERO; RECORDS];
        let mut refuse = None;
        match stop {
            Stop::Commit => {}
            Stop::Refused(n) => refuse = Some(n),
            Stop::Cancelled(n) => delays[n] = Duration::from_hours(1),
        }
        let script = Arc::new(Script {
            delays,
            refuse,
            ..Script::default()
        });
        let transactions = pool(1, &script)?;
        let first = transactions.requester(Owner::default());
        let second = transactions.requester(Owner::default());
        let topic = Topic::from("orders");
        let records = (1..=RECORDS)
            .map(|n| record(topic, &"k".repeat(n), None))
            .collect::<Vec<_>>();

        let hold = script.hold.write().await;
        let lease = first.begin(transactions.reserve(&records).await?).await?;
        let ending = script.ending.notified();
        let end = match stop {
            Stop::Commit => {
                let lease = lease
                    .send(&records, drop)
                    .await
                    .map_err(|failed| failed.error)?;
                drop(lease.commit());
                Call::Commit
            }
            Stop::Refused(_) => {
                let Err(failed) = lease.send(&records, drop).await else {
                    bail!("the refused send returned its lease");
                };
                ensure!(matches!(failed.error, SendError::Kafka(_)), "{failed:?}");
                drop(failed.abort());
                Call::Abort
            }
            Stop::Cancelled(_) => {
                let sent = lease.send(&records, drop).now_or_never();
                ensure!(sent.is_none(), "the send did not wait for its delivery");
                Call::Abort
            }
        };
        timeout(Duration::from_secs(10), ending).await?;

        let status = transactions.pool.status();
        assert_eq!(status.available, 0, "the end returned its producer early");
        drop(hold);
        let next = second.begin(transactions.reserve(&[]).await?).await?;
        next.commit().await?;
        assert_eq!(script.created(), 1, "the end lost its producer");
        assert_eq!(
            script.calls_of(0),
            [Call::Begin, end, Call::Begin, Call::Commit]
        );
        Ok(())
    })
}
