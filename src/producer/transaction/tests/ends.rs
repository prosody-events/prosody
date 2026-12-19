//! A commit or an abort follows the decision table for librdkafka results,
//! and the pool lends a producer again only after a confirmed outcome.

use super::{Call, Owner, Script, Scripted, pool};
use crate::producer::transaction::TransactionError;
use color_eyre::Result;
use quickcheck::{Arbitrary, Gen};
use quickcheck_macros::quickcheck;
use std::sync::Arc;
use tokio::runtime::Builder;

/// The outcome that the decision table gives.
#[derive(Debug, PartialEq, Eq)]
enum Outcome {
    Ended,
    Aborted,
    Unresolved,
}

impl Arbitrary for Scripted {
    fn arbitrary(g: &mut Gen) -> Self {
        *g.choose(&[Self::Retriable, Self::Abortable, Self::Unknown])
            .unwrap_or(&Self::Retriable)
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
