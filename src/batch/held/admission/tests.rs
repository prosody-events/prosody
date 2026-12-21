//! The admission rule at each boundary, at equality and one unit over.

use super::{Admission, Admitted, Size, admit};
use crate::Topic;
use crate::decision::limits::{Budget, DESTINATIONS, Limits, TRANSACTION};
use color_eyre::eyre::{Result, ensure};
use quickcheck::{Arbitrary, Gen, QuickCheck, TestResult};
use std::collections::BTreeSet;

/// The grouping target.
const TARGET: Budget = TRANSACTION;

/// The call limit of the boundary cases: 10,000 records, the release
/// requirement, and twice the target bytes.
const CALL: Budget = Budget {
    records: 10_000,
    bytes: 2 * TRANSACTION.bytes,
};

/// What admission must do, by name, so a failure message reads well.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Outcome {
    Reject,
    Alone,
    Queue,
    Join,
}

/// A batch and a run whose counts sit near the limits, and the call limit.
#[derive(Clone, Debug)]
struct Case {
    call: Budget,
    /// The records, bytes, and topics of the batch. Its topics are `b0`,
    /// `b1`, and so on.
    batch: (usize, usize, usize),
    /// The records, bytes, and topics of the run. Its first `shared` topics
    /// are topics of the batch, and the rest are `r0`, `r1`, and so on.
    run: (usize, usize, usize),
    shared: usize,
}

impl Arbitrary for Case {
    fn arbitrary(g: &mut Gen) -> Self {
        let pick = |g: &mut Gen, values: &[usize]| *g.choose(values).unwrap_or(&0);
        let target = TARGET;
        let call = Budget {
            records: target.records + pick(g, &[0, 1, 8_976]),
            bytes: target.bytes + pick(g, &[0, 1, target.bytes]),
        };
        // Each count is zero, one, or a limit with one unit less or more.
        let near = |g: &mut Gen, limits: [usize; 2]| {
            let limit = pick(g, &limits);
            pick(g, &[0, 1, limit.saturating_sub(1), limit, limit + 1])
        };
        let topics = [DESTINATIONS, DESTINATIONS / 2];
        let batch = (
            near(g, [target.records, call.records]),
            near(g, [target.bytes, call.bytes]),
            near(g, topics),
        );
        let run = (
            near(g, [target.records, call.records]),
            near(g, [target.bytes, call.bytes]),
            near(g, topics),
        );
        let shared = usize::arbitrary(g) % (1 + run.2.min(batch.2));
        Self {
            call,
            batch,
            run,
            shared,
        }
    }
}

impl Case {
    /// The topics of the batch and of the run.
    fn topics(&self) -> (Vec<Topic>, Vec<Topic>) {
        let batch: Vec<Topic> = (0..self.batch.2).map(|at| topic("b", at)).collect();
        let fresh = (0..self.run.2 - self.shared).map(|at| topic("r", at));
        let run = batch[..self.shared].iter().copied().chain(fresh).collect();
        (batch, run)
    }

    /// What admission must do, from the limits as the design states them.
    fn expected(&self) -> Outcome {
        let (batch, run) = self.topics();
        let within = |(records, bytes): (usize, usize), topics: usize, limit: Budget| {
            records <= limit.records && bytes <= limit.bytes && topics <= DESTINATIONS
        };
        let alone = (self.run.0, self.run.1);
        let union: BTreeSet<_> = batch.iter().chain(&run).collect();
        let joined = (self.batch.0 + self.run.0, self.batch.1 + self.run.1);
        if !within(alone, self.run.2, self.call) {
            Outcome::Reject
        } else if !within(alone, self.run.2, TARGET) {
            Outcome::Alone
        } else if !within(joined, union.len(), TARGET) {
            Outcome::Queue
        } else {
            Outcome::Join
        }
    }
}

/// Admission follows the table of the design for every count near a limit:
/// it rejects a run over the call limit or over the destinations, runs a run
/// over a target alone, queues a run whose combination exceeds a target, and
/// joins every other run. Admitted work keeps the exact size of its run.
#[test]
fn prop_admission_follows_the_limits() {
    QuickCheck::new().quickcheck((|case| check(&case)) as fn(Case) -> TestResult);
}

fn check(case: &Case) -> TestResult {
    let result = (|| {
        let limits = Limits::new(case.call)?;
        let (batch, run) = case.topics();
        let batch = size(case.batch.0, case.batch.1, batch);
        let run = size(case.run.0, case.run.1, run);
        let admitted = admit(limits, &batch, run.clone());
        let expected = case.expected();
        ensure!(
            outcome(&admitted) == expected,
            "admission gave {admitted:?}, not {expected:?}"
        );
        if let Admission::Alone(Admitted(size)) | Admission::Join(Admitted(size)) = &admitted {
            ensure!(
                *size == run,
                "admission changed the size {run:?} to {size:?}"
            );
        }
        Ok(())
    })();
    result.map_or_else(
        |error: color_eyre::Report| TestResult::error(error.to_string()),
        |()| TestResult::passed(),
    )
}

/// Each count of a run, at its limit and one unit over, alone and in the
/// combination with a batch.
#[test]
fn each_limit_admits_equality_and_refuses_one_unit_over() -> Result<()> {
    let limits = Limits::new(CALL)?;
    let empty = size(0, 0, Vec::new());
    let one = |count: usize, prefix| (0..count).map(move |at| topic(prefix, at)).collect();
    let cases = [
        // The call limit, alone.
        (&empty, size(CALL.records, 0, one(1, "r")), Outcome::Alone),
        (
            &empty,
            size(CALL.records + 1, 0, one(1, "r")),
            Outcome::Reject,
        ),
        (&empty, size(1, CALL.bytes, one(1, "r")), Outcome::Alone),
        (
            &empty,
            size(1, CALL.bytes + 1, one(1, "r")),
            Outcome::Reject,
        ),
        (&empty, size(1, 0, one(DESTINATIONS, "r")), Outcome::Join),
        (
            &empty,
            size(1, 0, one(DESTINATIONS + 1, "r")),
            Outcome::Reject,
        ),
        // The target, alone.
        (&empty, size(TARGET.records, 0, one(1, "r")), Outcome::Join),
        (
            &empty,
            size(TARGET.records + 1, 0, one(1, "r")),
            Outcome::Alone,
        ),
        (&empty, size(1, TARGET.bytes, one(1, "r")), Outcome::Join),
        (
            &empty,
            size(1, TARGET.bytes + 1, one(1, "r")),
            Outcome::Alone,
        ),
    ];
    for (batch, run, expected) in cases {
        let admitted = admit(limits, batch, run.clone());
        ensure!(
            outcome(&admitted) == expected,
            "{run:?} alone gave {admitted:?}, not {expected:?}"
        );
    }

    // The target, in combination. The batch leaves one unit of each count.
    let batch = size(
        TARGET.records - 1,
        TARGET.bytes - 1,
        one(DESTINATIONS - 1, "b"),
    );
    let combined = [
        (size(1, 1, one(1, "r")), Outcome::Join),
        (size(2, 1, one(1, "b")), Outcome::Queue),
        (size(1, 2, one(1, "b")), Outcome::Queue),
        (size(1, 1, one(2, "r")), Outcome::Queue),
        (size(1, 1, one(DESTINATIONS - 1, "b")), Outcome::Join),
    ];
    for (run, expected) in combined {
        let admitted = admit(limits, &batch, run.clone());
        ensure!(
            outcome(&admitted) == expected,
            "{run:?} after {batch:?} gave {admitted:?}, not {expected:?}"
        );
    }
    Ok(())
}

/// The name of `admission`.
fn outcome(admission: &Admission) -> Outcome {
    match admission {
        Admission::Reject => Outcome::Reject,
        Admission::Alone(_) => Outcome::Alone,
        Admission::Queue => Outcome::Queue,
        Admission::Join(_) => Outcome::Join,
    }
}

/// The size of `records` records of `bytes` bytes in all, to `topics`.
fn size(records: usize, bytes: usize, topics: Vec<Topic>) -> Size {
    Size {
        budget: Budget { records, bytes },
        topics: topics.into_iter().collect(),
    }
}

/// The topic `prefix` and `at`.
fn topic(prefix: &str, at: usize) -> Topic {
    format!("{prefix}{at}").as_str().into()
}
