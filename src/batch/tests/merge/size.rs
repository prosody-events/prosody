//! The size rule: when a group closes and flushes.

use super::{Context, FAILED, MAX_WAIT, in_groups};
use crate::batch::tests;
use crate::batch::tests::paused;
use crate::batch::tests::probe::Probe;
use crate::batch::tests::probe::{Fault, Log, Make, PLAIN, Script};
use crate::batch::{batch, register};
use crate::consumer::event_context::EventContext;
use color_eyre::eyre::{Result, ensure};
use futures::future::join_all;
use quickcheck::{Arbitrary, Gen, QuickCheck, TestResult};
use std::num::NonZeroUsize;
use tokio::time::Instant;

/// One merger with a size limit, and the sizes of the members that join it at
/// the same time, in join order. Each size is below the limit, so each member
/// joins.
#[derive(Clone, Debug)]
struct Case {
    limit: NonZeroUsize,
    sizes: Vec<usize>,
}

/// A forming group closes immediately when the size rule refuses its next
/// member, or when its sum reaches the limit. Each member of a closed group
/// then ends before the `max_wait`. So does a member that a closed group of one
/// gives back. Each member of the last group ends at the `max_wait`, unless its
/// sum reaches the limit.
#[test]
fn prop_full_group_closes_before_the_max_wait() {
    QuickCheck::new().quickcheck((|case| paused(closes(case))) as fn(Case) -> TestResult);
}

/// Checks [`prop_full_group_closes_before_the_max_wait`] for one case.
async fn closes(case: Case) -> Result<()> {
    let script = Script {
        max_size: Some(case.limit),
        ..PLAIN
    };
    let definition = batch(Make::new(0, script, &Log::default())).max_size(case.limit);
    let (handle, tables, mergers) =
        register(definition.max_wait(MAX_WAIT), in_groups(case.sizes.len()))?;
    let (handle, tables) = (&handle, &tables);

    // The size of an object is the sum of the weights of its records, so
    // record `4 × index + size` has the weight `size`.
    let start = Instant::now();
    let members = case.sizes.iter().enumerate().map(|(index, size)| {
        let record = 4 * index + size;
        async move {
            let attempt = tests::attempt(tables, Context::new(), |holding| async move {
                let hold = |probe: &mut Probe| probe.hold(record, Fault::default());
                holding.batch(handle, hold).map_err(|_| FAILED)
            });
            (attempt.await.is_ok(), start.elapsed() < MAX_WAIT)
        }
    });
    let ended = join_all(members).await;
    mergers.close().await;

    ensure!(ended.iter().all(|&(ok, _)| ok), "a member failed");
    let early: Vec<_> = ended.into_iter().map(|(_, early)| early).collect();
    let expected = model(&case);
    ensure!(
        early == expected,
        "the members ended before the max_wait: {early:?}, model {expected:?}"
    );
    Ok(())
}

/// Whether each member of `case` ends before the `max_wait`. The members join
/// in order. A forming group takes the next member while its sum is below the
/// limit and stays within it with that member.
fn model(case: &Case) -> Vec<bool> {
    let limit = case.limit.get();
    let mut early = vec![false; case.sizes.len()];
    let (mut first, mut sum) = (0, 0);
    for (index, &size) in case.sizes.iter().enumerate() {
        if index > first && (sum >= limit || sum + size > limit) {
            early[first..index].fill(true);
            (first, sum) = (index, 0);
        }
        sum += size;
    }
    early[first..].fill(sum >= limit);
    early
}

impl Arbitrary for Case {
    fn arbitrary(g: &mut Gen) -> Self {
        let limit = usize::from(u8::arbitrary(g) % 8) + 1;
        let count = usize::from(u8::arbitrary(g) % 10) + 1;
        let size = |g: &mut Gen| usize::from(u8::arbitrary(g)) % limit.min(4);
        Self {
            limit: NonZeroUsize::MIN.saturating_add(limit - 1),
            sizes: (0..count).map(|_| size(g)).collect(),
        }
    }

    /// Drops members, and makes sizes smaller.
    fn shrink(&self) -> Box<dyn Iterator<Item = Self>> {
        let limit = self.limit;
        let shrunk = self.sizes.shrink().filter(|sizes| !sizes.is_empty());
        Box::new(shrunk.map(move |sizes| Self { limit, sizes }))
    }
}
