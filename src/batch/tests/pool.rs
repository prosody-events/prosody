//! The row pool of a subscription.

use crate::batch::table::{BatchRegistration, Row};
use color_eyre::eyre::{Result, bail, ensure};
use futures::FutureExt;
use quickcheck::{Arbitrary, Gen, QuickCheck};
use std::collections::BTreeSet;

/// A sequence of claims and releases on a pool of `rows` rows.
#[derive(Clone, Debug)]
struct Pool {
    rows: u8,
    releases: Vec<Option<u8>>,
}

impl Arbitrary for Pool {
    fn arbitrary(g: &mut Gen) -> Self {
        Self {
            rows: u8::arbitrary(g) % 4 + 1,
            releases: Vec::arbitrary(g),
        }
    }

    fn shrink(&self) -> Box<dyn Iterator<Item = Self>> {
        let rows = self.rows;
        Box::new(
            self.releases
                .shrink()
                .map(move |releases| Self { rows, releases }),
        )
    }
}

/// A claim returns a row that no live claim owns, and waits only when every
/// row is claimed. A release frees the row for the next claim, and wakes a
/// claim that waits.
#[test]
fn prop_row_pool() {
    fn property(pool: Pool) -> Result<bool> {
        let rows = usize::from(pool.rows);
        let subscription = BatchRegistration::new(rows, 0);
        let mut held: Vec<Row> = Vec::new();
        let mut waiting = None;
        for release in pool.releases {
            match release.filter(|_| !held.is_empty()) {
                None => {
                    let mut claim = Box::pin(subscription.claim());
                    match claim.as_mut().now_or_never() {
                        Some(row) if held.len() < rows => held.push(row),
                        Some(_) => bail!("a claim beyond the pool succeeded"),
                        None if held.len() < rows => bail!("a claim waited while a row was free"),
                        None => {
                            waiting.get_or_insert(claim);
                        }
                    }
                }
                Some(index) => {
                    held.swap_remove(usize::from(index) % held.len());
                    if let Some(mut claim) = waiting.take() {
                        let Some(row) = claim.as_mut().now_or_never() else {
                            bail!("a release did not wake the waiting claim");
                        };
                        held.push(row);
                    }
                }
            }
            let indices: BTreeSet<usize> = held.iter().map(|row| row.index).collect();
            ensure!(
                indices.len() == held.len(),
                "two claims hold one row: {indices:?}"
            );
        }
        Ok(true)
    }
    QuickCheck::new().quickcheck(property as fn(Pool) -> Result<bool>);
}
