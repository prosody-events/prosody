//! Compare each queue with an ordered set and the retry count of its head.

use super::super::{MessageDeferStore, MessageRetryCompletionResult};
use crate::{Key, Offset};
use color_eyre::eyre::{Result, WrapErr, ensure};
use quickcheck::{Arbitrary, Gen};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Debug, Clone)]
pub(crate) struct DeferTestInput(pub(crate) Vec<(Key, Operation)>);

#[derive(Debug, Clone)]
pub(crate) enum Operation {
    Head,
    Count,
    First(Offset),
    Additional(Offset),
    Append(Offset),
    Increment(u32),
    Set(u32),
    Delete,
    Legacy(Vec<Offset>, u32),
    /// Read up to this many later entries and commit the prefix.
    Complete(usize, bool),
}

#[derive(Default)]
pub(crate) struct Queue {
    offsets: BTreeSet<Offset>,
    count: u32,
}

impl Arbitrary for DeferTestInput {
    fn arbitrary(g: &mut Gen) -> Self {
        use Operation::*;
        let mut operations = Vec::new();
        let keys: Vec<_> = (0..3 + usize::arbitrary(g) % 3)
            .map(|i| Key::from(format!("test-key-{i}")))
            .collect();
        let mut touched = BTreeSet::new();
        for _ in 0..20 + usize::arbitrary(g) % 30 {
            let key = keys[usize::arbitrary(g) % keys.len()].clone();
            let first = touched.insert(key.clone());
            let offset = i64::from(u32::arbitrary(g));
            let op = match u8::arbitrary(g) % 100 {
                0..=9 if first => {
                    Legacy(vec![offset, offset + 2, offset + 1], u32::arbitrary(g) % 20)
                }
                0..=14 => First(offset),
                15..=34 => Additional(offset),
                35..=54 => Complete(usize::arbitrary(g) % 5, bool::arbitrary(g)),
                55..=64 => Increment(u32::arbitrary(g) % 10),
                65..=74 => Head,
                75..=84 => Count,
                85..=89 => Append(offset),
                90..=94 => Set(u32::arbitrary(g) % 20),
                _ => Delete,
            };
            operations.push((key, op));
        }
        Self(operations)
    }

    fn shrink(&self) -> Box<dyn Iterator<Item = Self>> {
        let ops = self.0.clone();
        Box::new((1..ops.len()).map(move |n| Self(ops[..n].to_vec())))
    }
}

impl Queue {
    pub(crate) fn head(&self) -> Option<(Offset, u32)> {
        self.offsets.first().map(|&head| (head, self.count))
    }

    /// The Cassandra invariant test writes legacy rows without a head.
    pub(crate) fn seed(&mut self, offsets: &[Offset], count: u32) {
        self.offsets.extend(offsets);
        self.count = count;
    }

    pub(crate) async fn apply(
        &mut self,
        store: &impl MessageDeferStore,
        key: &Key,
        op: &Operation,
    ) -> Result<()> {
        use Operation::*;
        match *op {
            Head => ensure!(
                store.get_next_deferred_message(key).await? == self.head(),
                "wrong head"
            ),
            Count => ensure!(
                store.is_deferred(key).await? == self.head().map(|(_, n)| n),
                "wrong count"
            ),
            First(offset) if self.offsets.is_empty() => {
                store.defer_first_message(key, offset).await?;
                self.seed(&[offset], 0);
            }
            First(offset) | Additional(offset) => {
                store.defer_additional_message(key, offset).await?;
                self.offsets.insert(offset);
            }
            Append(offset) => {
                store.append_deferred_message(key, offset).await?;
                self.offsets.insert(offset);
            }
            Increment(count) => {
                let new = store.increment_retry_count(key, count).await?;
                ensure!(new == count.saturating_add(1), "wrong increment");
                if !self.offsets.is_empty() {
                    self.count = new;
                }
            }
            Set(count) => {
                store.set_retry_count(key, count).await?;
                if !self.offsets.is_empty() {
                    self.count = count;
                }
            }
            Delete => {
                store.delete_key(key).await?;
                *self = Self::default();
            }
            Legacy(ref offsets, count) => {
                for &offset in offsets {
                    store.append_deferred_message(key, offset).await?;
                }
                store.set_retry_count(key, count).await?;
                self.seed(offsets, count);
            }
            Complete(limit, failed) => self.complete(store, key, limit, failed).await?,
        }
        Ok(())
    }

    async fn complete(
        &mut self,
        store: &impl MessageDeferStore,
        key: &Key,
        limit: usize,
        failed: bool,
    ) -> Result<()> {
        use MessageRetryCompletionResult::{Completed, MoreMessages};
        let head = self.offsets.first().copied().unwrap_or(0);
        let tail = store.offsets_after(key, head, limit).await?;
        ensure!(
            tail.iter().eq(self.offsets.iter().skip(1).take(limit)),
            "wrong prefix after {head}"
        );
        let last = tail.last().copied().unwrap_or(head);
        self.offsets.retain(|offset| *offset > last);
        let next = self.offsets.first().copied();
        let retry = next.filter(|_| failed);
        self.count = u32::from(retry.is_some());
        let expected = if next.is_some() {
            MoreMessages
        } else {
            Completed
        };
        // A lost reply can repeat the same removal.
        for _ in 0..2_u8 {
            ensure!(
                store.complete_through(key, last, retry).await? == expected,
                "wrong completion"
            );
            ensure!(
                store.get_next_deferred_message(key).await? == self.head(),
                "wrong successor"
            );
        }
        Ok(())
    }
}

/// Check each query and the final head of every key.
pub(crate) async fn prop_defer_store_model_equivalence(
    store: &impl MessageDeferStore,
    input: DeferTestInput,
) -> Result<()> {
    let mut queues = BTreeMap::<Key, Queue>::new();
    for (i, (key, op)) in input.0.iter().enumerate() {
        if !queues.contains_key(key) {
            store.delete_key(key).await?;
        }
        queues
            .entry(key.clone())
            .or_default()
            .apply(store, key, op)
            .await
            .wrap_err_with(|| format!("operation {i} {op:?} on {key}"))?;
    }
    for (key, queue) in queues {
        ensure!(
            store.get_next_deferred_message(&key).await? == queue.head(),
            "wrong final head for {key}"
        );
    }
    Ok(())
}
