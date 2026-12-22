//! Read the selected delivery once per attempt. An uncertain write or a
//! change of owner discards the proof that the selected row is still live.

use super::row::{Bound, expiry, successor_ttl};
use super::{CachedTimerEntry, CassandraTimerDeferStore, Row, revision};
use crate::Key;
use crate::cassandra::bind_ttl;
use crate::consumer::middleware::defer::cache::Cached;
use crate::consumer::middleware::defer::error::CassandraDeferStoreError;
use crate::consumer::middleware::defer::timer::store::{
    Change, Insert, Next, Prepared, Retry, Selected, Snapshot, Stamp, TimerConflict, validate,
};
use crate::timers::Trigger;
use crate::timers::datetime::CompactDateTime;
use scylla::value::MaybeUnset;
use std::time::Instant;
use uuid::Uuid;

/// Appends can replace a single delivery. Explicit commits only change
/// the request. A completion replaces the original delivery.
enum Write {
    Append(Insert, bool),
    Explicit,
    Complete { clear: bool, stage: Option<Stamp> },
}

/// Reuse the search result only while the selected and later rows are live.
#[derive(Debug)]
pub(in super::super) struct Read {
    snapshot: Snapshot,
    later: Option<Row>,
    had_successor: bool,
}

pub(super) struct Queue<'a> {
    store: &'a CassandraTimerDeferStore,
    segment: Uuid,
    key: &'a Key,
    cached: Cached<Option<CachedTimerEntry>>,
}

impl Retry {
    fn bind(self) -> MaybeUnset<i32> {
        match self {
            Self::Keep => MaybeUnset::Unset,
            Self::Reset => MaybeUnset::Set(0),
        }
    }
}

impl<'a> Queue<'a> {
    pub(super) async fn new(
        store: &'a CassandraTimerDeferStore,
        key: &'a Key,
    ) -> Result<Self, CassandraDeferStoreError> {
        let (segment, cached) = store.resolve_cache_or_read(key).await?;
        Ok(Self {
            store,
            segment,
            key,
            cached,
        })
    }

    fn entry(&self) -> Option<&CachedTimerEntry> {
        self.cached.value.as_ref()
    }

    /// Only a possible duplicate behind the minimum needs a point read.
    pub(super) async fn row(
        &self,
        time: CompactDateTime,
    ) -> Result<Option<Row>, CassandraDeferStoreError> {
        let Some(entry) = self.entry() else {
            return Ok(None);
        };
        if time == entry.head.time {
            return Ok(Some(entry.head.clone()));
        }
        if time < entry.head.time
            || !matches!(entry.bound, Bound::AtMost(last) if i32::from(time) <= last)
        {
            return Ok(None);
        }
        let start = Instant::now();
        Ok(self
            .store
            .lookup(self.segment, self.key, time)
            .await?
            .map(|(row, ttl)| row.decode(self.store, start, ttl))
            .transpose()?)
    }

    async fn later(&self, time: CompactDateTime) -> Result<Option<Row>, CassandraDeferStoreError> {
        let bound = self.entry().ok_or(TimerConflict::Stale)?.bound;
        let start = Instant::now();
        Ok(self
            .store
            .first(self.segment, self.key, Some(time), bound)
            .await?
            .map(|(row, ttl)| row.decode(self.store, start, ttl))
            .transpose()?)
    }

    pub(super) async fn selected(
        &self,
        selected: &Selected,
    ) -> Result<Row, CassandraDeferStoreError> {
        selected.check(self.store.assignment)?;
        let timer = &selected.trigger;
        if self.entry().is_some_and(|entry| {
            entry.head.time < timer.time
                && selected
                    .snapshot
                    .is_some_and(|snapshot| snapshot.revision == entry.revision)
        }) {
            return Ok(Row::selected(selected));
        }
        self.row(timer.time)
            .await?
            .filter(|row| row.tag == timer.tag)
            .ok_or_else(|| TimerConflict::Stale.into())
    }

    pub(super) async fn insert(
        &self,
        trigger: &Trigger,
        insert: Insert,
    ) -> Result<(), CassandraDeferStoreError> {
        let replaces = match self.row(trigger.time).await? {
            Some(row) if insert.preserves(row.next.as_ref()) => return Ok(()),
            previous => previous.is_some(),
        };
        let ttl = self.store.store.calculate_ttl(trigger.time);
        let row = Row {
            time: trigger.time,
            tag: trigger.tag,
            context: trigger.context(),
            next: None,
            expiry: expiry(Instant::now(), Some(ttl)),
            legacy: false,
        };
        self.put(row, ttl, Write::Append(insert, replaces)).await
    }

    pub(super) async fn change(
        &self,
        selected: &Selected,
        next: Option<&Next>,
    ) -> Result<(), CassandraDeferStoreError> {
        let mut row = self.selected(selected).await?;
        validate(row.tag, next)?;
        if row.next.as_ref().map(|n| n.tag) == next.map(|n| n.tag) {
            return Ok(());
        }
        row.next = next.cloned();
        let ttl = row.ttl()?;
        self.put(row, ttl, Write::Explicit).await
    }

    /// An applied stage precedes the time lookup. The time and tag may
    /// already name a later delivery.
    pub(super) async fn recover(
        &self,
        time: CompactDateTime,
        tag: i32,
        next: Option<Next>,
        stage: Option<Stamp>,
    ) -> Result<Prepared, CassandraDeferStoreError> {
        validate(tag, next.as_ref())?;
        let applied = self.entry().and_then(|entry| entry.applied);
        if stage.is_none_or(|(id, _)| Some(id) != applied)
            && let Some(row) = self.row(time).await?.filter(|row| row.tag == tag)
        {
            return self.plan(row, next, stage).await;
        }
        Ok(Prepared::unchanged(
            self.key.clone(),
            self.entry().is_none(),
        ))
    }

    pub(super) async fn plan(
        &self,
        row: Row,
        next: Option<Next>,
        stage: Option<Stamp>,
    ) -> Result<Prepared, CassandraDeferStoreError> {
        validate(row.tag, next.as_ref())?;
        let entry = self.entry().ok_or(TimerConflict::Stale)?;
        if let Some((id, ttl)) = stage
            && (Some(id) == entry.applied || bind_ttl(Some(ttl)) == 0_i32)
        {
            return Err(TimerConflict::Invalid.into());
        }
        row.ttl()?;
        let advance = next.is_none() && row.time == entry.head.time;
        let later = if advance {
            self.later(row.time).await?
        } else {
            None
        };
        Ok(Prepared {
            key: self.key.clone(),
            drains: advance && later.is_none(),
            change: Some(Change {
                assignment: self.store.assignment,
                time: row.time,
                tag: row.tag,
                next,
                stage,
                wakeup: None,
                read: Some(Read {
                    snapshot: Snapshot {
                        revision: entry.revision,
                        expiry: row.expiry,
                    },
                    later,
                    had_successor: row.next.is_some(),
                }),
            }),
        })
    }

    pub(super) async fn finish(&self, mut change: Change) -> Result<(), CassandraDeferStoreError> {
        if change.assignment != self.store.assignment {
            return Err(TimerConflict::Stale.into());
        }
        let wakeup = change.wakeup;
        let mut read = change.read.take().ok_or(TimerConflict::Invalid)?;
        if self
            .entry()
            .is_none_or(|entry| entry.revision != read.snapshot.revision)
            || read
                .snapshot
                .expiry
                .is_some_and(|end| end.saturating_duration_since(Instant::now()).as_secs() == 0)
            || read.later.as_ref().is_some_and(|row| row.ttl().is_err())
        {
            let checked = self
                .recover(change.time, change.tag, change.next, change.stage)
                .await?;
            let Some(current) = checked.change else {
                return Ok(());
            };
            change = current;
            read = change.read.take().ok_or(TimerConflict::Invalid)?;
        }
        if let Some(next) = change.next {
            let ttl = successor_ttl(self.store, change.time, wakeup)?;
            let row = Row {
                time: change.time,
                tag: next.tag,
                context: next.context,
                next: None,
                expiry: expiry(Instant::now(), Some(ttl)),
                legacy: false,
            };
            return self
                .put(
                    row,
                    ttl,
                    Write::Complete {
                        clear: read.had_successor,
                        stage: change.stage,
                    },
                )
                .await;
        }
        self.remove(change.time, Retry::Reset, read.later, change.stage)
            .await
    }

    async fn put(&self, row: Row, ttl: i32, write: Write) -> Result<(), CassandraDeferStoreError> {
        let store = self.store;
        let key = self.key.as_ref();
        let segment = self.segment;
        let encoded = row.encode(store);
        let prior = self.entry();
        let (retry, clear, stage) = match write {
            Write::Append(insert, _) => (insert.retry(), false, None),
            Write::Explicit => (Retry::Keep, true, None),
            Write::Complete { clear, stage } => (Retry::Reset, clear, stage),
        };
        let retry = if prior.is_none() { Retry::Reset } else { retry };
        let retry_count = if retry == Retry::Keep {
            prior.map_or(0, |entry| entry.retry_count)
        } else {
            0
        };
        let bound = prior.map_or(Bound::OnlyHead, |entry| {
            entry.bound.append(entry.head.time, row.time)
        });
        let revision = match write {
            Write::Append(_, true) | Write::Complete { .. } => revision(),
            Write::Explicit | Write::Append(_, false) => {
                prior.map_or_else(revision, |entry| entry.revision)
            }
        };
        let applied = stage
            .map(|(id, _)| id)
            .or_else(|| prior.and_then(|entry| entry.applied));
        let (head, hint) = match prior {
            Some(entry) if entry.head.time < row.time => (entry.head.clone(), MaybeUnset::Unset),
            _ => (row, MaybeUnset::Set(&encoded)),
        };
        let cached = self
            .cached
            .then(
                (),
                stage.map_or(0_i32, |(_, retention)| i32::from(retention)),
            )
            .then(
                Some(CachedTimerEntry {
                    head,
                    bound,
                    applied,
                    retry_count,
                    revision,
                }),
                ttl,
            );
        let successor = if encoded.successor.is_some() || clear {
            MaybeUnset::Set(encoded.successor.as_ref())
        } else {
            MaybeUnset::Unset
        };
        let write = async {
            if let Some((id, retention)) = stage {
                store
                    .store
                    .execute_unpaged_discard(
                        &store.queries.put_stamped,
                        (
                            segment,
                            key,
                            encoded.time,
                            &encoded.span,
                            encoded.tag,
                            successor,
                            retry.bind(),
                            hint,
                            ttl,
                            retention,
                            id,
                            segment,
                            key,
                        ),
                    )
                    .await
            } else {
                store
                    .store
                    .execute_unpaged_discard(
                        &store.queries.put,
                        (
                            segment,
                            key,
                            encoded.time,
                            &encoded.span,
                            encoded.tag,
                            successor,
                            retry.bind(),
                            hint,
                            ttl,
                        ),
                    )
                    .await
            }
        };
        store.cache.write(self.key, cached, write).await?;
        Ok(())
    }

    pub(super) async fn discard(
        &self,
        time: CompactDateTime,
    ) -> Result<(), CassandraDeferStoreError> {
        let Some(entry) = self.entry() else {
            return Ok(());
        };
        let later = if time == entry.head.time {
            self.later(time).await?
        } else {
            None
        };
        self.remove(time, Retry::Keep, later, None).await
    }

    async fn remove(
        &self,
        time: CompactDateTime,
        retry: Retry,
        later: Option<Row>,
        stage: Option<Stamp>,
    ) -> Result<(), CassandraDeferStoreError> {
        let Some(mut entry) = self.entry().cloned() else {
            return Ok(());
        };
        let store = self.store;
        let key = self.key.as_ref();
        let segment = self.segment;
        entry.revision = revision();
        let (ttl, hint) = if time == entry.head.time {
            let Some(next) = later else {
                return self.delete().await;
            };
            let ttl = next.ttl()?;
            let hint = MaybeUnset::Set(next.encode(store));
            entry.head = next;
            (ttl, hint)
        } else if retry == Retry::Keep {
            let write = store.store.execute_unpaged_discard(
                &store.queries.remove_deferred_timer,
                (segment, key, time),
            );
            store
                .cache
                .write(self.key, self.cached.then(Some(entry), 0), write)
                .await?;
            return Ok(());
        } else {
            (entry.head.ttl()?, MaybeUnset::Unset)
        };
        if retry == Retry::Reset {
            entry.retry_count = 0;
        }
        let (stamp_ttl, stamp) = match stage {
            Some((id, ttl)) => {
                entry.applied = Some(id);
                (i32::from(ttl), MaybeUnset::Set(id))
            }
            None => (ttl, MaybeUnset::Unset),
        };
        let cached = self.cached.then((), stamp_ttl).then(Some(entry), ttl);
        let write = store.store.execute_unpaged_discard(
            &store.queries.remove,
            (
                segment,
                key,
                time,
                ttl,
                hint,
                retry.bind(),
                segment,
                key,
                stamp_ttl,
                stamp,
                segment,
                key,
            ),
        );
        store.cache.write(self.key, cached, write).await?;
        Ok(())
    }

    pub(super) async fn clear_except(
        &self,
        selected: &Selected,
    ) -> Result<(), CassandraDeferStoreError> {
        let row = self.selected(selected).await?;
        let mut entry = self.entry().cloned().ok_or(TimerConflict::Stale)?;
        if matches!(entry.bound, Bound::OnlyHead) {
            return Ok(());
        }
        let ttl = row.ttl()?;
        let time = row.time;
        let hint =
            MaybeUnset::from_option((entry.head.time != time).then(|| row.encode(self.store)));
        entry.head = row;
        entry.bound = Bound::OnlyHead;
        entry.revision = revision();
        let segment = self.segment;
        let key = self.key.as_ref();
        let write = self.store.store.execute_unpaged_discard(
            &self.store.queries.clear_except,
            (
                segment, key, time, segment, key, time, ttl, hint, segment, key,
            ),
        );
        self.store
            .cache
            .write(self.key, self.cached.then(Some(entry), ttl), write)
            .await?;
        Ok(())
    }

    pub(super) async fn delete(&self) -> Result<(), CassandraDeferStoreError> {
        let write = self.store.store.execute_unpaged_discard(
            &self.store.queries.delete_key,
            (self.segment, self.key.as_ref()),
        );
        self.store
            .cache
            .write(self.key, Cached::lasting(None), write)
            .await?;
        Ok(())
    }
}
