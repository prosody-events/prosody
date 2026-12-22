//! Only the key slot owns the completion. A stale slab entry can restore
//! the current wakeup without a slot write or a change to its deadline.

use super::extract_span_map;
use crate::Key;
use crate::cassandra::bind_ttl;
use crate::cassandra::errors::CassandraStoreError;
use crate::consumer::middleware::defer::timer::store::Next;
use crate::consumer::middleware::defer::timer::store::cassandra::StoredSuccessor;
use crate::state::TimerEventRef;
use crate::state::marker::StageId;
use crate::timers::duration::CompactDuration;
use crate::timers::retry::{Authority, Completion, RetrySlot};
use crate::timers::slab::Slab;
use crate::timers::store::cassandra::state::{RawTimerState, StoredCompletion};
use crate::timers::store::cassandra::{CassandraTriggerStore, CassandraTriggerStoreError as Error};
use crate::timers::{CompactDateTime, TimerType, Trigger};
use opentelemetry::propagation::TextMapPropagator;
use std::collections::HashMap;

const RETRY: TimerType = TimerType::DeferredTimer;

pub(super) fn expiry(
    store: &CassandraTriggerStore,
    time: CompactDateTime,
) -> Result<CompactDateTime, Error> {
    let ttl = store.calculate_ttl(time);
    if ttl <= 0 {
        return Err(Error::InvalidRetry);
    }
    now()?.add_duration(CompactDuration::new(ttl.cast_unsigned())).map_err(|_| Error::InvalidRetry)
}

fn now() -> Result<CompactDateTime, Error> {
    CompactDateTime::now().map_err(|_| Error::InvalidRetry)
}

fn remaining(expires: CompactDateTime) -> Result<i32, Error> {
    let ttl = expires.compact_duration_since(now()?).map_err(|_| Error::InvalidRetry)?;
    match bind_ttl(Some(ttl)) {
        0 => Err(Error::InvalidRetry),
        seconds => Ok(seconds),
    }
}

pub(super) async fn read(
    store: &CassandraTriggerStore,
    key: &Key,
) -> Result<Option<RetrySlot>, Error> {
    let start = now()?;
    let row = store.session().execute_unpaged(
        &store.queries().retry_slot,
        (RETRY, RETRY, store.segment.id, key.as_ref()),
    ).await.map_err(CassandraStoreError::from)?
        .into_rows_result().map_err(CassandraStoreError::from)?
        .maybe_first_row::<(Option<RawTimerState>, Option<i32>)>().map_err(CassandraStoreError::from)?;
    let Some((Some(raw), ttl)) = row else {
        return Ok(None);
    };
    if raw.inline != Some(true) || (raw.completion.is_some() && raw.tag.is_none()) {
        return Err(Error::InvalidRetry);
    }
    let time = raw.time.ok_or(Error::InvalidRetry)?;
    let context = store.propagator().extract(&raw.span.unwrap_or_default());
    let trigger = Trigger::restored(key.clone(), time, RETRY, raw.tag.unwrap_or_default(), context);
    let completion = raw.completion.map(|work| decode(store, work)).transpose()?;
    let expires = match ttl {
        Some(seconds) if seconds > 0 => start.add_duration(CompactDuration::new(seconds.cast_unsigned())).map_err(|_| Error::InvalidRetry)?,
        None if completion.is_none() => CompactDateTime::MAX,
        _ => return Err(Error::InvalidRetry),
    };
    Ok(Some(RetrySlot { trigger, completion, expires }))
}

pub(super) async fn write(store: &CassandraTriggerStore, slot: &RetrySlot) -> Result<(), Error> {
    let trigger = &slot.trigger;
    let state = RawTimerState {
        inline: Some(true),
        time: Some(trigger.time),
        span: Some(extract_span_map(store.propagator(), trigger)),
        tag: Some(trigger.tag),
        completion: slot.completion.as_ref().map(|work| encode(store, work)),
    };

    // Invalidate before I/O. A lost reply can still change the durable slot.
    store.state_cache.remove(&(trigger.key.clone(), RETRY));
    store.execute_unpaged_discard(
        &store.queries().set_state_inline,
        (remaining(slot.expires)?, RETRY, state, store.segment.id, trigger.key.as_ref()),
    ).await
}

pub(super) async fn delete(store: &CassandraTriggerStore, key: &Key) -> Result<(), Error> {
    store.state_cache.remove(&(key.clone(), RETRY));
    store.remove_state_entry(&store.segment.id, key, RETRY).await
}

pub(super) async fn move_slab(
    store: &CassandraTriggerStore,
    slot: &RetrySlot,
    slab: Slab,
    old: Option<CompactDateTime>,
) -> Result<(), Error> {
    let trigger = &slot.trigger;
    let key = trigger.key.as_ref();
    let span = extract_span_map(store.propagator(), trigger);
    let segment = store.segment.id;
    let size = slab.size();
    let id = slab.id().cast_signed();
    let time = trigger.time;
    let tag = trigger.tag;
    let ttl = remaining(slot.expires)?;

    if let Some(old) = old {
        store.execute_unpaged_discard(
            &store.queries().move_retry,
            (segment, size, id, RETRY, key, time, span, tag, ttl,
             segment, size, id, RETRY, key, old),
        ).await
    } else {
        store.execute_unpaged_discard(
            &store.queries().insert_slab_trigger,
            (segment, size, id, RETRY, key, time, span, tag, ttl),
        ).await
    }
}

fn encode(store: &CassandraTriggerStore, work: &Completion) -> StoredCompletion {
    let successor = work.successor.as_ref().map(|next| {
        let mut span = HashMap::with_capacity(2);
        store.propagator().inject_context(&next.context, &mut span);
        StoredSuccessor { tag: next.tag, span }
    });
    StoredCompletion {
        retry_time: work.retry.time,
        retry_tag: work.retry.tag,
        original_time: work.original.time,
        original_tag: work.original.tag,
        stage_id: match work.authority {
            Authority::State(stage) => Some(stage.as_uuid()),
            Authority::Kafka => None,
        },
        successor,
    }
}

fn decode(store: &CassandraTriggerStore, work: StoredCompletion) -> Result<Completion, Error> {
    if work.successor.as_ref().is_some_and(|next| next.tag == work.original_tag) {
        return Err(Error::InvalidRetry);
    }
    Ok(Completion {
        retry: TimerEventRef::new(RETRY, work.retry_time, work.retry_tag),
        original: TimerEventRef::new(TimerType::Application, work.original_time, work.original_tag),
        authority: work.stage_id.map_or(Authority::Kafka, |stage| Authority::State(StageId::from_uuid(stage))),
        successor: work.successor.map(|saved| Next {
            tag: saved.tag,
            context: store.propagator().extract(&saved.span),
        }),
    })
}
