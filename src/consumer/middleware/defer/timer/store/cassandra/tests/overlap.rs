//! A lost reply or an earlier timer cannot corrupt the duplicate check.

use super::*;
use crate::consumer::middleware::defer::timer::store::cassandra::waiting::request;
use crate::consumer::middleware::defer::timer::store::{Next, Successor, TimerConflict, Window};
use crate::timers::duration::CompactDuration;
use color_eyre::eyre::{OptionExt, Result};
use quickcheck_macros::quickcheck;
use std::collections::BTreeSet;
use tracing::Span;

/// Repeated writes renew retention. Only a new request changes the count.
#[quickcheck]
fn prop_waiting_hint_covers_each_request(calls: Vec<(u8, bool, u16)>) -> Result<()> {
    let mut hint: Option<WaitingHint> = None;
    let mut times = BTreeSet::new();
    for (offset, add, ttl) in calls {
        let time = CompactDateTime::from(u32::from(offset % 8));
        if add {
            hint = Some(request(hint, time, i32::from(ttl), !times.insert(time))?);
        } else if times.remove(&time) {
            hint = hint.ok_or_eyre("missing duplicate check")?.remove(time)?;
        }

        assert_eq!(
            hint.is_none(),
            times.is_empty(),
            "the hint outlived the last request"
        );
        if let Some(saved) = hint {
            let (count, _) = saved.value();
            assert_eq!(
                usize::try_from(count)?,
                times.len(),
                "the count changed on a repeated request"
            );
            assert!(times.iter().all(|&t| saved.may_include(t)));
            if times.len() == 1 {
                assert_eq!(saved.may_include(time), times.contains(&time));
            }
        }
    }
    Ok(())
}

#[test]
fn a_full_hint_cannot_wrap() -> Result<()> {
    let max = WaitingHint::new((-1_i32, 0_i32), Some(60_i32))?;
    assert!(
        matches!(
            request(Some(max), CompactDateTime::MIN, 60, false),
            Err(TimerConflict::Invalid)
        ),
        "the waiting count wrapped"
    );
    Ok(())
}

/// Two different reloads can leave waiting successors. Reread the static
/// hint after each completion. A replay must never decrement it twice.
#[tokio::test]
async fn the_last_waiting_request_clears_the_duplicate_check() -> Result<()> {
    let store = build_test_store().await?;
    let key = key("overlap");
    let earlier = future_time(30);
    let later = future_time(60);
    let window = Window {
        written: CompactDateTime::now()?,
        ttl: CompactDuration::new(600),
        assignment: store.assignment(),
    };
    let waiting = Successor::Waiting(
        Next {
            tag: 2,
            context: Context::new(),
        },
        window,
    );
    for time in [later, earlier] {
        let timer = Trigger::with_tag(key.clone(), time, TimerType::Application, 1, Span::none());
        store.append_deferred_timer(&timer).await?;
        for _ in 0_u8..2 {
            store.set_successor(&key, time, timer.tag, &waiting).await?;
            store.evict(&key);
        }
    }
    for time in [earlier, later] {
        for _ in 0_u8..2 {
            store.complete_retry_success(&key, time, 1).await?;
            store.evict(&key);
            let row = store
                .resolve_cache_or_read(&key)
                .await?
                .1
                .value
                .ok_or_eyre("missing successor")?;
            assert_eq!(
                row.waiting.map(WaitingHint::value),
                (time == earlier).then_some((1_i32, later.epoch_seconds().cast_signed())),
                "a completion left the wrong duplicate check"
            );
        }
    }
    store.delete_key(&key).await?;
    Ok(())
}
