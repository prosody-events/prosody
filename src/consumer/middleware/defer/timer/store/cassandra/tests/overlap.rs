//! Protect waiting pairs on both sides of the signed time boundary.

use super::*;
use crate::consumer::middleware::defer::timer::store::Next;
use crate::timers::duration::CompactDuration;
use color_eyre::eyre::{OptionExt, Result};
use quickcheck_macros::quickcheck;

/// The signed bound can overestimate the tail after a delete.
#[quickcheck]
fn prop_signed_bound_covers_every_append(first: u32, times: Vec<u32>) {
    let mut head = CompactDateTime::from(first);
    let mut bound = Bound::OnlyHead;
    let mut maximum = i32::from(head);
    let mut singleton = true;
    for bits in times {
        let time = CompactDateTime::from(bits);
        bound = bound.append(head, time);
        maximum = maximum.max(i32::from(time));
        singleton &= head == time;
        if !singleton {
            assert!(
                matches!(bound, Bound::AtMost(last) if last == maximum),
                "the bound excluded a signed time"
            );
        }
        head = head.min(time);
    }
}

#[tokio::test]
async fn a_replay_preserves_the_other_waiting_pair() -> Result<()> {
    let store = build_test_store().await?;
    let key = key("overlap");
    let early = CompactDateTime::from(i32::MAX);
    let late = CompactDateTime::from(i32::MIN);
    let next = Next {
        tag: -1,
        context: Context::new(),
    };
    for time in [late, early] {
        // The test cluster cannot expire cells after 2038. Seed both
        // coordinates with a short TTL and keep the V6 hint on the late row.
        store.seed_timer(&key, time, Some(0_i32), 600_i32).await?;
        let selected = store
            .get_next_deferred_timer(&key)
            .await?
            .ok_or_eyre("missing head")?;
        assert_eq!(selected.trigger.time, time, "V6 kept the signed minimum");
        store.set_successor(&selected, Some(&next)).await?;
        store.evict(&key);
    }
    store
        .append_deferred_timer(&create_test_trigger(&key, late, 3))
        .await?;
    let id = Uuid::new_v4();
    let stage = Some((id, CompactDuration::new(600)));
    let plan = store.recover(&key, early, 0, None, stage).await?;
    assert!(!plan.drains(), "the negative half lost retry coverage");
    store.finish(plan).await?;
    store.evict(&key);
    let segment = store.segment_id().await?;
    let (_, _, _, _, _, stamp, ttl) = store
        .session()
        .execute_unpaged(&store.queries.get_next_static, (segment, key.as_ref()))
        .await?
        .into_rows_result()?
        .first_row::<StaticRow>()?;
    assert_eq!(stamp, Some(id), "the advance lost the stage");
    assert!(
        matches!(ttl, Some(540..=600)),
        "the stamp did not use the instruction TTL"
    );
    let late_row = store
        .get_next_deferred_timer(&key)
        .await?
        .ok_or_eyre("the signed maximum hid a later timer")?;
    assert_eq!(
        (late_row.trigger.time, late_row.trigger.tag),
        (late, 0_i32),
        "the advance replaced the other delivery"
    );
    assert_eq!(
        late_row.next.map(|saved| saved.tag),
        Some(next.tag),
        "the advance lost the other request"
    );

    store.seed_timer(&key, early, Some(0_i32), 600_i32).await?;
    let replay = store.recover(&key, early, 0, None, stage).await?;
    assert!(
        !replay.matches(),
        "the applied stage selected the reused tag"
    );
    store.finish(replay).await?;
    assert_eq!(
        store.deferred_times(&key).await?,
        [early, late],
        "the replay deleted a later timer"
    );
    store.delete_key(&key).await?;
    Ok(())
}
