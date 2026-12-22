//! Restore a slot from the fields available to a store outside this crate.

use crate::Key;
use crate::state::TimerEventRef;
use crate::timers::retry::{Completion, RetrySlot};
use crate::timers::{CompactDateTime, TimerType, Trigger};
use color_eyre::eyre::{OptionExt, Result, ensure};
use opentelemetry::Context;
use quickcheck_macros::quickcheck;
use uuid::Uuid;

#[quickcheck]
fn prop_retry_slot_restore(at: u32, tag: i32, selected: u32, old: i32, id: u128) -> Result<()> {
    let retry = TimerEventRef::new(TimerType::DeferredTimer, at.into(), tag);
    let original = TimerEventRef::new(TimerType::Application, selected.into(), old);
    let expires = CompactDateTime::from(at.saturating_add(300));
    let trigger = Trigger::restored(
        Key::from("slot"),
        retry.time,
        retry.timer_type,
        retry.tag,
        Context::new().with_value(tag),
    );
    let legacy = RetrySlot::restored(trigger.clone(), expires, None)?;
    ensure!(legacy.completion().is_none(), "legacy retry gained work");

    for stage in [None, Some(Uuid::from_u128(id))] {
        for next in [None, Some(old.wrapping_add(1))] {
            let successor = next.map(|new| (new, Context::new().with_value(id)));
            let work = Completion::restored(retry, original, stage, successor)?;
            let kept = RetrySlot::restored(trigger.clone(), expires, Some(work.clone()));
            ensure!(
                kept.is_ok() == (stage.is_some() && next.is_none()),
                "only a state drain can retain the fired retry"
            );

            let mut moved = trigger.clone();
            moved.tag = tag.wrapping_add(1);
            let slot = RetrySlot::restored(moved.clone(), expires, Some(work))?;
            let saved = slot.completion().ok_or_eyre("lost completion")?;
            ensure!(
                slot.trigger() == &moved
                    && slot.trigger().tag == moved.tag
                    && slot.trigger().context().get::<i32>() == Some(&tag)
                    && slot.expires() == expires
                    && saved.retry() == retry
                    && saved.original() == original
                    && saved.stage_id() == stage
                    && saved
                        .successor()
                        .map(|(new, context)| (new, context.get::<u128>()))
                        == next.map(|new| (new, Some(&id))),
                "the store lost part of the retry"
            );
        }
    }

    let duplicate = Some((old, Context::new()));
    let mut wrong = trigger;
    wrong.timer_type = TimerType::Application;
    ensure!(
        RetrySlot::restored(wrong, expires, None).is_err()
            && Completion::restored(original, original, None, None).is_err()
            && Completion::restored(retry, retry, None, None).is_err()
            && Completion::restored(retry, original, None, duplicate).is_err(),
        "the store accepted conflicting timer identities"
    );
    Ok(())
}
