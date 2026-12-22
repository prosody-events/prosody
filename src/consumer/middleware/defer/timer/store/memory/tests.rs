use super::*;
use crate::consumer::middleware::tests::test_support::paused;
use crate::test_util::{assert_span_relation, captured_spans, sampled_remote_context};
use color_eyre::Result;
use color_eyre::eyre::{OptionExt, ensure, eyre};
use opentelemetry::trace::TraceContextExt as _;
use quickcheck_macros::quickcheck;
use tracing::Span;
use tracing_opentelemetry::OpenTelemetrySpanExt as _;

/// [`StoredTimer::to_trigger`] reconstructs a `"timer_defer.load"` span that
/// connects to the stored scheduling context under both span relations —
/// child-of parents on it, follows-from links back to it — and the trigger
/// carries that span live (reload time is dispatch time on the defer path;
/// nothing later mints a dispatch span for the handler).
#[test]
fn to_trigger_links_reconstructed_span_to_stored_context() -> Result<()> {
    let stored_context = sampled_remote_context();
    let target = stored_context.span().span_context().clone();

    for relation in [SpanRelation::Child, SpanRelation::FollowsFrom] {
        let stored = StoredTimer {
            key: Key::from("defer-load"),
            time: CompactDateTime::from(1_500_000_u32),
            tag: 0,
            successor: None,
            context: stored_context.clone(),
        };

        let mut carried = None;
        let spans = captured_spans(|| {
            let trigger = stored.to_trigger(relation);
            carried = Some(trigger.span().context().span().span_context().clone());
        });

        assert_span_relation(&spans, "timer_defer.load", relation, &target)?;

        // The handler-visible span is the exported reload span itself.
        let carried = carried.ok_or_else(|| eyre!("capture closure did not run"))?;
        let reload = spans
            .iter()
            .find(|s| s.name.as_ref() == "timer_defer.load")
            .ok_or_else(|| eyre!("reload span was not exported"))?;
        assert_eq!(carried.span_id(), reload.span_context.span_id());
        assert_eq!(carried.trace_id(), reload.span_context.trace_id());
    }

    Ok(())
}

/// Only the same client and segment inherit a queue. A new assignment
/// must recover the row before it can finish the previous owner's work.
#[quickcheck]
fn prop_reassignment_preserves_only_its_segment(
    partition: u16,
    time: u32,
    tag: i32,
    count: u32,
) -> Result<()> {
    paused(async {
        let provider = MemoryTimerDeferStoreProvider::new();
        let topic = Topic::from("orders");
        let partition = Partition::from(partition);
        let key = Key::from("shared");
        let trigger = Trigger::with_tag(
            key.clone(),
            time.into(),
            TimerType::Application,
            tag,
            Span::none(),
        );
        let next = Next {
            tag: tag.wrapping_add(1),
            context: sampled_remote_context(),
        };
        let first = provider.create_store(topic, partition, "alpha");
        first.defer_first_timer(&trigger).await?;
        first.set_retry_count(&key, count).await?;
        let selected = first
            .get_next_deferred_timer(&key)
            .await?
            .ok_or_eyre("missing initial timer")?;
        first.set_successor(&selected, Some(&next)).await?;
        let pending = first.prepare(&selected, Some(next.clone()), None).await?;
        drop(first);

        for other in [
            provider.create_store("returns".into(), partition, "alpha"),
            provider.create_store(topic, partition + 1_i32, "alpha"),
            provider.create_store(topic, partition, "beta"),
            MemoryTimerDeferStoreProvider::new().create_store(topic, partition, "alpha"),
        ] {
            ensure!(
                other.get_next_deferred_timer(&key).await?.is_none(),
                "a different client or segment inherited the timer"
            );
            other.defer_first_timer(&trigger).await?;
            other.delete_key(&key).await?;
        }

        let client = provider.clone();
        drop(provider);
        let owner = client.create_store(topic, partition, "alpha");
        let row = owner
            .get_next_deferred_timer(&key)
            .await?
            .ok_or_eyre("reassignment lost the timer")?;
        ensure!(
            row.trigger.time == trigger.time
                && row.trigger.tag == tag
                && row.retry_count == count
                && row.next.as_ref().is_some_and(|saved| saved.tag == next.tag),
            "reassignment changed the delivery"
        );
        ensure!(
            matches!(owner.finish(pending).await, Err(TimerConflict::Stale))
                && matches!(
                    owner.set_successor(&selected, None).await,
                    Err(TimerConflict::Stale)
                ),
            "a new owner accepted the old assignment"
        );

        let change = owner.prepare(&row, row.next.clone(), None).await?;
        owner.finish(change).await?;
        let last = client.create_store(topic, partition, "alpha");
        let installed = last
            .get_next_deferred_timer(&key)
            .await?
            .ok_or_eyre("reassignment lost the successor")?;
        ensure!(
            installed.trigger.tag == next.tag
                && installed.retry_count == 0
                && installed.next.is_none(),
            "reassignment changed the successor"
        );
        last.remove_deferred_timer(&key, trigger.time).await?;
        ensure!(client.queues.is_empty(), "a drained key still has a queue");
        Ok(())
    })
}
