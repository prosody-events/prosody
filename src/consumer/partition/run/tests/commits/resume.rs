//! The redelivery of every message to the owner that follows a crash.

use std::collections::VecDeque;
use std::sync::Arc;

use color_eyre::eyre::{Result, ensure};
use serde_json::Value;
use tokio::task::yield_now;
use uuid::Uuid;

use super::super::leaf::Script;
use super::super::{Adapter, drain, events, tracker};
use crate::consumer::EventHandler;
use crate::consumer::middleware::deduplication::{DeduplicationStore, MemoryDeduplicationStore};
use crate::consumer::middleware::run::RunHandler;
use crate::consumer::partition::dispatch::Services;
use crate::loader::MessageLoader;
use crate::state::manager::PartitionStateManager;
use crate::state::session::EventSession;

/// Delivers every message of `script` again to the owner of `services`, one
/// at a time, as after a crash before any offset commit. The owner commits no
/// offset before its first dispatch. After message `index`, its source
/// position is exactly `index`, and `dedup` holds the ids of every message up
/// to `index`. So an offset commits only after the dedup record of its
/// message, and the last offset commits after the last message settled.
pub(super) async fn resume<T, M>(
    script: &Arc<Script>,
    ids: &[Uuid],
    dedup: &MemoryDeduplicationStore,
    handler: &T,
    services: Services<'_, Adapter, M>,
) -> Result<()>
where
    T: RunHandler<Payload = Value> + EventHandler<Payload = Value>,
    M: PartitionStateManager<Session: EventSession<Loader: MessageLoader<Payload = Value>>>,
{
    let total = script.messages.len();
    let source = tracker(total);
    let ([queue, ..], _ids) = events(script, &source).await?;
    ensure!(
        source.watermark().is_none(),
        "the next owner committed an offset before it dispatched"
    );
    for (index, event) in queue.into_iter().enumerate() {
        drain(VecDeque::from([event]), None, handler, services).await;
        // The tracker commits on its own task, so let it run.
        let position = Some(i64::try_from(index)?);
        for _ in 0_u8..100 {
            if source.watermark() >= position {
                break;
            }
            yield_now().await;
        }
        ensure!(
            source.watermark() == position,
            "after message {index}, the next owner is at {:?}",
            source.watermark()
        );
        for (earlier, id) in ids.iter().enumerate().take(index + 1) {
            ensure!(
                dedup.exists(*id).await?,
                "the next owner committed offset {index} before the dedup record of message \
                 {earlier}"
            );
        }
    }
    ensure!(
        source.shutdown().await == Some(i64::try_from(total)? - 1),
        "the next owner left an offset uncommitted"
    );
    Ok(())
}
