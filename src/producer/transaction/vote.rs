//! Kafka accepts the records before a handler succeeds. Settlement decides
//! whether to publish them.

use super::{
    Arc, KafkaError, KafkaResult, Pool, Producer, Promoted, Sender, StateAccessError, WAIT,
    oneshot, spawn_blocking,
};
use super::{DeduplicationStore, Duration, Error, SegmentId, ShutdownPhase};
use tokio::sync::{OwnedSemaphorePermit, watch};
use tokio::time::sleep;

type DecisionReply = oneshot::Sender<Promoted>;

/// A dropped vote withdraws the member before the worker writes a decision.
pub(crate) struct Vote(oneshot::Sender<DecisionReply>);

pub(super) enum Request {
    Offer(oneshot::Sender<Result<Vote, StateAccessError>>),
    Ready(DecisionReply),
}

pub(super) struct Delivery {
    pub(super) pool: Arc<Pool>,
    pub(super) sender: Sender,
    pub(super) _permit: OwnedSemaphorePermit,
}

impl Request {
    pub(super) async fn approve(self) -> Option<DecisionReply> {
        match self {
            Self::Ready(reply) => Some(reply),
            Self::Offer(ready) => {
                let (vote, decide) = oneshot::channel();
                if ready.send(Ok(Vote(vote))).is_err() {
                    return None;
                }
                let Ok(reply) = decide.await else {
                    tracing::debug!("The attempt withdrew before settlement.");
                    return None;
                };
                Some(reply)
            }
        }
    }
}

impl Vote {
    pub(crate) async fn decide(self) -> Result<Promoted, StateAccessError> {
        let (reply, wait) = oneshot::channel();
        self.0
            .send(reply)
            .map_err(|_| StateAccessError::Terminated)?;
        wait.await.map_err(|_| StateAccessError::Terminated)
    }
}

impl Delivery {
    pub(super) async fn commit(self) -> KafkaResult<()> {
        spawn_blocking(move || {
            let Self {
                pool,
                sender,
                _permit,
            } = self;
            loop {
                match sender.commit_transaction(WAIT) {
                    Err(KafkaError::Transaction(e)) if e.is_retriable() => {}
                    result => break result?,
                }
            }
            super::idle::release(&pool, sender);
            Ok(())
        })
        .await
        .map_err(|_| KafkaError::Canceled)?
    }

    pub(super) async fn abort(self) -> KafkaResult<()> {
        spawn_blocking(move || {
            let Self {
                sender, _permit, ..
            } = self;
            sender.abort_transaction(WAIT)
        })
        .await
        .map_err(|_| KafkaError::Canceled)?
    }
}

pub(super) async fn backoff(e: impl Error) {
    tracing::warn!(%e, "Prosody retries the transaction.");
    sleep(Duration::from_secs(1)).await;
}

/// Finish each issued write before handoff. Never start a retry after
/// revocation.
pub(super) async fn save<D: DeduplicationStore>(
    db: &D,
    segment: SegmentId,
    bytes: &[u8],
    shutdown: &watch::Receiver<ShutdownPhase>,
) -> bool {
    while *shutdown.borrow() < ShutdownPhase::Cancelling && shutdown.has_changed().is_ok() {
        match db.pending(segment, Some(bytes)).await {
            Ok(Some(_)) => return true,
            Ok(None) => return false,
            Err(e) => backoff(e).await,
        }
    }
    false
}
