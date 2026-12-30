//! A query can read one published collection on the partition owner.
use super::{Owner, Owners, unavailable};
use crate::consumer::partition::ShutdownPhase;
use crate::state::cell::Values;
use crate::state::cell_key::CellRef;
use crate::state::descriptor::{
    BorrowedKeyOf, CellType, Descriptor, DescriptorIdentity, QueryCollection, StructuralIdentity,
};
use crate::state::order_codec::OrderedKeyCodec;
use crate::state::{CollectionId, StateAccessError};
use bytes::Bytes;
use std::{
    sync::{Arc, Weak},
    time::Duration,
};
use tokio::{
    runtime::Handle,
    sync::{oneshot, watch},
    time::timeout,
};
use tonic::Status;

/// Reserve time for the server to report overload before the client drops the
/// route.
const HANDLER_BUDGET: Duration = Duration::from_millis(200);

/// One ephemeral request for a published collection. Each read can see a
/// different commit.
pub struct OwnerQuery {
    /// The caller's payload.
    pub request: Bytes,
    owner: Weak<Owner>,
    id: CollectionId,
    identity: StructuralIdentity,
    reply: oneshot::Sender<Bytes>,
}

impl OwnerQuery {
    /// The partition key and collection name.
    pub fn target(&self) -> (&str, &str) {
        (&self.id.state_key().key, self.id.name().as_str())
    }

    /// Read the encoded value for a logical key. Use `&()` for a value
    /// collection.
    ///
    /// # Errors
    /// Fails on cancellation, revocation, overload, a descriptor mismatch or a
    /// store error.
    pub async fn get<L: QueryCollection>(
        &self,
        descriptor: Descriptor<L>,
        key: &BorrowedKeyOf<L::Cell>,
    ) -> Result<Option<Bytes>, StateAccessError> {
        if self.reply.is_closed() {
            return Err(StateAccessError::Terminated);
        }
        let owner = self.owner.upgrade().ok_or(StateAccessError::Terminated)?;
        owner.check()?;
        if descriptor.name() != self.id.name().as_str() {
            return Err(StateAccessError::Unregistered {
                name: descriptor.name(),
            });
        }
        self.identity.verify(&descriptor.structural_identity())?;
        let permit = owner
            .limit
            .clone()
            .try_acquire_owned()
            .map_err(StateAccessError::transient_store)?;
        let coordinate = <L::Cell as CellType>::Key::encode(key);
        let id = self.id.clone();
        run_read(owner.runtime.clone(), &self.reply, async move {
            let _permit = permit;
            owner.check()?;
            let cell = CellRef {
                section: L::DATA,
                coordinate: coordinate.as_bytes(),
            };
            let result = owner
                .resources
                .peer_read::<Values, _, _>(
                    &owner.cell,
                    || owner.stripe(&id.state_key().key).fill(),
                    &id,
                    cell,
                )
                .await?;
            owner.check()?;
            Ok(result)
        })
        .await
    }

    /// Complete this query. Drop it to reject the request.
    pub fn respond(self, result: Bytes) {
        drop(self.reply.send(result));
    }
}

/// Only the owner runtime can keep the stripe until fjall finishes if the
/// application drops its runtime. Discard the result of a cancelled query.
async fn run_read<F>(
    runtime: Handle,
    reply: &oneshot::Sender<Bytes>,
    read: F,
) -> Result<Option<Bytes>, StateAccessError>
where
    F: Future<Output = Result<Option<Bytes>, StateAccessError>> + Send + 'static,
{
    let result = runtime
        .spawn(read)
        .await
        .map_err(StateAccessError::transient_store)?;
    if reply.is_closed() {
        return Err(StateAccessError::Terminated);
    }
    result
}

pub(super) async fn dispatch(
    owners: &Owners,
    owner: &Arc<Owner>,
    id: CollectionId,
    identity: StructuralIdentity,
    request: Bytes,
) -> Result<Bytes, Status> {
    let inbox = owners
        .inbox
        .as_ref()
        .ok_or_else(|| Status::failed_precondition("queries disabled"))?;
    let (reply, result) = oneshot::channel();
    let query = OwnerQuery {
        request,
        owner: Arc::downgrade(owner),
        id,
        identity,
        reply,
    };
    inbox.try_send(query).map_err(|_| busy())?;
    wait_for_reply(owner.phase.clone(), result).await
}

async fn wait_for_reply(
    mut phase: watch::Receiver<ShutdownPhase>,
    result: oneshot::Receiver<Bytes>,
) -> Result<Bytes, Status> {
    tokio::select! {
        _ = phase.wait_for(|p| *p != ShutdownPhase::Running) => Err(unavailable()),
        reply = timeout(HANDLER_BUDGET, result) => reply.map_err(|_| busy())?.map_err(|_| busy()),
    }
}

fn busy() -> Status {
    Status::resource_exhausted("owner busy")
}

#[cfg(test)]
#[tokio::test(start_paused = true)]
async fn reply_budget_closes_an_unanswered_query() {
    use tokio::time::Instant;
    use tonic::Code;
    let (_assignment, phase) = watch::channel(ShutdownPhase::Running);
    let (reply, result) = oneshot::channel();
    let start = Instant::now();
    let answer = wait_for_reply(phase, result).await;
    assert!(answer.is_err_and(|status| status.code() == Code::ResourceExhausted));
    assert_eq!(start.elapsed(), Duration::from_millis(200));
    assert!(reply.is_closed());
}

#[cfg(test)]
#[test]
fn a_fill_survives_caller_shutdown_but_a_cancelled_query_gets_no_result() -> color_eyre::Result<()>
{
    use futures::FutureExt;
    use std::pin::pin;
    use tokio::runtime::Builder;

    let owner = Builder::new_current_thread().build()?;
    for cancel in [false, true] {
        let caller = Builder::new_current_thread().build()?;
        let (reply, mut receiver) = oneshot::channel();
        let (done, mut finished) = oneshot::channel();
        let mut read = pin!(run_read(owner.handle().clone(), &reply, async move {
            assert!(done.send(()).is_ok());
            Ok(Some(Bytes::new()))
        }));
        caller.block_on(async { assert!(read.as_mut().now_or_never().is_none()) });
        drop(caller);
        if cancel {
            receiver.close();
        }
        let result = owner.block_on(read);
        finished.try_recv()?;
        if cancel {
            assert!(matches!(result, Err(StateAccessError::Terminated)));
        } else {
            assert_eq!(result?, Some(Bytes::new()));
        }
    }
    Ok(())
}
