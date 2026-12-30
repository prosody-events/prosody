//! A query can read one published collection on the partition owner.
use super::{Owner, Owners, ReadResponse, unavailable};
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
use tokio::{spawn, sync::oneshot, time::timeout};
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
            .map_err(|_| StateAccessError::Unavailable)?;
        let coordinate = <L::Cell as CellType>::Key::encode(key);
        let id = self.id.clone();
        // The task keeps the lock until fjall finishes even if the caller
        // leaves.
        let task = spawn(async move {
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
        });
        task.await.map_err(|_| StateAccessError::Unavailable)?
    }

    /// Complete this query. Drop it to reject the request.
    pub fn respond(self, result: Bytes) {
        drop(self.reply.send(result));
    }
}

pub(super) async fn dispatch(
    owners: &Owners,
    owner: &Arc<Owner>,
    id: CollectionId,
    identity: StructuralIdentity,
    request: Bytes,
) -> Result<ReadResponse, Status> {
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
    let mut phase = owner.phase.clone();
    let bytes = tokio::select! {
        _ = phase.wait_for(|p| *p != ShutdownPhase::Running) => return Err(unavailable()),
        reply = timeout(HANDLER_BUDGET, result) => reply.map_err(|_| busy())?.map_err(|_| busy())?,
    };
    Ok(ReadResponse {
        result: Some(bytes),
        value: None,
    })
}

fn busy() -> Status {
    Status::resource_exhausted("owner busy")
}
