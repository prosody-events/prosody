//! The transactional sends that a client shares across its partitions.

use crate::consumer::partition::{Assignment, ShutdownPhase};
use crate::coordinator::Settings;
use crate::decision::SegmentKey;
use crate::loader::OutcomeReader;
use crate::producer::transaction::{KafkaFactory, Transactions};
use crate::recovery::{Recovering, Sending};
use crate::state::registry::CollectionDefRegistry;
use crate::{ConsumerGroup, Partition, Topic};
use std::sync::Arc;
use tokio::sync::watch;

/// The transactional sends of one partition of a client.
pub(crate) type PartitionSends<C, S> = Recovering<KafkaFactory<C>, Assignment, OutcomeReader, S>;

/// What each partition of a client needs to recover and to send
/// transactionally. Clones share the producers and the decision store.
///
/// A client without producers has no transactions. Each of its partitions
/// still opens its segment row once before admission. An idle row lets the
/// partition continue, and a decided row stops it until a client with
/// producers finishes the batch.
pub(crate) struct ClientSends<C, S> {
    /// The transactional producers, or `None` for a client without them.
    pub(crate) transactions: Option<Arc<Transactions<KafkaFactory<C>>>>,
    /// The source topics whose handlers send transactionally.
    pub(crate) selected: Arc<[Topic]>,
    pub(crate) prover: OutcomeReader,
    pub(crate) store: S,
    pub(crate) settings: Settings,
    pub(crate) registry: Arc<CollectionDefRegistry>,
    pub(crate) group: ConsumerGroup,
}

impl<C, S: Clone> Clone for ClientSends<C, S> {
    fn clone(&self) -> Self {
        Self {
            transactions: self.transactions.clone(),
            selected: self.selected.clone(),
            prover: self.prover.clone(),
            store: self.store.clone(),
            settings: self.settings.clone(),
            registry: self.registry.clone(),
            group: self.group.clone(),
        }
    }
}

impl<C, S> ClientSends<C, S>
where
    C: crate::Codec,
    S: crate::decision::store::DecisionStore + Clone,
{
    /// The sends of `partition` of `topic`, which the client holds until
    /// `phase` starts to drain it. Selection decides only new sends.
    /// Recovery finishes a pending batch of any partition.
    pub(crate) fn for_partition(
        &self,
        topic: Topic,
        partition: Partition,
        phase: watch::Receiver<ShutdownPhase>,
    ) -> PartitionSends<C, S> {
        let sending = match &self.transactions {
            None => Sending::NoProducer,
            Some(transactions) if self.selected.contains(&topic) => {
                Sending::Selected(transactions.clone())
            }
            Some(transactions) => Sending::Unselected(transactions.clone()),
        };
        Recovering::new(
            sending,
            Assignment::new(phase),
            self.prover.clone(),
            self.store.clone(),
            SegmentKey::new(topic, partition, &self.group),
            self.settings.clone(),
            self.registry.clone(),
        )
    }
}
