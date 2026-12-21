//! The transactional sends that a client shares across its partitions.

use crate::consumer::partition::{Assignment, ShutdownPhase};
use crate::consumer::startup::{MaxUncommitted, TRANSACTION_TIMEOUT};
use crate::consumer::{
    ConsumerConfiguration, TransactionalLimitError, TransactionalProducer, decision_limits,
};
use crate::coordinator::{Destinations, Settings};
use crate::decision::SegmentKey;
use crate::decision::limits::Limits;
use crate::decision::store::DecisionStore;
use crate::error::{ClassifyError, ErrorCategory};
use crate::loader::{LoaderConfiguration, OutcomeError, OutcomeReader};
use crate::producer::ProducerConfiguration;
use crate::producer::transaction::{
    Factory, FactoryError, KafkaFactory, TransactionConfiguration, Transactions,
};
use crate::recovery::{Recovering, Sending};
use crate::state::registry::CollectionDefRegistry;
use crate::telemetry::sender::TelemetrySender;
use crate::timers::duration::{CompactDuration, CompactDurationError};
use crate::{Codec, ConsumerGroup, Partition, Topic};
use deadpool::managed::BuildError;
use std::num::NonZeroU16;
use std::sync::Arc;
use thiserror::Error;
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
pub(crate) struct ClientSends<C: Codec, S> {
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

impl<C: Codec, S: Clone> Clone for ClientSends<C, S> {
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
    C: Codec,
    S: DecisionStore + Clone,
{
    /// The sends of a client with `inputs`, whose decisions live in `store`.
    ///
    /// # Errors
    ///
    /// Returns [`SendsInitError`] when the producers or the reader of Kafka
    /// outcomes cannot start.
    pub(crate) fn new(
        inputs: &SendInputs,
        store: S,
        version: Arc<str>,
        registry: Arc<CollectionDefRegistry>,
        group: ConsumerGroup,
    ) -> Result<Self, SendsInitError> {
        let transactions = match &inputs.producer {
            None => None,
            Some((producer, telemetry)) => {
                let config = TransactionConfiguration {
                    max_concurrent_transactions: inputs.max_concurrent_transactions,
                    timeout: TRANSACTION_TIMEOUT,
                    capacity: inputs.limits.queue(),
                };
                let factory = KafkaFactory::new(producer, &config, telemetry.clone())?;
                Some(Arc::new(Transactions::new(factory, config)?))
            }
        };
        let settings = Settings {
            destinations: Destinations::new(),
            version,
            window: inputs.window,
            limits: inputs.limits,
        };
        Ok(Self {
            transactions,
            selected: inputs.selected.clone(),
            prover: OutcomeReader::new(&inputs.loader, inputs.limits)?,
            store,
            settings,
            registry,
            group,
        })
    }

    /// The sends of `partition` of `topic`, which the client holds until
    /// `phase` starts to drain it. Selection decides only new sends.
    /// Recovery finishes a pending batch of any partition.
    pub(crate) fn for_partition(
        &self,
        topic: Topic,
        partition: Partition,
        phase: watch::Receiver<ShutdownPhase>,
    ) -> PartitionSends<C, S> {
        Recovering::new(
            sending(self.transactions.as_ref(), &self.selected, topic),
            Assignment::new(phase),
            self.prover.clone(),
            self.store.clone(),
            SegmentKey::new(topic, partition, &self.group),
            self.settings.clone(),
            self.registry.clone(),
        )
    }
}

/// How a partition of `topic` sends. Every partition of the client shares
/// `transactions`. Selection decides only new sends, so recovery of an
/// unselected partition can still finish a decided batch.
fn sending<F: Factory>(
    transactions: Option<&Arc<Transactions<F>>>,
    selected: &[Topic],
    topic: Topic,
) -> Sending<F> {
    match transactions {
        None => Sending::NoProducer,
        Some(transactions) if selected.contains(&topic) => Sending::Selected(transactions.clone()),
        Some(transactions) => Sending::Unselected(transactions.clone()),
    }
}

/// The client settings that its transactional sends need.
pub(crate) struct SendInputs {
    /// The producer settings and telemetry, or `None` for a client without
    /// producers.
    producer: Option<(ProducerConfiguration, TelemetrySender)>,
    max_concurrent_transactions: NonZeroU16,
    selected: Arc<[Topic]>,
    loader: LoaderConfiguration,
    window: CompactDuration,
    limits: Limits,
}

impl SendInputs {
    /// The inputs of `consumer`, without producers.
    ///
    /// # Errors
    ///
    /// Returns [`SendsInitError`] for limits or a window that the consumer
    /// validation rejects.
    pub(crate) fn new(consumer: &ConsumerConfiguration) -> Result<Self, SendsInitError> {
        let max_uncommitted = MaxUncommitted::without_scheduler(consumer);
        let selected = (consumer.transactional_sends_from_topics.iter())
            .map(|topic| Topic::from(topic.as_str()))
            .collect();
        Ok(Self {
            producer: None,
            max_concurrent_transactions: consumer.max_concurrent_transactions,
            selected,
            loader: LoaderConfiguration::for_consumer(consumer, max_uncommitted, None),
            window: CompactDuration::try_from(consumer.transactional_recovery_window)?,
            limits: decision_limits(consumer)?,
        })
    }

    /// Gives the client the producer `producer`.
    pub(crate) fn with_producer(&mut self, producer: TransactionalProducer<'_>) {
        self.producer = Some((producer.config.clone(), producer.telemetry));
    }
}

/// The transactional sends of a client cannot start.
#[derive(Debug, Error)]
pub(crate) enum SendsInitError {
    /// The transactional producers cannot start.
    #[error(transparent)]
    Factory(#[from] FactoryError),

    /// The pool of transactional producers cannot start.
    #[error("the pool of transactional producers cannot start: {0:#}")]
    Pool(#[from] BuildError),

    /// The reader of Kafka outcomes cannot start.
    #[error("the reader of transactional outcomes cannot start: {0:#}")]
    Prover(#[from] OutcomeError),

    /// The per-call settings are not supported.
    #[error(transparent)]
    Limits(#[from] TransactionalLimitError),

    /// `PROSODY_TRANSACTIONAL_RECOVERY_WINDOW` does not fit a timer duration.
    #[error("PROSODY_TRANSACTIONAL_RECOVERY_WINDOW is out of range: {0:#}")]
    Window(#[from] CompactDurationError),
}

/// Each failure comes from the settings or the host, so a restart with the
/// same settings fails the same way.
impl ClassifyError for SendsInitError {
    fn classify_error(&self) -> ErrorCategory {
        ErrorCategory::Terminal
    }
}

#[cfg(test)]
mod tests;
