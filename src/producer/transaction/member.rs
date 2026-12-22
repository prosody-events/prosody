//! The members of the pool: the producers that run transactions, and the
//! slots that hold them between leases.

use super::lease::Failure;
use super::{SendError, TransactionConfiguration};
use crate::Codec;
use crate::batch::{EnqueueError, Record};
use crate::coordinator::{DestinationError, describe};
use crate::kafka::LogContext;
use crate::loader::RawRecord;
use crate::producer::config::transactional_config;
use crate::producer::{ProducerConfiguration, ProsodyProducer};
use crate::propagator::new_propagator;
use crate::telemetry::sender::TelemetrySender;
use crate::{Offset, Partition, Topic};
use deadpool::managed::{Manager, Metrics, RecycleError, RecycleResult};
use rdkafka::ClientConfig;
use rdkafka::admin::AdminClient;
use rdkafka::error::RDKafkaErrorCode;
use rdkafka::error::{KafkaError, KafkaResult};
use rdkafka::message::{Header, OwnedHeaders};
use rdkafka::producer::FutureRecord;
use rdkafka::producer::{FutureProducer, Producer};
use rdkafka::util::Timeout;
use std::future::{Future, ready};
use std::marker::PhantomData;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;
use thiserror::Error;
use tokio::runtime::Handle;
use tokio::sync::{OnceCell, OwnedSemaphorePermit, Semaphore};
use tokio::task::spawn_blocking;
use tokio::time::Instant;
use tracing::Span;
use uuid::Uuid;
use validator::{Validate, ValidationErrors};

/// A member that returned this long ago leaves the pool at the next scan.
pub(super) const IDLE: Duration = Duration::from_mins(5);

/// A producer that runs one Kafka transaction at a time.
///
/// Each method except [`Member::enqueue`] can block. Call it on a blocking
/// thread.
pub(crate) trait Member: Send + Sync + 'static {
    /// Begins a transaction.
    fn begin(&self) -> KafkaResult<()>;

    /// Commits the transaction. It waits for each enqueued record first.
    fn commit(&self) -> Result<(), Failure>;

    /// Aborts the transaction. It fails each record that waits for delivery.
    fn abort(&self) -> Result<(), Failure>;

    /// Enqueues `record` in the transaction now, with the trace context of
    /// `span`. The returned future resolves to the partition and offset of
    /// the record when the broker confirms it.
    ///
    /// # Errors
    ///
    /// Returns [`EnqueueError::Full`] when the producer queue has no room.
    fn enqueue<'a>(
        &'a self,
        record: &'a Record,
        span: &Span,
    ) -> Result<
        impl Future<Output = Result<(Partition, Offset), SendError>> + Send + 'a,
        EnqueueError<SendError>,
    >;

    /// Enqueues `record`, an aborted record of a decided batch, in the
    /// transaction now. The record keeps its partition, key, value and
    /// headers. The member adds no header and no trace context, so the copy
    /// carries the same bytes as the aborted record.
    ///
    /// # Errors
    ///
    /// Returns [`EnqueueError::Full`] when the producer queue has no room.
    fn resend<'a>(
        &'a self,
        record: &'a RawRecord,
        span: &Span,
    ) -> Result<
        impl Future<Output = Result<(Partition, Offset), SendError>> + Send + 'a,
        EnqueueError<SendError>,
    >;
}

/// Creates the members of a pool.
pub(crate) trait Factory: Send + Sync + 'static {
    /// The member that it creates.
    type Member: Member;

    /// Creates member `n` of the pool, and initializes its transactions. Each
    /// member has a transactional ID that no other producer uses. It can block.
    ///
    /// # Errors
    ///
    /// Returns the error of the creation or of the initialization.
    fn create(&self, n: usize) -> KafkaResult<Self::Member>;

    /// The source system that each record of its members carries in a
    /// header.
    fn source_system(&self) -> &str;

    /// Checks that `topic` keeps each record for at least `window`, so
    /// recovery can read it at its saved offset.
    fn verify(
        &self,
        topic: Topic,
        window: Duration,
    ) -> impl Future<Output = Result<(), DestinationError>> + Send;
}

/// One place in the pool.
///
/// It holds a member between leases. A lease moves the member out, and puts it
/// back only after Kafka confirms the end of its transaction. A member with an
/// unknown outcome, a failed begin or an abandoned begin never returns. The
/// pool discards its empty slot.
pub(crate) struct Slot<M> {
    member: Option<M>,
    /// When the member last returned to the slot.
    returned: Instant,
    /// The permit of the producer of the slot. It drops after the member.
    _permit: OwnedSemaphorePermit,
}

/// The deadpool manager of the members of one client.
pub(crate) struct Members<F> {
    pub(super) factory: Arc<F>,
    /// The number of the next member: the count of started creations.
    pub(super) next: AtomicUsize,
    /// One permit for each producer that can exist. A producer holds its
    /// permit from before its creation until it has closed, so the client
    /// never holds more producers than the pool size. That includes the
    /// producers that the pool removed and that still close.
    pub(super) producers: Arc<Semaphore>,
}

/// A value whose drop can block, such as a producer. It drops on a blocking
/// thread, also when the caller of a blocking task stops its wait after the
/// task completed. Without a runtime, it drops in place.
struct Blocking<T: Send + 'static>(Option<T>);

/// Creates transactional Kafka producers with the client's producer settings.
pub(crate) struct KafkaFactory<C> {
    client: ClientConfig,
    /// The start of each transactional ID. It is unique to this factory.
    prefix: Box<str>,
    source_system: Box<str>,
    telemetry: TelemetrySender,
    /// The longest wait to initialize transactions.
    timeout: Duration,
    /// The admin client of [`Factory::verify`], created at its first use.
    admin: OnceCell<Arc<AdminClient<LogContext>>>,
    _codec: PhantomData<fn() -> C>,
}

impl<M> Slot<M> {
    /// Moves the member out. The slot stays empty until [`Slot::put`].
    pub(super) fn take(&mut self) -> Option<M> {
        self.member.take()
    }

    /// Returns `member` to the slot, and records the time of return.
    pub(super) fn put(&mut self, member: M) {
        self.member = Some(member);
        self.returned = Instant::now();
    }

    /// Whether the slot holds a member that returned less than [`IDLE`] before
    /// `now`.
    pub(super) fn active(&self, now: Instant) -> bool {
        self.member.is_some() && now.duration_since(self.returned) < IDLE
    }
}

impl<T: Send + 'static> Blocking<T> {
    /// The value. `None` only after the drop started.
    fn into_inner(mut self) -> Option<T> {
        self.0.take()
    }
}

impl<T: Send + 'static> Drop for Blocking<T> {
    fn drop(&mut self) {
        let Some(value) = self.0.take() else {
            return;
        };
        match Handle::try_current() {
            Ok(runtime) => drop(runtime.spawn_blocking(move || drop(value))),
            Err(_) => drop(value),
        }
    }
}

impl<F> Members<F> {
    /// The members that `factory` creates, at most `size` at once.
    pub(super) fn new(factory: F, size: usize) -> Self {
        Self {
            factory: Arc::new(factory),
            next: AtomicUsize::new(0),
            producers: Arc::new(Semaphore::new(size)),
        }
    }
}

impl<F: Factory> Manager for Members<F> {
    type Error = KafkaError;
    type Type = Slot<F::Member>;

    /// A cancelled creation runs to the end on its blocking thread. A
    /// blocking thread then drops the slot, so the permit returns only after
    /// the producer has closed.
    async fn create(&self) -> Result<Slot<F::Member>, KafkaError> {
        let permit = self
            .producers
            .clone()
            .acquire_owned()
            .await
            .map_err(|_| KafkaError::Canceled)?;
        let n = self.next.fetch_add(1, Ordering::Relaxed);
        let factory = self.factory.clone();
        run_blocking(move || {
            factory.create(n).map(|member| Slot {
                member: Some(member),
                returned: Instant::now(),
                _permit: permit,
            })
        })
        .await
    }

    fn recycle(
        &self,
        slot: &mut Slot<F::Member>,
        _metrics: &Metrics,
    ) -> impl Future<Output = RecycleResult<KafkaError>> + Send {
        ready(if slot.member.is_some() {
            Ok(())
        } else {
            Err(RecycleError::message("the transaction outcome is unknown"))
        })
    }
}

impl<C: Codec> KafkaFactory<C> {
    /// A factory with the settings of `config` and the transaction timeout of
    /// `transactions`.
    ///
    /// # Errors
    ///
    /// Returns an error if the configuration is invalid or the hostname cannot
    /// be retrieved.
    pub(crate) fn new(
        config: &ProducerConfiguration,
        transactions: &TransactionConfiguration,
        telemetry: TelemetrySender,
    ) -> Result<Self, FactoryError> {
        config.validate()?;
        Ok(Self {
            client: transactional_config(config, transactions.timeout)?,
            prefix: format!("{}-{}", config.source_system, Uuid::new_v4()).into(),
            source_system: config.source_system.clone().into_boxed_str(),
            telemetry,
            timeout: transactions.timeout,
            admin: OnceCell::new(),
            _codec: PhantomData,
        })
    }
}

impl<C: Codec> Factory for KafkaFactory<C> {
    type Member = ProsodyProducer<C>;

    fn create(&self, n: usize) -> KafkaResult<ProsodyProducer<C>> {
        let mut client = self.client.clone();
        client.set("transactional.id", format!("{}-{n}", self.prefix));
        let producer: FutureProducer<LogContext> = client.create_with_context(LogContext)?;
        producer.init_transactions(self.timeout)?;
        Ok(ProsodyProducer {
            send_timeout: Timeout::Never,
            source_system: self.source_system.clone(),
            producer,
            propagator: new_propagator(),
            telemetry: self.telemetry.clone(),
            _codec: PhantomData,
        })
    }

    fn source_system(&self) -> &str {
        &self.source_system
    }

    /// Creates the admin client on a blocking thread, once for the client.
    async fn verify(&self, topic: Topic, window: Duration) -> Result<(), DestinationError> {
        let create = || async {
            let client = self.client.clone();
            let created = spawn_blocking(move || client.create_with_context(LogContext)).await;
            created.map_err(|_| KafkaError::Canceled)?.map(Arc::new)
        };
        let admin = self.admin.get_or_try_init(create).await?;
        describe(Arc::clone(admin), topic)
            .await?
            .check(topic, window)
    }
}

/// The commit and the abort pass no timeout. librdkafka then waits at most for
/// the remaining transaction time, as it recommends.
impl<C: Codec> Member for ProsodyProducer<C> {
    fn begin(&self) -> KafkaResult<()> {
        self.producer.begin_transaction()
    }

    fn commit(&self) -> Result<(), Failure> {
        Ok(self.producer.commit_transaction(Timeout::Never)?)
    }

    fn abort(&self) -> Result<(), Failure> {
        Ok(self.producer.abort_transaction(Timeout::Never)?)
    }

    fn enqueue<'a>(
        &'a self,
        record: &'a Record,
        span: &Span,
    ) -> Result<
        impl Future<Output = Result<(Partition, Offset), SendError>> + Send + 'a,
        EnqueueError<SendError>,
    > {
        let delivery = self.enqueue_held(record, span)?;
        Ok(async move {
            let delivery = delivery.await?;
            Ok((delivery.partition, delivery.offset))
        })
    }

    fn resend<'a>(
        &'a self,
        record: &'a RawRecord,
        _span: &Span,
    ) -> Result<
        impl Future<Output = Result<(Partition, Offset), SendError>> + Send + 'a,
        EnqueueError<SendError>,
    > {
        let headers = OwnedHeaders::new_with_capacity(record.headers.len());
        let headers = (record.headers.iter()).fold(headers, |headers, (key, value)| {
            headers.insert(Header {
                key,
                value: value.as_deref(),
            })
        });
        let mut built = FutureRecord::<[u8], [u8]>::to(&record.topic)
            .partition(record.partition)
            .headers(headers);
        built.key = record.key.as_deref();
        built.payload = record.payload.as_deref();
        let delivery = self.producer.send_result(built).map_err(|(error, _)| {
            if matches!(
                error,
                KafkaError::MessageProduction(RDKafkaErrorCode::QueueFull)
            ) {
                EnqueueError::Full(error.into())
            } else {
                EnqueueError::Failed(error.into())
            }
        })?;
        Ok(async move {
            let delivery = delivery
                .await
                .map_err(|_| KafkaError::Canceled)?
                .map_err(|(error, _)| error)?;
            Ok((delivery.partition, delivery.offset))
        })
    }
}

/// Runs `task` on a blocking thread. When the caller stops its wait after
/// `task` completed, a blocking thread drops the value, so a producer never
/// closes on a Tokio worker.
pub(super) async fn run_blocking<T: Send + 'static>(
    task: impl FnOnce() -> KafkaResult<T> + Send + 'static,
) -> KafkaResult<T> {
    spawn_blocking(move || task().map(|value| Blocking(Some(value))))
        .await
        .map_err(|_| KafkaError::Canceled)??
        .into_inner()
        .ok_or(KafkaError::Canceled)
}

/// A [`KafkaFactory`] that cannot start.
#[derive(Debug, Error)]
pub(crate) enum FactoryError {
    /// The producer settings are not valid.
    #[error("invalid producer configuration: {0:#}")]
    Configuration(#[from] ValidationErrors),

    /// The hostname for the transactional ID is not available.
    #[error("failed to get hostname: {0:#}")]
    Hostname(#[from] whoami::Error),
}
