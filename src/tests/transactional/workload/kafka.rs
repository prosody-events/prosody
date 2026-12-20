//! Transactional producers on the broker of `docker-compose.yaml`.
//!
//! The client factory of the crate is private to the transaction module. This
//! factory makes the librdkafka settings that the workload needs: a
//! transactional ID for each producer, `acks=all`, idempotence, and the
//! transaction timeout. Each record carries its key, its value, and the
//! record id header.
//!
//! No measurement counts until the workload uses the client factory. That
//! factory also writes the source system and trace headers, which change the
//! bytes of each record. Switch to its constructor when #171 exposes it.

use crate::batch::{EnqueueError, Record};
use crate::kafka::base_config;
use crate::producer::transaction::{Factory, Failure, Member, SendError};
use crate::record::RECORD_ID_HEADER;
use crate::test_util::kafka::BOOTSTRAP;
use crate::{Offset, Partition};
use rdkafka::ClientConfig;
use rdkafka::error::{KafkaError, KafkaResult, RDKafkaErrorCode};
use rdkafka::message::{Header, OwnedHeaders};
use rdkafka::producer::{FutureProducer, FutureRecord, Producer};
use rdkafka::util::Timeout;
use std::future::Future;
use std::time::Duration;
use tracing::Span;
use uuid::Uuid;

/// The source system of the workload records.
pub(super) const SOURCE: &str = "tx-workload";

/// Creates transactional producers with unique transactional IDs.
pub(super) struct Kafka {
    client: ClientConfig,
    prefix: String,
    timeout: Duration,
}

/// A transactional producer of [`Kafka`].
pub(super) struct Transacting(FutureProducer);

impl Kafka {
    /// A factory whose transactions time out on the broker after `timeout`.
    pub(super) fn new(timeout: Duration) -> Self {
        let mut client = base_config(BOOTSTRAP.to_owned(), None);
        client
            .set("acks", "all")
            .set("enable.idempotence", "true")
            .set("linger.ms", "5")
            .set("transaction.timeout.ms", timeout.as_millis().to_string());
        Self {
            client,
            prefix: format!("{SOURCE}-{}", Uuid::new_v4()),
            timeout,
        }
    }
}

impl Factory for Kafka {
    type Member = Transacting;

    fn create(&self, n: usize) -> KafkaResult<Transacting> {
        let mut client = self.client.clone();
        client.set("transactional.id", format!("{}-{n}", self.prefix));
        let producer: FutureProducer = client.create()?;
        producer.init_transactions(self.timeout)?;
        Ok(Transacting(producer))
    }

    fn source_system(&self) -> &str {
        SOURCE
    }
}

impl Member for Transacting {
    fn begin(&self) -> KafkaResult<()> {
        self.0.begin_transaction()
    }

    fn commit(&self) -> Result<(), Failure> {
        Ok(self.0.commit_transaction(Timeout::Never)?)
    }

    fn abort(&self) -> Result<(), Failure> {
        Ok(self.0.abort_transaction(Timeout::Never)?)
    }

    fn enqueue<'a>(
        &'a self,
        record: &'a Record,
        _span: &Span,
    ) -> Result<
        impl Future<Output = Result<(Partition, Offset), SendError>> + Send + 'a,
        EnqueueError<SendError>,
    > {
        let headers = OwnedHeaders::new_with_capacity(1).insert(Header {
            key: RECORD_ID_HEADER,
            value: Some(record.id.as_str()),
        });
        let mut built = FutureRecord::<str, [u8]>::to(&record.topic)
            .key(record.key.as_ref())
            .headers(headers);
        if let Some(payload) = record.payload.as_deref() {
            built = built.payload(payload);
        }
        let delivery = self
            .0
            .send_result(built)
            .map_err(|(error, _)| match error {
                KafkaError::MessageProduction(RDKafkaErrorCode::QueueFull) => {
                    EnqueueError::Full(error.into())
                }
                error => EnqueueError::Failed(error.into()),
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
