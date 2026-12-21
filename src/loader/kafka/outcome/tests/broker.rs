//! The whole proof against a real broker, with the transactions of a test
//! producer.

use super::super::pass::Proof;
use super::fixture::{LONG_TIMEOUT, SHORT_TIMEOUT, TestTransaction, Written, raw};
use super::*;
use crate::kafka::base_config;
use crate::otel::SpanRelation;
use crate::test_util::kafka::{BOOTSTRAP, admin, create_topic, delete_topic, with_topic};
use crate::test_util::{ModelProperty, TEST_RUNTIME, integration_test_count};
use color_eyre::Result;
use color_eyre::eyre::{OptionExt, bail, eyre};
use quickcheck::{Arbitrary, Gen, QuickCheck};
use rdkafka::consumer::{BaseConsumer, Consumer};
use std::sync::OnceLock;
use tokio::task::spawn_blocking;
use tokio::time::timeout;

/// How long one proof that must finish waits for its reads.
const WAIT: Duration = Duration::from_secs(30);

/// How long one proof of an open transaction waits.
const SHORT_WAIT: Duration = Duration::from_secs(1);

/// The partitions of each test topic.
const PARTITIONS: u16 = 4;

/// The topic of [`proves_the_outcome_of_each_transaction`].
static OUTCOME_TOPIC: OnceLock<Topic> = OnceLock::new();

/// One record of a generated transaction: a partition choice, a key, and a
/// payload. `None` is a null key or a tombstone.
type Spec = (u8, Option<Vec<u8>>, Option<Vec<u8>>);

/// The records of one transaction, and whether it commits.
#[derive(Clone, Debug)]
struct Batch {
    records: Vec<Spec>,
    commit: bool,
}

/// Every transaction that commits proves committed, and every transaction
/// that aborts proves aborted with its records in their original slots.
/// Batches write to several partitions in any order, with null keys and
/// tombstones.
#[test]
fn proves_the_outcome_of_each_transaction() -> Result<()> {
    let topic = Topic::from(&*format!("outcome_{}", Uuid::new_v4()));
    TEST_RUNTIME.block_on(create_topic(&topic, PARTITIONS))?;
    if OUTCOME_TOPIC.set(topic).is_err() {
        bail!("the outcome topic was already set");
    }

    let result = QuickCheck::new()
        .tests(integration_test_count(10))
        .quicktest(ModelProperty(proves_batch as fn(Batch) -> Result<bool>));
    TEST_RUNTIME.block_on(delete_topic(&topic))?;
    result.map(drop).map_err(|failure| eyre!("{failure:?}"))
}

/// An aborted record at the tail of an idle partition proves aborted. A
/// producer that dies after its commit proves committed. A producer that dies
/// with its transaction open proves nothing until the broker aborts it, and
/// then proves aborted. The broker holds each fetch of the reader, so a poll
/// returns nothing before the records arrive. Such a poll proves nothing.
#[tokio::test]
async fn proves_the_outcome_after_a_producer_dies() -> Result<()> {
    with_topic(
        &format!("outcome_{}", Uuid::new_v4()),
        PARTITIONS,
        async |name| {
            let topic = Topic::from(name);
            let reader = held_reader()?;

            // An aborted record at the tail of a partition with no later
            // traffic.
            let tail = TestTransaction::begin(LONG_TIMEOUT).await?;
            let aborted = tail.send(vec![raw(topic, 0, Some(b"k"), None)]).await?;
            tail.abort().await?;
            let Some(&Written { offset, .. }) = aborted.first() else {
                bail!("the fixture returned no record");
            };
            assert_eq!(
                proof(reader.prove(&batch(&aborted)?, &ids(), WAIT).await?),
                Proof::Aborted(records(&aborted)),
                "an aborted tail proves aborted"
            );
            // The proof waited for the committed end, so the abort marker is
            // in the log.
            let (_, end) = log_end(topic, 0).await?;
            assert_eq!(
                end,
                offset + 2,
                "the record and its marker end the partition"
            );

            // The producer dies after its commit.
            let committed = TestTransaction::begin(SHORT_TIMEOUT).await?;
            let written = committed
                .send(vec![raw(topic, 1, None, Some(b"v"))])
                .await?;
            committed.commit().await?;
            assert_eq!(
                proof(reader.prove(&batch(&written)?, &ids(), WAIT).await?),
                Proof::Committed,
                "a commit before the producer dies proves committed"
            );

            // The producer dies with its transaction open. Only the broker's
            // abort resolves it.
            let killed = TestTransaction::begin(SHORT_TIMEOUT).await?;
            let written = killed
                .send(vec![raw(topic, 2, Some(b"k"), Some(b"v"))])
                .await?;
            killed.kill().await?;
            let targets = batch(&written)?;
            // The broker holds each fetch for 500 ms, and the proof of an
            // abort makes two reads, so it needs more than SHORT_WAIT.
            let resolved = timeout(Duration::from_mins(2), async {
                loop {
                    match reader.prove(&targets, &ids(), WAIT).await? {
                        Outcome::Unresolved => {}
                        outcome => return Ok::<_, OutcomeError>(outcome),
                    }
                }
            })
            .await
            .map_err(|_| eyre!("the broker never aborted the transaction"))??;
            assert_eq!(
                proof(resolved),
                Proof::Aborted(records(&written)),
                "the broker aborts the transaction of a dead producer"
            );
            Ok(())
        },
    )
    .await
}

/// An open transaction proves nothing, however often a proof times out. Its
/// commit then proves committed.
#[tokio::test]
async fn an_open_transaction_is_unresolved() -> Result<()> {
    with_topic(&format!("outcome_{}", Uuid::new_v4()), 1, async |name| {
        let topic = Topic::from(name);
        let reader = reader()?;
        let open = TestTransaction::begin(LONG_TIMEOUT).await?;
        let written = open
            .send(vec![
                raw(topic, 0, Some(b"a"), Some(b"1")),
                raw(topic, 0, None, None),
            ])
            .await?;
        let targets = batch(&written)?;

        for _ in 0..3_u8 {
            assert_eq!(
                proof(reader.prove(&targets, &ids(), SHORT_WAIT).await?),
                Proof::Unresolved,
                "a timeout proves no outcome"
            );
        }
        open.commit().await?;
        assert_eq!(
            proof(reader.prove(&targets, &ids(), WAIT).await?),
            Proof::Committed,
            "the commit proves committed"
        );
        Ok(())
    })
    .await
}

/// A dropped proof stops its reads and returns its permit long before its
/// wait ends.
#[tokio::test]
async fn a_dropped_proof_stops_its_reads() -> Result<()> {
    with_topic(&format!("outcome_{}", Uuid::new_v4()), 1, async |name| {
        let topic = Topic::from(name);
        let reader = reader()?;
        let open = TestTransaction::begin(LONG_TIMEOUT).await?;
        let written = open
            .send(vec![raw(topic, 0, Some(b"a"), Some(b"1"))])
            .await?;
        let targets = batch(&written)?;

        let ids = ids();
        let proof = reader.prove(&targets, &ids, LONG_TIMEOUT);
        if timeout(SHORT_WAIT, proof).await.is_ok() {
            bail!("an open transaction ended its proof");
        }
        let permits = timeout(WAIT, reader.proofs.acquire_many(u32::try_from(PROOFS)?))
            .await
            .map_err(|_| eyre!("the dropped proof kept its permit"))??;
        drop(permits);
        open.abort().await
    })
    .await
}

/// Mixed evidence, another identity in either log, no identity in the full
/// log, a missing record, a truncated log, a changed topic, and an expired
/// deadline each stop the proof. Aborted records over the byte limit stop
/// it too.
#[tokio::test]
async fn stops_on_evidence_that_no_transaction_gives() -> Result<()> {
    with_topic(
        &format!("outcome_{}", Uuid::new_v4()),
        PARTITIONS,
        async |name| {
            let topic = Topic::from(name);
            let reader = reader()?;

            let first = TestTransaction::begin(LONG_TIMEOUT).await?;
            let committed = first
                .send(vec![raw(topic, 0, Some(b"a"), Some(b"1"))])
                .await?;
            first.commit().await?;
            let second = TestTransaction::begin(LONG_TIMEOUT).await?;
            let aborted = second
                .send(vec![raw(topic, 0, Some(b"b"), Some(b"2"))])
                .await?;
            second.abort().await?;
            let third = TestTransaction::begin(LONG_TIMEOUT).await?;
            let bare = third
                .send_without_id(raw(topic, 0, Some(b"c"), Some(b"3")))
                .await?;
            third.abort().await?;
            let (Some(a), Some(b)) = (committed.first(), aborted.first()) else {
                bail!("the fixture returned no record");
            };
            let at =
                |written: &Written, offset, id| output(topic, written.record.partition, offset, id);

            let cases = [
                (
                    vec![at(a, a.offset, &a.id), at(b, b.offset, &b.id)],
                    Reason::Mixed,
                ),
                (vec![at(a, a.offset, &b.id)], Reason::Mismatch),
                // The aborted record at the saved offset has another identity.
                (vec![at(b, b.offset, &a.id)], Reason::Mismatch),
                // The aborted record at the saved offset has no identity.
                (vec![at(&bare, bare.offset, &bare.id)], Reason::Mismatch),
                // The offset after an aborted record holds its abort marker.
                (vec![at(b, b.offset + 1, &b.id)], Reason::Missing),
            ];
            for (outputs, expected) in cases {
                let targets = targets(outputs, CompactDateTime::MAX)?;
                let result = reader.prove(&targets, &ids(), WAIT).await;
                assert_eq!(reason(&result), Some(expected), "{result:?}");
            }

            let targets = targets(vec![at(a, a.offset, &a.id)], CompactDateTime::MIN)?;
            let result = reader.prove(&targets, &ids(), WAIT).await;
            assert_eq!(reason(&result), Some(Reason::Expired), "{result:?}");

            let targets = batch(&committed)?;
            for changed in [Some(TopicId::from(Uuid::new_v4())), None] {
                let result = reader.prove(&targets, &Ids(changed), WAIT).await;
                assert_eq!(reason(&result), Some(Reason::TopicChanged), "{result:?}");
            }

            let fourth = TestTransaction::begin(LONG_TIMEOUT).await?;
            let deleted = fourth
                .send(vec![raw(topic, 1, Some(b"d"), Some(b"4"))])
                .await?;
            fourth.commit().await?;
            let Some(c) = deleted.first() else {
                bail!("the fixture returned no record");
            };
            admin()?
                .delete_records([(topic, 1_i32, c.offset + 1)])
                .await?;
            let result = reader.prove(&batch(&deleted)?, &ids(), WAIT).await;
            assert_eq!(reason(&result), Some(Reason::Truncated), "{result:?}");

            // The aborted record fits a limit of its own size, and passes a
            // limit one byte lower.
            let size = b.record.bytes().ok_or_eyre("the record size overflows")?;
            let mut tight = OutcomeReader {
                max_bytes: size,
                ..reader.clone()
            };
            let fits = proof(tight.prove(&batch(&aborted)?, &ids(), WAIT).await?);
            assert_eq!(fits, Proof::Aborted(records(&aborted)), "at the limit");
            tight.max_bytes = size - 1;
            let result = tight.prove(&batch(&aborted)?, &ids(), WAIT).await;
            assert!(
                matches!(result, Err(OutcomeError::Oversized { .. })),
                "one byte over the limit: {result:?}"
            );
            Ok(())
        },
    )
    .await
}

/// The proof that `outcome` shows, with the records of a replay.
fn proof(outcome: Outcome) -> Proof {
    match outcome {
        Outcome::Committed => Proof::Committed,
        Outcome::Aborted(replay) => Proof::Aborted(replay.records().to_vec()),
        Outcome::Unresolved => Proof::Unresolved,
    }
}

/// Writes `batch` in one transaction, ends it, and checks the proof.
fn proves_batch(case: Batch) -> Result<bool> {
    let Some(&topic) = OUTCOME_TOPIC.get() else {
        bail!("the outcome topic is not set");
    };
    TEST_RUNTIME.block_on(async {
        let sent = case
            .records
            .into_iter()
            .map(|(partition, key, payload)| {
                raw(
                    topic,
                    Partition::from(partition) % Partition::from(PARTITIONS),
                    key.as_deref(),
                    payload.as_deref(),
                )
            })
            .collect();
        let transaction = TestTransaction::begin(LONG_TIMEOUT).await?;
        let written = transaction.send(sent).await?;
        let expected = if case.commit {
            transaction.commit().await?;
            Proof::Committed
        } else {
            transaction.abort().await?;
            Proof::Aborted(records(&written))
        };
        Ok(proof(reader()?.prove(&batch(&written)?, &ids(), WAIT).await?) == expected)
    })
}

impl Arbitrary for Batch {
    fn arbitrary(g: &mut Gen) -> Self {
        let count = usize::arbitrary(g) % 6 + 1;
        Self {
            records: (0..count).map(|_| Arbitrary::arbitrary(g)).collect(),
            commit: bool::arbitrary(g),
        }
    }

    fn shrink(&self) -> Box<dyn Iterator<Item = Self>> {
        let commit = self.commit;
        Box::new(
            self.records
                .shrink()
                .filter(|records| !records.is_empty())
                .map(move |records| Self { records, commit }),
        )
    }
}

/// The targets of a decision whose outputs are `written`, in order.
fn batch(written: &[Written]) -> Result<Arc<Targets>> {
    let outputs = written
        .iter()
        .map(|written| {
            output(
                written.record.topic,
                written.record.partition,
                written.offset,
                &written.id,
            )
        })
        .collect();
    targets(outputs, CompactDateTime::MAX)
}

/// The records of `written`, in order.
fn records(written: &[Written]) -> Vec<RawRecord> {
    written
        .iter()
        .map(|written| written.record.clone())
        .collect()
}

/// A reader whose broker holds each fetch for 500 ms, because the fetch
/// asks for more bytes than the partition has.
fn held_reader() -> Result<OutcomeReader> {
    let mut reader = reader()?;
    reader
        .client
        .set("fetch.min.bytes", "100000000")
        .set("fetch.wait.max.ms", "500");
    Ok(reader)
}

/// A reader for the local broker.
fn reader() -> Result<OutcomeReader> {
    Ok(OutcomeReader::new(
        &LoaderConfiguration {
            bootstrap_servers: vec![BOOTSTRAP.to_owned()],
            group_id: "prosody-test".to_owned(),
            rack: None,
            connections_max_idle: None,
            max_permits: 1,
            cache_size: 1,
            cassandra_ttl: Duration::from_hours(1),
            seek_timeout: Duration::from_secs(5),
            discard_threshold: 0,
            message_spans: SpanRelation::default(),
            responder: None,
        },
        Limits::DEFAULT,
    )?)
}

/// The fresh low and high watermarks of the full log of `partition`. A
/// blocking thread creates, queries, and closes the consumer.
async fn log_end(topic: Topic, partition: Partition) -> Result<(Offset, Offset)> {
    let watermarks = spawn_blocking(move || {
        let consumer: BaseConsumer = base_config(BOOTSTRAP, None)
            .set("group.id", "prosody-test-outcome")
            .set("isolation.level", "read_uncommitted")
            .create()?;
        consumer.fetch_watermarks(topic.as_ref(), partition, Duration::from_secs(10))
    })
    .await??;
    Ok(watermarks)
}
