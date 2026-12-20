//! The promotion fixture: keyed-state sessions over the memory cell store,
//! gates on the promotion of each collection, a reader of committed state,
//! and a reader of the output topic at `read_committed`.

use super::oracle::{Call, Field, Op};
use crate::codec::JsonCodec;
use crate::consumer::partition::ShutdownPhase;
use crate::kafka::base_config;
use crate::loader::MemoryLoader;
use crate::producer::{ProducerConfiguration, ProsodyProducer};
use crate::state::cached::Cached;
use crate::state::descriptor::map::entry_cell_for;
use crate::state::descriptor::{
    MapDescriptor, StateDescriptor, ValueDescriptor, map_state, value_state,
};
use crate::state::fjall::test_db;
use crate::state::memory::{MemoryCellStore, MemoryCells};
use crate::state::order_codec::{OrderedKeyCodec, Utf8KeyCodec};
use crate::state::publisher::TopicRoutes;
use crate::state::registry::{CollectionDef, CollectionDefRegistry};
use crate::state::session::sealed::Staged;
use crate::state::session::{KeyedStateSession, SessionParts, StageResult, TerminationWatch};
use crate::state::tests::cell_suite::value_cell;
use crate::state::tests::support::{
    HoldingCellStore, Holds, MemoryDeduplicationStore, probe, promote_fully, stage_one_attempt,
};
use crate::state::{CollectionId, MemoryBackend, StateKey, StateName, StateType};
use crate::telemetry::Telemetry;
use crate::test_util::kafka::{BOOTSTRAP, create_topic, delete_topic};
use crate::timers::duration::CompactDuration;
use crate::{Offset, Topic};
use color_eyre::eyre::{Result, bail, eyre};
use futures::{StreamExt, TryStreamExt, stream};
use rdkafka::consumer::{Consumer, StreamConsumer};
use rdkafka::{Message, Offset as KafkaOffset, TopicPartitionList};
use serde_json::Value;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::watch;
use tokio::time::timeout;
use uuid::Uuid;

/// The value collection that each call sets.
pub(super) const LEDGER: &str = "tx_ledger";

/// The map collection that each call sets or clears.
pub(super) const INDEX: &str = "tx_index";

/// The hang-guard of each wait. It detects a hang and is never the assertion.
pub(super) const GUARD: Duration = Duration::from_mins(1);

/// The concurrent reads of one committed-state check.
const READS: usize = 8;

/// The cell store of the sessions: the production cache over the gates over
/// the memory store.
type Store = Cached<HoldingCellStore<MemoryCellStore>>;

/// The backend of the sessions.
type Backend = MemoryBackend<MemoryDeduplicationStore, Store>;

/// One session of one call.
type Session = KeyedStateSession<Backend, MemoryLoader<Value>>;

/// Keyed-state sessions over the memory cell store for one fresh segment.
pub(super) struct Fixture {
    store: Store,
    /// The gates of the store. [`Holds::promotion`] parks the promotion of
    /// one collection before it reaches the memory store.
    pub(super) holds: Arc<Holds>,
    registry: Arc<CollectionDefRegistry>,
    dedup: MemoryDeduplicationStore,
    /// The cells under the store, which a reader outside the owner reads.
    cells: MemoryCells,
    segment: Uuid,
}

/// The output topic, and a reader of it that sees only committed records.
pub(super) struct Output {
    name: String,
    producer: ProsodyProducer<JsonCodec>,
    reader: StreamConsumer,
}

impl Fixture {
    /// A fixture over fresh memory cells, with the fjall database keyspace
    /// `name`. The ledger and the index are `ReadCommitted` collections
    /// without a TTL.
    pub(super) fn new(name: &str) -> Result<Self> {
        let mut registry = CollectionDefRegistry::default();
        registry.register(&ledger(), CollectionDef::new(None))?;
        registry.register(&index(), CollectionDef::new(None))?;

        let cells = MemoryCells::new();
        let holding = HoldingCellStore::new(MemoryCellStore::new(cells.clone()));
        let holds = holding.holds();
        Ok(Self {
            store: Cached::new(test_db::cache(name)?, holding),
            holds,
            registry: Arc::new(registry),
            dedup: MemoryDeduplicationStore::default(),
            cells,
            segment: Uuid::new_v4(),
        })
    }

    /// Runs the state changes of `call` as event `event`, and stages them.
    pub(super) async fn stage(&self, call: &Call, event: u128) -> Result<Staged<Store, ()>> {
        let session = self.session(&call.key, event);
        let ledger = ledger()
            .bind(&session)
            .map_err(|error| eyre!("bind the ledger: {error}"))?;
        let index = index()
            .bind(&session)
            .map_err(|error| eyre!("bind the index: {error}"))?;
        for op in &call.ops {
            match op {
                Op::Ledger(value) => ledger.set(value.clone()).await?,
                Op::Index(entry, value) => index.set(entry.as_str(), value.clone()).await?,
                Op::ClearIndex => index.clear().await?,
                Op::Send(_) => {}
            }
        }
        match stage_one_attempt(&session).await? {
            StageResult::Staged(staged) => Ok(staged),
            StageResult::Clean(_) => bail!("the call changed no `ReadCommitted` collection"),
            StageResult::Rejected(_) | StageResult::Abandoned => {
                bail!("the stage failed on a healthy store")
            }
        }
    }

    /// Stages and promotes `call` as event `event`, with no gate armed.
    pub(super) async fn commit(&self, call: &Call, event: u128) -> Result<()> {
        promote_fully(self.stage(call, event).await?).await
    }

    /// The committed value of each of `fields`, as a reader outside the
    /// owner sees it.
    pub(super) async fn committed<'a>(
        &self,
        fields: impl IntoIterator<Item = &'a Field>,
    ) -> Result<BTreeMap<Field, Option<Value>>> {
        stream::iter(fields)
            .map(|field| async move { Ok((field.clone(), self.read(field).await?)) })
            .buffer_unordered(READS)
            .try_collect()
            .await
    }

    /// The committed value of `field`.
    async fn read(&self, field: &Field) -> Result<Option<Value>> {
        let (key, name, cell) = match field {
            Field::Ledger(key) => (key, LEDGER, value_cell()),
            Field::Index(key, entry) => (key, INDEX, entry_cell_for(&Utf8KeyCodec::encode(entry))),
        };
        let id = CollectionId::new(
            StateKey::new(self.segment, Arc::from(key.as_str())),
            StateType::Application,
            StateName::try_new(name)?,
        );
        let bytes = self.cells.read_committed(&id, cell.as_ref()).await;
        Ok(bytes
            .map(|bytes| serde_json::from_slice(&bytes))
            .transpose()?)
    }

    /// A session of event `event` for `key`.
    fn session(&self, key: &str, event: u128) -> Session {
        let (_shutdown, shutdown) = watch::channel(ShutdownPhase::default());
        let (_cancel, cancel) = watch::channel(false);
        KeyedStateSession::new(SessionParts::<Backend, _> {
            cell: self.store.clone(),
            dirty: Arc::default(),
            dedup: self.dedup.clone(),
            loader: MemoryLoader::new(),
            registry: self.registry.clone(),
            state_key: StateKey::new(self.segment, Arc::from(key)),
            event: probe(event),
            dedup_ttl: CompactDuration::new(30),
            checks: (),
            routes: TopicRoutes::Unpublished,
            termination: TerminationWatch::new(shutdown, cancel),
        })
    }
}

impl Output {
    /// Creates a fresh output topic with one partition and opens its reader.
    pub(super) async fn open() -> Result<Self> {
        let name = format!("tx-output-{}", Uuid::new_v4());
        create_topic(&name, 1).await?;
        let config = ProducerConfiguration::builder()
            .bootstrap_servers(vec![BOOTSTRAP.to_owned()])
            .source_system("tx-fixture")
            .build()?;
        let producer = ProsodyProducer::new(&config, Telemetry::new().sender())?;
        let reader: StreamConsumer = base_config(BOOTSTRAP, None)
            .set("group.id", Uuid::new_v4().to_string())
            .set("enable.auto.commit", "false")
            .set("isolation.level", "read_committed")
            .create()?;
        let mut assignment = TopicPartitionList::with_capacity(1);
        assignment.add_partition_offset(&name, 0, KafkaOffset::Beginning)?;
        reader.assign(&assignment)?;
        Ok(Self {
            name,
            producer,
            reader,
        })
    }

    /// Publishes the records of `call` in call order. Today the leaf flushes
    /// held sends at the end of the attempt, before settlement promotes, so
    /// the fixture publishes at that point.
    pub(super) async fn publish(&self, call: &Call) -> Result<()> {
        let topic = Topic::from(self.name.as_str());
        for op in &call.ops {
            match op {
                Op::Send(Some(payload)) => {
                    let payload = payload.clone();
                    self.producer.send([], topic, &call.key, payload).await?;
                }
                Op::Send(None) => self.producer.excise([], topic, &call.key).await?,
                Op::Ledger(_) | Op::Index(..) | Op::ClearIndex => {}
            }
        }
        Ok(())
    }

    /// The next record that the `read_committed` reader sees: its offset,
    /// key, and payload. A tombstone has no payload.
    pub(super) async fn next(&self) -> Result<(Offset, String, Option<Value>)> {
        let message = timeout(GUARD, self.reader.recv())
            .await
            .map_err(|_| eyre!("the reader saw no record"))??;
        let key = String::from_utf8(message.key().unwrap_or_default().to_vec())?;
        let payload = message.payload().map(serde_json::from_slice).transpose()?;
        Ok((message.offset(), key, payload))
    }

    /// Deletes the output topic.
    pub(super) async fn close(self) -> Result<()> {
        drop(self.reader);
        delete_topic(&self.name).await
    }
}

/// The ledger collection.
fn ledger() -> ValueDescriptor {
    value_state(LEDGER)
}

/// The index collection.
fn index() -> MapDescriptor<Utf8KeyCodec> {
    map_state(INDEX)
}
