//! The decision store contract, as a trace of owner operations checked against
//! a model.
//!
//! Each write can meet scripted faults before it succeeds. A lost
//! acknowledgment applies the write and then fails. A rejection fails with no
//! effect. A write that shutdown interrupts has an unknown outcome. The next
//! owner must read the row, and a repeat of the same bytes resolves it.
//!
//! Damage writes malformed bytes into a row outside any owner. Each later
//! owner must fail to open the row, and the row must keep the bytes.

use crate::Topic;
use crate::decision::limits::Limits;
use crate::decision::store::{
    DecisionStore, DecisionWriter, OpenError, Pending, Stored, Unresolved, Update,
};
use crate::decision::tests::malformed::Malformed;
use crate::decision::{Decision, DecodeError, SegmentKey};
use crate::error::{ClassifyError, ErrorCategory, RetryAlert};
use bytes::Bytes;
use color_eyre::Result;
use color_eyre::eyre::{bail, ensure};
use parking_lot::Mutex;
use quickcheck::{Arbitrary, Gen};
use std::collections::VecDeque;
use std::fmt::Debug;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use thiserror::Error;
use uuid::Uuid;

/// The count of segments in a trace.
const KEYS: usize = 2;

/// The effect of one failed write attempt.
#[derive(Clone, Copy, Debug)]
pub(super) enum Fault {
    /// The store applies the write, and its acknowledgment is lost.
    Lost,
    /// The store rejects the write with no effect.
    Rejected,
}

/// One operation of an owner.
#[derive(Clone, Debug)]
pub(super) enum Op {
    /// Opens the row of a segment that starts to send transactionally. It
    /// writes an idle row only when the row is missing.
    Initialize(usize),
    /// Reads the row as a new owner, with the same store.
    Open(usize),
    /// Writes `update` through the writer of the segment. Each attempt meets
    /// the next fault, and then an attempt succeeds. When `interrupted`,
    /// shutdown stops the write after the faults instead.
    Write {
        key: usize,
        update: Pending,
        faults: Vec<Fault>,
        interrupted: bool,
    },
    /// Writes malformed bytes into the row, as corrupt storage or another
    /// release can.
    Damage(usize, Box<Malformed>),
}

/// The row that the model expects.
#[derive(Clone, Debug)]
enum Row {
    /// A row that holds a pending batch or an idle segment.
    Valid(Pending),
    /// A row that holds malformed bytes, which the decoder rejects with the
    /// error.
    Damaged(Bytes, DecodeError),
}

/// A valid sequence of owner operations.
#[derive(Clone, Debug)]
pub(super) struct Trace(Vec<Op>);

/// A store whose writes meet scripted faults.
#[derive(Clone, Debug)]
struct Faulty<S> {
    inner: S,
    script: Arc<Mutex<VecDeque<Fault>>>,
    attempts: Arc<AtomicUsize>,
}

/// A scripted fault, or a failure of the store under the test.
#[derive(Debug, Error)]
enum FaultError<E> {
    #[error("injected fault")]
    Injected,
    #[error(transparent)]
    Store(E),
}

impl Arbitrary for Trace {
    /// Writes only through a writer that exists, initializes a missing row
    /// and sometimes an existing row, and after an interrupted write often
    /// repeats its update. A damaged row stays damaged, so each later
    /// operation on it opens it.
    fn arbitrary(g: &mut Gen) -> Self {
        let mut exists = [false; KEYS];
        let mut damaged = [false; KEYS];
        let mut owned = [false; KEYS];
        let mut unresolved: [Option<Pending>; KEYS] = Default::default();
        let mut ops = Vec::new();
        for _ in 0..=below(g, 10) {
            let key = below(g, KEYS);
            let op = if !damaged[key] && below(g, 8) == 0 {
                (exists[key], damaged[key], owned[key]) = (true, true, false);
                Op::Damage(key, Box::new(Malformed::arbitrary(g)))
            } else if (!exists[key] && bool::arbitrary(g)) || below(g, 8) == 0 {
                (exists[key], owned[key]) = (true, !damaged[key]);
                Op::Initialize(key)
            } else if !owned[key] || below(g, 4) == 0 {
                owned[key] = exists[key] && !damaged[key];
                Op::Open(key)
            } else {
                let update = match unresolved[key].take() {
                    Some(update) if bool::arbitrary(g) => update,
                    _ if bool::arbitrary(g) => Pending::Idle,
                    _ => Pending::Decided(Box::new(Decision::arbitrary(g))),
                };
                let faults = (0..[0_usize, 0, 0, 1, 2][below(g, 5)])
                    .map(|_| {
                        *g.choose(&[Fault::Lost, Fault::Rejected])
                            .unwrap_or(&Fault::Lost)
                    })
                    .collect();
                let interrupted = below(g, 4) == 0;
                if interrupted {
                    owned[key] = false;
                    unresolved[key] = Some(update.clone());
                }
                Op::Write {
                    key,
                    update,
                    faults,
                    interrupted,
                }
            };
            ops.push(op);
        }
        Self(ops)
    }
}

impl<S: DecisionStore> DecisionStore for Faulty<S> {
    type Error = FaultError<S::Error>;

    async fn read(&self, key: SegmentKey) -> Result<Stored, Self::Error> {
        self.inner.read(key).await.map_err(FaultError::Store)
    }

    async fn write(&self, key: SegmentKey, pending: Bytes) -> Result<(), Self::Error> {
        self.attempts.fetch_add(1, Ordering::SeqCst);
        let fault = self.script.lock().pop_front();
        if !matches!(fault, Some(Fault::Rejected)) {
            self.inner
                .write(key, pending)
                .await
                .map_err(FaultError::Store)?;
        }
        match fault {
            None => Ok(()),
            Some(_) => Err(FaultError::Injected),
        }
    }
}

impl<E: ClassifyError> ClassifyError for FaultError<E> {
    fn classify_error(&self) -> ErrorCategory {
        match self {
            Self::Injected => ErrorCategory::Transient,
            Self::Store(error) => error.classify_error(),
        }
    }
}

/// Fresh segment keys, so runs on a shared store never meet.
pub(super) fn keys() -> [SegmentKey; KEYS] {
    let group = Uuid::new_v4().to_string();
    [0, 1].map(|partition| SegmentKey::new(Topic::from("segments"), partition, &group))
}

/// Runs `trace` against `store` and a model of each row. Each new owner gets
/// a clone of `store`. At the end, a new owner of each segment reads the
/// model through `restarted`, the store of a new process.
///
/// # Errors
///
/// Returns an error when the store disagrees with the model, or when a write
/// returns before an attempt succeeded.
pub(super) async fn run_trace<S>(
    store: S,
    restarted: S,
    keys: [SegmentKey; KEYS],
    trace: Trace,
) -> Result<()>
where
    S: DecisionStore + Clone + Debug,
{
    let script = Arc::new(Mutex::new(VecDeque::new()));
    let attempts = Arc::new(AtomicUsize::new(0));
    let store = Faulty {
        inner: store,
        script: script.clone(),
        attempts: attempts.clone(),
    };
    let alert = RetryAlert::default();
    let mut model: [Option<Row>; KEYS] = Default::default();
    let mut writers: [Option<DecisionWriter<Faulty<S>>>; KEYS] = Default::default();

    for (index, op) in trace.0.into_iter().enumerate() {
        match op {
            Op::Initialize(key) => {
                let model = model[key].get_or_insert(Row::Valid(Pending::Idle));
                let initialize = DecisionWriter::initialize(
                    store.clone(),
                    keys[key],
                    Limits::DEFAULT,
                    &alert,
                    || false,
                );
                writers[key] = expect(initialize.await, &store, keys[key], Some(&*model))
                    .await
                    .map_err(|error| error.wrap_err(format!("op {index}")))?;
            }
            Op::Open(key) => {
                writers[key] = open(&store, keys[key], model[key].as_ref())
                    .await
                    .map_err(|error| error.wrap_err(format!("op {index}")))?;
            }
            Op::Write {
                key,
                update,
                faults,
                interrupted,
            } => {
                let Some(writer) = writers[key].take() else {
                    bail!("op {index}: the trace writes with no writer");
                };
                let bytes = match &update {
                    Pending::Idle => Update::CLEAR,
                    Pending::Decided(decision) => Update::decide(decision),
                };
                let applied = faults.iter().any(|fault| matches!(fault, Fault::Lost));
                let expected = faults.len() + usize::from(!interrupted);
                *script.lock() = faults.into();
                let before = attempts.load(Ordering::SeqCst);

                let shutdown = || interrupted && script.lock().is_empty();
                let result = writer.write(bytes, &alert, shutdown).await;
                let made = attempts.load(Ordering::SeqCst) - before;
                ensure!(
                    made == expected,
                    "op {index}: {made} attempts, not {expected}"
                );
                match (result, interrupted) {
                    (Ok(writer), false) => {
                        writers[key] = Some(writer);
                        model[key] = Some(Row::Valid(update));
                    }
                    (Err(Unresolved(_)), true) => {
                        if applied {
                            model[key] = Some(Row::Valid(update));
                        }
                    }
                    (result, _) => bail!("op {index}: the write returned {result:?}"),
                }
            }
            Op::Damage(key, malformed) => {
                let (bytes, error) = malformed.bytes();
                store.inner.write(keys[key], bytes.clone()).await?;
                writers[key] = None;
                model[key] = Some(Row::Damaged(bytes, error));
            }
        }
    }

    for (key, expected) in keys.into_iter().zip(&model) {
        open(&restarted, key, expected.as_ref()).await?;
    }
    Ok(())
}

/// Opens the row at `key` as a new owner, and checks it against `expected`.
/// Returns the writer when the row is valid. A damaged row gives no writer,
/// so the owner cannot admit an event or write the row.
async fn open<S: DecisionStore + Clone + Debug>(
    store: &S,
    key: SegmentKey,
    expected: Option<&Row>,
) -> Result<Option<DecisionWriter<S>>> {
    let result = DecisionWriter::open(store.clone(), key, Limits::DEFAULT).await;
    expect(result, store, key, expected).await
}

/// Checks the `result` of an open of the row at `key` against `expected`.
/// A damaged row must keep its bytes.
async fn expect<S: DecisionStore + Clone + Debug>(
    result: Result<(DecisionWriter<S>, Pending), OpenError<S::Error>>,
    store: &S,
    key: SegmentKey,
    expected: Option<&Row>,
) -> Result<Option<DecisionWriter<S>>> {
    match (result, expected) {
        (Err(OpenError::Missing), None) => Ok(None),
        (Ok((writer, pending)), Some(Row::Valid(expected))) => {
            ensure!(
                pending == *expected,
                "read {pending:?}, expected {expected:?}"
            );
            Ok(Some(writer))
        }
        (Err(OpenError::Decode(error)), Some(Row::Damaged(bytes, expected))) => {
            ensure!(
                error == *expected,
                "rejected with {error:?}, not {expected:?}"
            );
            let row = store.read(key).await?;
            ensure!(
                row == Stored::Value(bytes.clone()),
                "the damaged row changed"
            );
            Ok(None)
        }
        (result, expected) => bail!("open returned {result:?}, expected {expected:?}"),
    }
}

/// A number below `bound`.
fn below(g: &mut Gen, bound: usize) -> usize {
    usize::arbitrary(g) % bound
}
