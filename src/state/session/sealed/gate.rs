//! The session gate and the permits that serialize session operations.

use opentelemetry::global::meter;
use opentelemetry::metrics::Counter;
use std::ops::{Deref, DerefMut};
use std::sync::LazyLock;
use std::time::Duration;
use tokio::sync::{Mutex as TokioMutex, MutexGuard};
use tokio::time::timeout;

/// How long a close of the state waits between rate-limited warnings while a
/// still-running session op holds the gate.
const GATE_WARN_INTERVAL: Duration = Duration::from_secs(10);

/// Counts each wait for the session gate at a close of the state, at the
/// attempt stage or at settle, that lasts past a warn interval. It adds one per tick (see
/// [`SessionGate::acquire`]).
static SETTLE_GATE_WAITS: LazyLock<Counter<u64>> = LazyLock::new(|| {
    meter("prosody")
        .u64_counter("prosody.state.settle_gate_waits")
        .with_description(
            "Waits for the session gate at a close of the state that last past a warn interval",
        )
        .with_unit("{wait}")
        .build()
});

/// The per-event **session operation gate** — the in-handler leg of KV4 (a
/// read-back fill can never overwrite a newer write-through; the invariant
/// lives on [`Cached`](crate::state::cached::Cached)'s module doc).
///
/// One gate per event session. Every collection-handle operation acquires it
/// for its **whole body**. A `get` holds it from the overlay check to the
/// publish of the fill. `commit()` holds it across the batch flush, the
/// stage, the promote, and the drain.
///
/// `set`, `remove`, and `clear` hold it across their entry and metadata
/// updates. So `join!`-ed ops run in *some*
/// serial order. That order prevents two lost updates: a concurrent `set`
/// inside `commit()`'s stage-to-drain window, and concurrent member
/// writes that update the same map or set keyset.
///
/// **A stream acquires the gate at init and once per chunk**, each permit
/// dropped before the next; every other public op acquires it once for its
/// whole body. Nothing beneath a public wrapper re-acquires while holding —
/// a tokio `Mutex` is not reentrant, so an internal re-acquire is a
/// deadlock the KV4 pins would surface as a hang.
///
/// **Streams hold the gate only per chunk (`StreamYieldFree`).** A
/// point-get stream covers a sub-threshold deque window, or a `Tracked` map
/// or set keyset within its bound. It takes the gate for its init
/// metadata read (the map or set keyset cell, or the deque window cell)
/// and releases it. It then fetches the listed entries in gate-scoped
/// chunks: one permit per chunk, and ONE batch read each. Only the init
/// metadata read stays a point read. One permit covers a chunk's fetch,
/// decode, and resolve. The chunk future's scope drops that permit
/// before any of the chunk's items reach user code. The permit is
/// therefore **never held across a yield to user code, for items and
/// errors alike**.
///
/// A *scan-path* stream takes the gate only for its init metadata read, and
/// is per-item live thereafter. Its per-item resolution is a pure **read**:
/// a scan never writes a resolution back durably, because admission owns
/// residue resolution. A concurrent mid-stream `commit()` on a scanned
/// cell is therefore never clobbered.
///
/// A mutator that runs beside a live stream waits at most one chunk fetch and
/// resolve. It never waits for the whole stream. A close queues FIFO the same
/// way.
///
/// **The gate orders the close of the state.** `close_gate` takes the gate,
/// then closes the state in the attempt gate's lifecycle. The attempt stage at
/// the end of a successful attempt holds the permit across the stage.
///
/// Settle closes the state again. It holds the permit across the promote, the
/// dedup record, and the source commit. After the close, a middleware handle
/// fails [`StateAccessError::SessionClosed`] on a write. The batch
/// `Lifecycle` says what every other handle may do. The check runs after the op acquires
/// the gate. So an op that waited for the close fails and does not change a
/// session that the stage already read.
///
/// A middleware handle still reads. A read between the attempt stage and settle projects
/// the committed value of each staged cell. A read after settle observes the
/// settled state, as the apply hooks require.
///
/// **The one forbidden pattern** is futurelock. Never hold a session-op future
/// without polling it while you issue more session ops. Drop it instead.
/// Dropping a session-op future is always safe. A dropped waiter leaves the
/// FIFO queue, and a dropped guard releases the gate. The cancel-safety test
/// checks this.
///
/// A live future that holds the gate and is not polled blocks every later op,
/// including the attempt stage and settlement. Each of them warns after
/// [`GATE_WARN_INTERVAL`]. None of them proceeds without the gate, because a
/// stage around a running op would snapshot a half-applied session.
///
/// A second shape is **detaching** a session clone, handle, or scan stream
/// into a task that outlives its scope. A detached clone fails where it takes
/// effect, per the attempt gate's lifecycle. A stream checks at each
/// emission, so no buffered item crosses the end of its scope. The lifecycle
/// is the backstop, not a license to detach.
///
/// Perf posture: uncontended for any handler that does not `join!` its
/// session ops — one uncontended tokio `Mutex` lock per op; the gate
/// adds no other RAM structure.
pub struct SessionGate {
    inner: TokioMutex<()>,
}

impl SessionGate {
    /// A fresh gate for one event session.
    pub(crate) fn new() -> Self {
        Self {
            inner: TokioMutex::new(()),
        }
    }

    /// Acquires the gate for one operation.
    pub(crate) async fn lock(&self) -> OpPermit<'_> {
        OpPermit {
            _guard: self.inner.lock().await,
        }
    }

    /// Acquires the gate for a close of the state, and returns the held
    /// permit. The attempt stage holds it across the stage. The settle
    /// boundary holds it until just before the apply hooks fire.
    ///
    /// Creates one lock future and polls it again after each
    /// [`GATE_WARN_INTERVAL`]. `warn_tick` receives the seconds waited, and the
    /// caller adds the event and key. A new `lock()` call per tick would lose
    /// the FIFO position and could starve the close. The close never proceeds
    /// without the gate, because a stuck gate is easier to diagnose than a
    /// half-applied snapshot.
    pub(crate) async fn acquire(&self, mut warn_tick: impl FnMut(u64)) -> OpPermit<'_> {
        let lock = self.inner.lock();
        tokio::pin!(lock);
        let mut waited = 0u64;
        let guard = loop {
            match timeout(GATE_WARN_INTERVAL, lock.as_mut()).await {
                Ok(guard) => break guard,
                Err(_elapsed) => {
                    waited += GATE_WARN_INTERVAL.as_secs();
                    SETTLE_GATE_WAITS.add(1, &[]);
                    warn_tick(waited);
                }
            }
        };
        OpPermit { _guard: guard }
    }
}

/// A held [`SessionGate`] permit (RAII: dropping it releases the gate).
///
/// Witnesses admission for a session **read**: the owner engine's
/// journal-replay sinks (`stage_cell` and `stage_section_clear`) demand
/// `&OpPermit<'_>`, so "forgot to acquire the gate" and "let the acquire
/// outlive the op" cannot compile. The same type is both the owner
/// engine's read state and the hold [`SessionGate::acquire`] returns, and a
/// mutator's [`MutatePermit`] derefs to it. The read-vs-mutate split
/// encodes write admission, **not** shared-vs-exclusive access: both permits
/// are exclusive holds. A session read is not pure. A point-get miss does
/// durable read-repair and publishes a cache fill. KV4's
/// fill-vs-write-through exclusion assumes that this runs under full mutual
/// exclusion. [`SessionGate`] owns the conventional half of the
/// contract: one acquire per public op, no re-acquire beneath it, same
/// session.
pub struct OpPermit<'a> {
    _guard: MutexGuard<'a, ()>,
}

/// A held gate permit that additionally witnesses a session **mutation**.
///
/// Minted only through [`Self::witness`], from a held read permit once the
/// caller has applied the session's `check_write_admission`. The write engine's
/// `validate_write` and journal `apply`
/// (`crate::state::collection::owner`) demand `&MutatePermit<'_>`, which is
/// the owner engine's write state. A read permit at a write does not
/// compile. A scoped write invocation holds one
/// across its whole body and hands its [`Deref`] target to the
/// journal-replay sinks [`OpPermit`] names at replay.
/// It [`Deref`]s to [`OpPermit`], so a mutator's
/// one permit also witnesses the reads inside its body — the read-under-
/// mutate grade subtyping is one-directional and deliberate: a read is
/// legal under a mutate hold, but the converse (mutate under a read
/// permit) is a type error. Uncontended unless a handler `join!`s its
/// session ops.
pub struct MutatePermit<'a>(OpPermit<'a>);

impl<'a> MutatePermit<'a> {
    /// Wraps a held read permit as a mutation witness. The caller (the
    /// session's `mutate_permit`) has already sequenced the
    /// scope/closed/termination admission checks under this same permit, so
    /// possessing a `MutatePermit` proves the session admitted the
    /// mutation.
    pub(in crate::state) fn witness(permit: OpPermit<'a>) -> Self {
        Self(permit)
    }
}

// The guard lifetime is named explicitly on both impls: `Target` is
// `OpPermit<'a>`, so the elided `'_` (which binds to `&self`) does not
// match — on either impl.
impl<'a> Deref for MutatePermit<'a> {
    type Target = OpPermit<'a>;

    fn deref(&self) -> &OpPermit<'a> {
        &self.0
    }
}

// `WriteEngine::WriteInner` requires `DerefMut`, so keep this impl.
impl<'a> DerefMut for MutatePermit<'a> {
    fn deref_mut(&mut self) -> &mut OpPermit<'a> {
        &mut self.0
    }
}
