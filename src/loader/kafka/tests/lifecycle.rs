//! The lifecycle of the poll thread. These tests need no broker: without one,
//! a load waits until its caller cancels it.

use super::worker::request_wait;
use super::*;
use crate::test_util::ModelProperty;
use color_eyre::eyre::{Result, ensure, eyre};
use futures::poll;
use quickcheck_macros::quickcheck;
use serde_json::Value;
use std::mem::replace;
use std::pin::pin;
use std::sync::LazyLock;
use std::sync::mpsc::channel;
use std::thread;
use tokio::runtime::{Builder, Runtime};

/// Bounds each wait. A wait that reaches it is a hang, not a slow pass.
const DEADLINE: Duration = Duration::from_secs(30);

/// A topic that no broker holds.
static TOPIC: LazyLock<Topic> = LazyLock::new(|| Topic::from(test_topic("lifecycle").as_str()));

/// One step of a loader lifecycle. An index selects a live handle or a pending
/// load, modulo their count. A step without a target does nothing.
#[derive(Clone, Copy, Debug)]
enum Step {
    Clone(usize),
    Drop(usize),
    /// Loads through 1 to 3 handles at once, from the indexed handle.
    Load(usize, usize),
    /// Aborts one pending load.
    Cancel(usize),
    /// Waits until the poll thread returns the permits of cancelled loads.
    Prune,
    /// Drops the Tokio runtime, which cancels each pending load, and builds
    /// another.
    Restart,
}

/// Drives one loader and checks it against the model after each step.
///
/// In the model, the first load with a permit starts the poll thread. Each
/// pending load holds a handle, and the thread ends when the last handle and
/// the last pending load drop. A cancelled load keeps its permit until the
/// next prune, and the end returns every permit.
struct Harness {
    runtime: Runtime,
    handles: Vec<TestLoader>,
    pending: Vec<JoinHandle<Result<ConsumerRecord<Value>, KafkaLoaderError>>>,
    /// Holds the heartbeat of each poll thread while it holds a consumer.
    heartbeats: HeartbeatRegistry,
    max_permits: usize,
    semaphore: Arc<Semaphore>,
    /// The permits that the pending loads hold.
    live: usize,
    /// The permits that cancelled loads can hold until the next prune.
    cancelled: usize,
    /// Whether the model expects a poll thread with a consumer.
    running: bool,
}

impl Arbitrary for Step {
    fn arbitrary(g: &mut Gen) -> Self {
        let index = usize::arbitrary(g);
        let callers = 1 + usize::from(u8::arbitrary(g) % 3);
        match u8::arbitrary(g) % 8 {
            0 | 1 => Self::Clone(index),
            2 => Self::Drop(index),
            3 | 4 => Self::Load(index, callers),
            5 => Self::Cancel(index),
            6 => Self::Prune,
            _ => Self::Restart,
        }
    }
}

impl Harness {
    /// Builds a loader whose configuration asks for `max_permits` permits.
    fn start(max_permits: usize) -> Result<Self> {
        let config = LoaderConfiguration {
            max_permits,
            // A short seek, so each pass of a busy poll thread ends soon.
            seek_timeout: Duration::from_millis(1),
            ..loader_config()?
        };
        // A prune that waits for a heartbeat interval misses the deadline.
        let heartbeats = HeartbeatRegistry::new("test".to_owned(), Duration::from_hours(1));
        let loader = test_loader(config, &heartbeats)?;
        Ok(Self {
            runtime: runtime()?,
            semaphore: loader.semaphore.clone(),
            handles: vec![loader],
            pending: Vec::new(),
            heartbeats,
            max_permits: max_permits.min(MAX_PERMITS),
            live: 0,
            cancelled: 0,
            running: false,
        })
    }

    /// Applies one step. Returns whether its outcomes agree with the model.
    fn step(&mut self, step: Step) -> Result<bool> {
        let live = self.handles.len();
        match step {
            Step::Restart => {
                let previous = replace(&mut self.runtime, runtime()?);
                drop_runtime(previous)?;
                self.pending.clear();
                self.cancelled += self.live;
                self.live = 0;
                Ok(self.end_without_senders())
            }
            Step::Cancel(index) => self.cancel(index),
            Step::Prune => {
                let returned = self.max_permits - self.live;
                self.cancelled = 0;
                Ok(eventually(|| {
                    self.semaphore.available_permits() == returned
                }))
            }
            _ if live == 0 => Ok(true),
            Step::Clone(index) => {
                self.handles.push(self.handles[index % live].clone());
                Ok(true)
            }
            Step::Drop(index) => {
                self.handles.swap_remove(index % live);
                Ok(self.end_without_senders())
            }
            Step::Load(from, callers) => self.load(from % live, callers),
        }
    }

    /// Starts `callers` loads in their own tasks, so the loads race. Returns
    /// whether each load waits after its first poll.
    fn load(&mut self, from: usize, callers: usize) -> Result<bool> {
        let live = self.handles.len();
        let mut first_polls = Vec::with_capacity(callers);
        for index in from..from + callers {
            let handle = self.handles[index % live].clone();
            let (waits, first_poll) = oneshot::channel();
            self.pending.push(self.runtime.spawn(async move {
                let mut load = pin!(handle.load_message(*TOPIC, 0, 0));
                let _ = waits.send(poll!(&mut load).is_pending());
                load.await
            }));
            first_polls.push(first_poll);
        }
        if self.max_permits > 0 {
            self.live += callers;
            self.running = true;
        }
        let waited = within(&self.runtime, join_all(first_polls))?;
        Ok(waited.into_iter().all(|waits| matches!(waits, Ok(true))))
    }

    /// Aborts one pending load. Returns whether the abort cancelled it.
    fn cancel(&mut self, index: usize) -> Result<bool> {
        if self.pending.is_empty() {
            return Ok(true);
        }
        let load = self.pending.swap_remove(index % self.pending.len());
        load.abort();
        let cancelled = within(&self.runtime, load)?.is_err_and(|error| error.is_cancelled());
        if self.max_permits > 0 {
            self.live -= 1;
            self.cancelled += 1;
        }
        Ok(cancelled && self.end_without_senders())
    }

    /// Returns whether the loader agrees with the model between steps: at
    /// most one poll thread holds a consumer, the pending loads hold their
    /// permits, and each pending load waits.
    fn agrees(&self) -> bool {
        let available = self.semaphore.available_permits();
        let threads = usize::from(self.running);
        self.heartbeats.active_count() <= 1
            && eventually(|| self.heartbeats.active_count() == threads)
            && available + self.live <= self.max_permits
            && available + self.live + self.cancelled >= self.max_permits
            && !self.pending.iter().any(JoinHandle::is_finished)
    }

    /// Ends the model when no handle and no pending load remains, because then
    /// no sender of the queue remains. Returns whether the poll thread ends and
    /// returns every permit.
    fn end_without_senders(&mut self) -> bool {
        if !self.handles.is_empty() || !self.pending.is_empty() {
            return true;
        }
        (self.running, self.live, self.cancelled) = (false, 0, 0);
        eventually(|| self.heartbeats.active_count() == 0)
            && eventually(|| self.semaphore.available_permits() == self.max_permits)
    }
}

/// Spins until `condition` holds. Returns `false` when it does not hold by
/// [`DEADLINE`].
fn eventually(condition: impl Fn() -> bool) -> bool {
    let deadline = Instant::now() + DEADLINE;
    while !condition() {
        if Instant::now() >= deadline {
            return false;
        }
        thread::yield_now();
    }
    true
}

/// A multi-thread runtime, the kind that waits for its blocking tasks when it
/// drops.
fn runtime() -> Result<Runtime> {
    Ok(Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()?)
}

/// Runs `future` on `runtime`. Fails when it does not complete by [`DEADLINE`].
fn within<F: Future>(runtime: &Runtime, future: F) -> Result<F::Output> {
    runtime
        .block_on(async { timeout(DEADLINE, future).await })
        .map_err(|_| eyre!("a load hung"))
}

/// Drops `runtime` on a helper thread. Fails when the drop does not end by
/// [`DEADLINE`].
fn drop_runtime(runtime: Runtime) -> Result<()> {
    let (dropped, done) = channel();
    thread::spawn(move || {
        drop(runtime);
        dropped.send(())
    });
    done.recv_timeout(DEADLINE)
        .map_err(|_| eyre!("the runtime drop hung"))
}

/// Loads, concurrent loads, cancellations, prunes, clones, handle drops, and
/// runtime drops, in any order, agree with the model. No runtime drop hangs.
/// This holds with no permit, with a permit for each load, and with a
/// configuration that asks for more permits than [`MAX_PERMITS`].
#[test]
fn every_lifecycle_ends_the_poll_thread() {
    fn property((permits, steps): (u8, Vec<Step>)) -> Result<bool> {
        // Each step loads at most 3 times, so no load waits for a permit
        // unless the loader has none.
        let max_permits = [0, 3 * steps.len() + 1, usize::MAX][usize::from(permits % 3)];
        let mut harness = Harness::start(max_permits)?;
        for step in steps {
            if !(harness.step(step)? && harness.agrees()) {
                return Ok(false);
            }
        }
        harness.handles.clear();
        let ended = harness.step(Step::Restart)? && harness.agrees();
        drop_runtime(harness.runtime)?;
        Ok(ended)
    }
    QuickCheck::new().quickcheck(ModelProperty(property));
}

/// A poll thread that fails to create its consumer fails each load that it
/// receives with a transient error, and then ends. The next load starts a new
/// thread, so no two loads in a row fail as `Closed`. Each failure returns its
/// permit, and no thread holds a consumer.
#[test]
fn a_failed_start_lets_the_next_load_start_again() -> Result<()> {
    let heartbeats = HeartbeatRegistry::test();
    let config = LoaderConfiguration {
        max_permits: 1,
        ..loader_config()?
    };
    let loader = test_loader(config, &heartbeats)?;
    // A consumer requires `fetch.max.bytes` >= `message.max.bytes`.
    let mut lifecycle = loader.backstop.lifecycle.lock();
    lifecycle.client.set("fetch.max.bytes", "1000");
    drop(lifecycle);

    let runtime = runtime()?;
    let mut previous_closed = true;
    for _ in 0..8_u8 {
        let outcome = within(&runtime, loader.load_message(*TOPIC, 0, 0))?;
        let closed = matches!(outcome, Err(KafkaLoaderError::Closed));
        let restarted = matches!(outcome, Err(KafkaLoaderError::ConsumerCreation(_)));
        ensure!(restarted || closed && !previous_closed, "no thread started");
        ensure!(outcome.is_err_and(|error| error.classify_error() == ErrorCategory::Transient));
        ensure!(eventually(|| loader.semaphore.available_permits() == 1));
        previous_closed = closed;
    }
    ensure!(heartbeats.active_count() == 0, "a thread holds a consumer");
    Ok(())
}

/// An idle poll loop waits less than the stall threshold for a request, so its
/// heartbeat never stalls. A busy loop does not wait.
#[quickcheck]
fn an_idle_poll_loop_beats_before_a_stall(threshold_millis: u32, busy: bool) -> bool {
    let threshold = Duration::from_millis(u64::from(threshold_millis) + 1);
    let mut active = ActiveRequests::<()>::default();
    if busy {
        active.insert(
            (*TOPIC, 0_i32),
            PartitionState {
                offsets: BTreeMap::new(),
                pending_seek: None,
            },
        );
    }
    let wait = request_wait(&active, &Heartbeat::new("kafka loader", threshold));
    wait.is_zero() == busy && wait < threshold
}
