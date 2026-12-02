//! The lifecycle of the poll thread: the start at the first load, the end
//! after the last handle drops, a Tokio runtime drop while a handle lives, and
//! a failed start.
//!
//! These tests need no broker. Without a broker, a load waits until its
//! caller cancels it.

use super::lifecycle::Lifecycle;
use super::*;
use crate::test_util::ModelProperty;
use color_eyre::eyre::{Result, ensure, eyre};
use futures::poll;
use serde_json::Value;
use std::mem::replace;
use std::sync::mpsc::channel;
use std::sync::{Barrier, LazyLock};
use std::task::Poll;
use std::thread;
use tokio::runtime::{Builder, Runtime};

/// A topic that no broker holds, so each load waits until its caller cancels
/// it.
static TOPIC: LazyLock<Topic> = LazyLock::new(|| Topic::from(test_topic("lifecycle").as_str()));

/// The outcome of one load through the loader under test.
type Loaded = Result<ConsumerRecord<Value>, KafkaLoaderError>;

/// One step of a loader lifecycle. An index selects a live handle, modulo the
/// number of live handles. A step that needs a handle does nothing when none
/// remains.
#[derive(Clone, Copy, Debug)]
enum Step {
    /// Clones a handle.
    Clone(usize),
    /// Drops a handle.
    Drop(usize),
    /// Loads through `callers` handles at once, from handle `from`.
    Load { from: usize, callers: usize },
    /// Aborts one pending load.
    Cancel(usize),
    /// Waits until the poll thread returns the permits of cancelled loads.
    Prune,
    /// Drops the Tokio runtime, then builds another. The drop cancels each
    /// pending load.
    Restart,
}

/// Drives one loader and checks it against the model after each step.
///
/// In the model, the first load with a permit starts the poll thread. Each
/// pending load holds a handle. The thread ends when the last handle and the
/// last pending load drop. Each load waits, and the request queue never
/// refuses it as full. A cancelled load keeps its permit until the poll thread
/// prunes it, and the end returns every permit.
struct Harness {
    runtime: Runtime,
    handles: Vec<KafkaLoader<JsonCodec>>,
    /// The loads that wait. Each one holds a handle.
    pending: Vec<JoinHandle<Loaded>>,
    /// Holds the heartbeat of each poll thread from the creation of its Kafka
    /// consumer until the consumer drops. So it counts the threads that hold a
    /// consumer.
    heartbeats: HeartbeatRegistry,
    /// The permit count. With no permit, each load waits for one, so no load
    /// starts a thread.
    max_permits: usize,
    /// The permits of the loader. It outlives each handle, so the permit check
    /// also runs after the last handle drops.
    semaphore: Arc<Semaphore>,
    /// The permits that the model expects the pending loads to hold.
    live: usize,
    /// The permits of cancelled loads. The poll thread returns each one at a
    /// prune at the latest.
    cancelled: usize,
    /// Whether the model expects the poll thread to have started.
    started: bool,
    /// Whether the model expects the poll thread to have ended.
    ended: bool,
}

impl Arbitrary for Step {
    fn arbitrary(g: &mut Gen) -> Self {
        let index = usize::arbitrary(g);
        let callers = 1 + usize::from(u8::arbitrary(g) % 3);
        match u8::arbitrary(g) % 8 {
            0 | 1 => Self::Clone(index),
            2 => Self::Drop(index),
            3 | 4 => Self::Load {
                from: index,
                callers,
            },
            5 => Self::Cancel(index),
            6 => Self::Prune,
            _ => Self::Restart,
        }
    }
}

impl Harness {
    /// Builds one loader with `max_permits` permits. Without a permit, each
    /// load waits for one. With permits, each load waits for the poll thread.
    fn start(max_permits: usize) -> Result<Self> {
        let config = LoaderConfiguration {
            max_permits,
            // A short seek, so each pass of a busy poll thread ends soon.
            seek_timeout: Duration::from_millis(1),
            ..loader_config()
        };
        // The poll thread prunes cancelled loads on each pass. A prune that
        // waits for a heartbeat interval of this threshold misses the deadline.
        let heartbeats = HeartbeatRegistry::new("test".to_owned(), Duration::from_hours(1));
        let loader = KafkaLoader::<JsonCodec>::new(config, &heartbeats)?;
        Ok(Self {
            runtime: runtime()?,
            semaphore: loader.semaphore.clone(),
            handles: vec![loader],
            pending: Vec::new(),
            heartbeats,
            max_permits,
            live: 0,
            cancelled: 0,
            started: false,
            ended: false,
        })
    }

    /// Applies one step. Returns whether the loader agrees with the model.
    fn apply(&mut self, step: Step) -> Result<bool> {
        let agrees = self.step(step)?;
        Ok(agrees && self.agrees())
    }

    /// Applies one step. Returns whether the outcomes of the step agree with
    /// the model.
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
                let pruned = eventually(|| self.semaphore.available_permits() == returned);
                self.cancelled = 0;
                Ok(pruned)
            }
            _ if live == 0 => Ok(true),
            Step::Clone(index) => {
                let handle = self.handles[index % live].clone();
                self.handles.push(handle);
                Ok(true)
            }
            Step::Drop(index) => {
                self.handles.swap_remove(index % live);
                Ok(self.end_without_senders())
            }
            Step::Load { from, callers } => self.load(from % live, callers),
        }
    }

    /// Starts `callers` loads at once, each on its own thread, and polls each
    /// one until it waits. Each load waits, and the runtime keeps it.
    fn load(&mut self, from: usize, callers: usize) -> Result<bool> {
        let live = self.handles.len();
        let loads = (from..from + callers).map(|index| {
            let handle = self.handles[index % live].clone();
            Box::pin(async move { handle.load_message(*TOPIC, 0, 0).await })
        });
        let polled = poll_at_once(&self.runtime, loads.collect())?;

        let mut waited = true;
        for (load, first) in polled {
            waited &= first.is_pending();
            self.pending.push(self.runtime.spawn(load));
        }
        if self.max_permits > 0 {
            self.live += callers;
            self.started = true;
        }
        Ok(waited)
    }

    /// Aborts one pending load. Returns whether the abort cancelled it.
    fn cancel(&mut self, index: usize) -> Result<bool> {
        if self.pending.is_empty() {
            return Ok(true);
        }
        let load = self.pending.swap_remove(index % self.pending.len());
        load.abort();
        let cancelled = within(&self.runtime, "a cancelled load", load)?
            .is_err_and(|error| error.is_cancelled());
        if self.max_permits > 0 {
            self.live -= 1;
            self.cancelled += 1;
        }
        Ok(cancelled && self.end_without_senders())
    }

    /// Returns whether the loader agrees with the model between steps: at
    /// most one poll thread holds a consumer, the expected number of threads
    /// runs, the pending loads hold their permits, a cancelled load holds its
    /// permit at most until a prune, and each pending load still waits.
    fn agrees(&self) -> bool {
        let available = self.semaphore.available_permits();
        let permits = available + self.live <= self.max_permits
            && available + self.live + self.cancelled >= self.max_permits;
        let threads = usize::from(self.started && !self.ended);
        self.heartbeats.active_count() <= 1
            && eventually(|| self.heartbeats.active_count() == threads)
            && permits
            && !self.pending.iter().any(JoinHandle::is_finished)
    }

    /// Ends the model when no handle and no pending load remains, because then
    /// no sender of the request queue remains. Returns whether the poll thread
    /// ends and returns every permit.
    fn end_without_senders(&mut self) -> bool {
        if self.ended || !self.handles.is_empty() || !self.pending.is_empty() {
            return true;
        }
        self.ended = true;
        self.live = 0;
        self.cancelled = 0;
        eventually(|| self.heartbeats.active_count() == 0)
            && eventually(|| self.semaphore.available_permits() == self.max_permits)
    }

    /// Drops every handle, then the runtime with each pending load. Returns
    /// whether the poll thread ends and the loader agrees with the model.
    fn finish(mut self) -> Result<bool> {
        self.handles.clear();
        let ended = self.step(Step::Restart)?;
        let agrees = ended && self.ended && self.agrees();
        drop_runtime(self.runtime)?;
        Ok(agrees)
    }
}

/// Polls each load once on its own thread. The threads start together, so
/// the loads race. Returns each load with the outcome of its first poll.
fn poll_at_once<F>(runtime: &Runtime, loads: Vec<F>) -> Result<Vec<(F, Poll<F::Output>)>>
where
    F: Future + Send + Unpin,
    F::Output: Send,
{
    let start = Barrier::new(loads.len());
    thread::scope(|scope| {
        let threads: Vec<_> = loads
            .into_iter()
            .map(|mut load| {
                let start = &start;
                scope.spawn(move || {
                    start.wait();
                    let first = runtime.block_on(async { poll!(&mut load) });
                    (load, first)
                })
            })
            .collect();
        threads
            .into_iter()
            .map(|thread| thread.join().map_err(|_| eyre!("a load thread panicked")))
            .collect()
    })
}

/// A multi-thread runtime, the kind that waits for its blocking tasks when it
/// drops.
fn runtime() -> Result<Runtime> {
    Ok(Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()?)
}

/// Runs `future` on `runtime`. Fails when `future` does not complete by
/// [`DEADLINE`]. The error names `what`.
fn within<F: Future>(runtime: &Runtime, what: &str, future: F) -> Result<F::Output> {
    runtime
        .block_on(async { timeout(DEADLINE, future).await })
        .map_err(|_| eyre!("{what} hung"))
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

/// Builds a loader with one permit whose poll thread fails to create its
/// Kafka consumer. librdkafka accepts each setting, but its consumer requires
/// `fetch.max.bytes` >= `message.max.bytes`.
fn failing_loader(heartbeats: &HeartbeatRegistry) -> KafkaLoader<JsonCodec> {
    let config = LoaderConfiguration {
        max_permits: 1,
        ..loader_config()
    };
    let mut client = client_config(&config, "failed-start");
    client.set("fetch.max.bytes", "1000");
    KafkaLoader {
        semaphore: Arc::new(Semaphore::new(config.max_permits)),
        cache: Arc::new(Cache::new(config.cache_size)),
        message_spans: config.message_spans,
        lifecycle: Arc::new(Mutex::new(Lifecycle::new(
            client,
            config,
            heartbeats.clone(),
        ))),
    }
}

/// Loads, concurrent loads, cancellations, prunes, clones, the drop of the
/// last clone, and runtime drops, in any order, agree with the model. No poll
/// thread exists before the first load that misses the cache, and at most one
/// ever holds a consumer. The request queue never refuses a load as full. No
/// runtime drop hangs. The poll thread ends after the last handle drops, and
/// every permit returns. This holds with a permit for each load and with no
/// permit.
#[test]
fn every_lifecycle_ends_the_poll_thread() {
    fn property((starved, steps): (bool, Vec<Step>)) -> Result<bool> {
        // Each step loads at most 3 times, so no load waits for a permit
        // unless the loader is starved.
        let max_permits = if starved { 0 } else { 3 * steps.len() + 1 };
        let mut harness = Harness::start(max_permits)?;
        for step in steps {
            if !harness.apply(step)? {
                return Ok(false);
            }
        }
        harness.finish()
    }
    QuickCheck::new().quickcheck(ModelProperty(property));
}

/// A load that the poll thread admitted returns its permit within one pass
/// after its cancel. The poll thread does not wait for a heartbeat interval
/// before the prune.
///
/// The queue is FIFO. So when the cancelled second load returns its permit,
/// the thread has admitted the first load, and only a prune can drop it.
#[test]
fn a_cancelled_load_returns_its_permit_at_the_next_pass() -> Result<()> {
    let mut harness = Harness::start(2)?;
    let load = Step::Load {
        from: 0,
        callers: 1,
    };
    ensure!(harness.apply(load)?, "the first load did not wait");
    ensure!(harness.apply(load)?, "the second load did not wait");
    ensure!(harness.apply(Step::Cancel(1))?, "the second cancel failed");
    ensure!(
        harness.apply(Step::Prune)?,
        "the thread did not take the second load"
    );
    ensure!(harness.apply(Step::Cancel(0))?, "the first cancel failed");
    ensure!(harness.apply(Step::Prune)?, "the permit did not return");
    ensure!(harness.finish()?, "the poll thread did not end");
    Ok(())
}

/// The defect that this module guards: a runtime drops while a clone and a
/// load live. The drop must not wait for the poll thread, and it must not wake
/// the thread into a stopped timer driver. The thread then ends after the last
/// handle drops.
#[test]
fn runtime_drop_with_a_live_loader_neither_hangs_nor_panics() -> Result<()> {
    let mut harness = Harness::start(1)?;
    let load = Step::Load {
        from: 0,
        callers: 1,
    };
    ensure!(harness.apply(load)?, "the load did not wait");
    ensure!(
        harness.apply(Step::Restart)?,
        "the runtime drop ended the loader"
    );
    ensure!(harness.finish()?, "the poll thread did not end");
    Ok(())
}

/// A poll thread that fails to create its consumer fails each load that it
/// receives with a transient error, and then ends. The next load starts a new
/// thread. So a load that follows a load that the ended thread dropped fails
/// with the creation error. Each failure returns its permit, and no thread
/// holds a consumer.
#[test]
fn a_failed_start_lets_the_next_load_start_again() {
    fn property(loads: u8) -> Result<bool> {
        let heartbeats = HeartbeatRegistry::test();
        let loader = failing_loader(&heartbeats);
        let runtime = runtime()?;
        let mut previous_closed = false;
        for index in 0..2 + usize::from(loads % 8) {
            let outcome = within(&runtime, "a load", loader.load_message(*TOPIC, 0, 0))?;
            let closed = matches!(outcome, Err(KafkaLoaderError::Closed));
            let restarted = matches!(outcome, Err(KafkaLoaderError::ConsumerCreation(_)));
            let transient = outcome
                .as_ref()
                .is_err_and(|error| error.classify_error() == ErrorCategory::Transient);
            if !(transient && (restarted || (closed && index > 0 && !previous_closed))) {
                return Ok(false);
            }
            if !eventually(|| loader.semaphore.available_permits() == 1) {
                return Ok(false);
            }
            previous_closed = closed;
        }
        Ok(heartbeats.active_count() == 0)
    }
    QuickCheck::new().quickcheck(property as fn(u8) -> Result<bool>);
}
