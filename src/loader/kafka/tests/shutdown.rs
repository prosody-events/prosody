//! The lifecycle of the poll thread: the start at the first load, a shutdown
//! through any clone, the end after the last clone drops, a Tokio runtime drop
//! while a clone lives, and the loads that wait for the end or stay queued.
//!
//! The loader needs no broker to start, wait, and stop, so these tests need no
//! Kafka. Without a broker, a load waits until the poll thread ends.

use super::worker::poll_loop;
use super::*;
use crate::test_util::ModelProperty;
use color_eyre::eyre::{Result, ensure, eyre};
use futures::FutureExt;
use futures::poll;
use serde_json::Value;
use std::mem::replace;
use std::sync::mpsc::{channel, sync_channel};
use std::sync::{Barrier, LazyLock};
use std::task::Poll;
use std::thread;
use tokio::runtime::{Builder, Runtime};
use tokio::sync::oneshot::error::TryRecvError;

/// Bounds each wait. A wait that reaches it is a hang, not a slow pass.
const DEADLINE: Duration = Duration::from_secs(30);

/// A topic that no broker holds, so each load waits until the poll thread
/// ends.
static TOPIC: LazyLock<Topic> = LazyLock::new(|| Topic::from(test_topic("shutdown").as_str()));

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
    /// Shuts down through `callers` handles at once, from handle `from`. Each
    /// shutdown returns only after the poll thread ends.
    Shutdown { from: usize, callers: usize },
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
/// In the model, the first load with a permit starts the poll thread. The
/// thread ends after a shutdown. It also ends when the last handle and the last
/// pending load drop. Each load before the end waits, and the request queue
/// never refuses it as full. The end fails each pending load and each later
/// load with [`KafkaLoaderError::LoaderShutdown`]. A cancelled load keeps its
/// permit until the poll thread prunes it, and the end returns every permit.
struct Harness {
    runtime: Runtime,
    handles: Vec<KafkaLoader<JsonCodec>>,
    /// The loads that wait for the end. Each one holds a handle.
    pending: Vec<JoinHandle<Loaded>>,
    /// Holds the heartbeat of each poll thread while the thread runs, so it
    /// counts the threads that run.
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
    /// Completes when the poll thread ends. It holds no command sender, so it
    /// never keeps the thread alive. `None` until the thread starts.
    thread_end: Option<Shared<oneshot::Receiver<()>>>,
    /// Whether the model expects the poll thread to have started.
    started: bool,
    /// Whether the model expects the poll thread to have ended.
    ended: bool,
}

impl Arbitrary for Step {
    fn arbitrary(g: &mut Gen) -> Self {
        let index = usize::arbitrary(g);
        let callers = 1 + usize::from(u8::arbitrary(g) % 3);
        match u8::arbitrary(g) % 9 {
            0 | 1 => Self::Clone(index),
            2 => Self::Drop(index),
            3 => Self::Shutdown {
                from: index,
                callers,
            },
            4 | 5 => Self::Load {
                from: index,
                callers,
            },
            6 => Self::Cancel(index),
            7 => Self::Prune,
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
            thread_end: None,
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
                self.end_without_senders()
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
                self.end_without_senders()
            }
            Step::Shutdown { from, callers } => {
                let from = from % live;
                let calls = (from..from + callers).map(|index| {
                    let shutdown = self.handles[index % live].shutdown();
                    let end = self.thread_end.clone();
                    async move {
                        shutdown.await;
                        end.is_none_or(|end| end.now_or_never().is_some())
                    }
                });
                let each_waited = within(&self.runtime, "a shutdown", join_all(calls))?;
                Ok(each_waited.into_iter().all(|waited| waited)
                    && self.handles[from].has_stopped()
                    && self.end()?)
            }
            Step::Load { from, callers } => self.load(from % live, callers),
        }
    }

    /// Starts `callers` loads at once, each on its own thread, and polls each
    /// one until it waits. Before the end, each load waits and the runtime
    /// keeps it. After the end, each load fails at once.
    fn load(&mut self, from: usize, callers: usize) -> Result<bool> {
        let live = self.handles.len();
        let loads = (from..from + callers).map(|index| {
            let handle = self.handles[index % live].clone();
            Box::pin(async move { handle.load_message(*TOPIC, 0, 0).await })
        });
        let polled = poll_at_once(&self.runtime, loads.collect())?;

        if self.ended {
            return Ok(polled
                .iter()
                .all(|(_, first)| matches!(first, Poll::Ready(loaded) if refused(loaded))));
        }

        let mut waited = true;
        for (load, first) in polled {
            waited &= first.is_pending();
            self.pending.push(self.runtime.spawn(load));
        }
        if self.max_permits > 0 {
            self.live += callers;
            if !self.started {
                self.started = true;
                self.thread_end = self.handles[from].thread_end();
            }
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
        Ok(cancelled && self.end_without_senders()?)
    }

    /// Returns whether the loader agrees with the model between steps: the
    /// expected number of poll threads runs, the pending loads hold their
    /// permits, a cancelled load holds its permit at most until a prune, and
    /// before the end the thread and each pending load still wait.
    fn agrees(&self) -> bool {
        let available = self.semaphore.available_permits();
        let permits = available + self.live <= self.max_permits
            && available + self.live + self.cancelled >= self.max_permits;
        let threads = usize::from(self.started && !self.ended);
        let waits = self.ended
            || (self
                .thread_end
                .as_ref()
                .is_none_or(|end| end.clone().now_or_never().is_none())
                && !self.pending.iter().any(JoinHandle::is_finished));
        self.heartbeats.active_count() == threads && permits && waits
    }

    /// Ends the model when no handle and no pending load remains, because then
    /// no command sender keeps the poll thread alive. Returns whether the
    /// loader agrees.
    fn end_without_senders(&mut self) -> Result<bool> {
        if self.ended || !self.handles.is_empty() || !self.pending.is_empty() {
            return Ok(true);
        }
        self.end()
    }

    /// Marks the end in the model and waits for the poll thread to end, if it
    /// started. Returns whether the thread ended cleanly and each pending load
    /// failed with [`KafkaLoaderError::LoaderShutdown`].
    fn end(&mut self) -> Result<bool> {
        self.ended = true;
        let clean = match self.thread_end.clone() {
            Some(end) => within(&self.runtime, "the poll thread end", end)?.is_ok(),
            None => true,
        };
        let mut refused_all = true;
        for load in self.pending.drain(..) {
            let loaded = within(&self.runtime, "a pending load", load)??;
            refused_all &= refused(&loaded);
        }
        self.live = 0;
        self.cancelled = 0;
        Ok(clean && refused_all)
    }

    /// Ends the loader through a live handle. Without one, a runtime drop
    /// cancels the pending loads and so ends it. Then drops the runtime.
    /// Returns whether the loader agrees with the model.
    fn finish(mut self) -> Result<bool> {
        let ended = if let Some(handle) = self.handles.first() {
            within(&self.runtime, "the final shutdown", handle.shutdown())?;
            self.end()?
        } else {
            self.step(Step::Restart)?
        };
        let agrees = ended && self.agrees();
        self.handles.clear();
        drop_runtime(self.runtime)?;
        Ok(agrees)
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

/// Whether `loaded` is the failure of a load after the end.
fn refused(loaded: &Loaded) -> bool {
    matches!(loaded, Err(KafkaLoaderError::LoaderShutdown))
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

/// Loads, concurrent loads, cancellations, prunes, shutdowns through any
/// clone, concurrent shutdowns, the drop of the last clone, and runtime drops,
/// in any order, agree with the model. No poll thread exists before the first
/// load that misses the cache, and at most one ever runs. The request queue
/// never refuses a load as full. No runtime drop or shutdown hangs, and the
/// poll thread always ends cleanly. After a shutdown, no thread runs, each
/// load fails, and every permit returns. This holds with a permit for each
/// load and with no permit.
#[test]
fn every_lifecycle_ends_the_poll_thread_cleanly() {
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

/// A cancelled load returns its permit within one poll pass. The poll thread
/// does not wait for a heartbeat interval before the prune.
#[test]
fn a_cancelled_load_returns_its_permit_at_the_next_pass() -> Result<()> {
    let mut harness = Harness::start(1)?;
    let load = Step::Load {
        from: 0,
        callers: 1,
    };
    ensure!(harness.apply(load)?, "the load did not wait");
    ensure!(harness.apply(Step::Cancel(0))?, "the cancel failed");
    ensure!(harness.apply(Step::Prune)?, "the permit did not return");
    ensure!(harness.finish()?, "the poll thread did not end cleanly");
    Ok(())
}

/// The defect that this module guards: a runtime drops while a clone and a
/// load live. The drop must not wait for the poll thread, and it must not wake
/// the thread into a stopped timer driver. The thread then stops cleanly on
/// request.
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
    ensure!(harness.finish()?, "the poll thread did not end cleanly");
    Ok(())
}

/// A stop ends the poll loop before it serves a queued load, also when the
/// queue is full. The loop assigns no partition. Each queued load fails when
/// the queue drops, and its permit returns.
#[test]
fn a_stop_serves_no_queued_load() {
    fn property(loads: Vec<(u8, u8)>) -> Result<bool> {
        let config = LoaderConfiguration {
            max_permits: loads.len(),
            ..loader_config()
        };
        let consumer: BaseConsumer<LogContext> =
            client_config(&config, "stop").create_with_context(LogContext)?;
        let heartbeat = Heartbeat::new("kafka loader", DEADLINE);
        let semaphore = Arc::new(Semaphore::new(loads.len()));
        let (requests, queue) = sync_channel(loads.len());
        let mut responses = Vec::with_capacity(loads.len());
        for (partition, offset) in loads {
            let (tx, rx) = oneshot::channel();
            let permit = semaphore.clone().try_acquire_owned()?;
            requests.try_send(Request {
                topic: *TOPIC,
                partition: i32::from(partition % 3),
                offset: i64::from(offset),
                waiter: Waiter { tx, permit },
            })?;
            responses.push(rx);
        }
        let requests = Arc::new(requests);
        let sender = Arc::downgrade(&requests);
        drop(requests);

        poll_loop::<JsonCodec>(&queue, &sender, &consumer, &config, &heartbeat);
        let unassigned = consumer.assignment()?.count() == 0;
        drop(queue);

        let failed = responses
            .iter_mut()
            .all(|response| matches!(response.try_recv(), Err(TryRecvError::Closed)));
        Ok(unassigned && failed && semaphore.available_permits() == responses.len())
    }
    QuickCheck::new().quickcheck(ModelProperty(property));
}
