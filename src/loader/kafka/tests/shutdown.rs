//! The lifecycle of the poll thread: a shutdown through any clone, the end
//! after the last clone drops, a Tokio runtime drop while a clone lives, and
//! the loads that wait for the end.
//!
//! The loader needs no broker to start, wait, and stop, so these tests need no
//! Kafka. Without a broker, a load waits until the poll thread ends.

use super::*;
use crate::test_util::ModelProperty;
use color_eyre::eyre::{Result, ensure, eyre};
use serde_json::Value;
use std::mem::replace;
use std::sync::LazyLock;
use tokio::runtime::{Builder, Runtime};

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
    /// Shuts down through `callers` handles at once, from handle `from`.
    Shutdown { from: usize, callers: usize },
    /// Loads through a handle.
    Load(usize),
    /// Drops the Tokio runtime, then builds another. The drop cancels each
    /// pending load.
    Restart,
}

/// Drives one loader and checks it against the model after each step.
///
/// In the model, the poll thread ends after a shutdown. It also ends when the
/// last handle and the last pending load drop. Each load before the end waits.
/// The end fails each pending load and each later load with
/// [`KafkaLoaderError::LoaderShutdown`].
struct Harness {
    runtime: Runtime,
    handles: Vec<KafkaLoader<JsonCodec>>,
    /// The loads that wait for the end. Each one holds a handle.
    pending: Vec<JoinHandle<Loaded>>,
    /// Completes when the poll thread ends. It holds no command sender, so it
    /// never keeps the thread alive.
    stopped: Shared<oneshot::Receiver<()>>,
    /// Whether the model expects the poll thread to have ended.
    ended: bool,
}

impl Arbitrary for Step {
    fn arbitrary(g: &mut Gen) -> Self {
        let index = usize::arbitrary(g);
        match u8::arbitrary(g) % 6 {
            0 | 1 => Self::Clone(index),
            2 => Self::Drop(index),
            3 => Self::Shutdown {
                from: index,
                callers: 1 + usize::from(u8::arbitrary(g) % 3),
            },
            4 => Self::Load(index),
            _ => Self::Restart,
        }
    }
}

impl Harness {
    /// Builds one loader inside a runtime, as an owner does. Without a
    /// permit, each load waits for one. With permits, each load waits for the
    /// poll thread.
    fn start(max_permits: usize) -> Result<Self> {
        let runtime = runtime()?;
        let config = LoaderConfiguration {
            max_permits,
            // A short seek, so each pass of a busy poll thread ends soon.
            seek_timeout: Duration::from_millis(1),
            ..loader_config()
        };
        let loader = {
            let _entered = runtime.enter();
            KafkaLoader::<JsonCodec>::new(config, &HeartbeatRegistry::test())?
        };
        Ok(Self {
            runtime,
            stopped: loader.stopped.clone(),
            handles: vec![loader],
            pending: Vec::new(),
            ended: false,
        })
    }

    /// Applies one step. Returns whether the loader agrees with the model.
    fn apply(&mut self, step: Step) -> Result<bool> {
        let agrees = self.step(step)?;
        Ok(agrees && self.waits_until_the_end())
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
                self.end_without_senders()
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
                let calls =
                    (from..from + callers).map(|index| self.handles[index % live].shutdown());
                within(&self.runtime, "a shutdown", join_all(calls))?;
                Ok(self.handles[from].has_stopped() && self.end()?)
            }
            Step::Load(index) if self.ended => {
                let load = self.handles[index % live].load_message(*TOPIC, 0, 0);
                let loaded = within(&self.runtime, "a load after the end", load)?;
                Ok(refused(&loaded))
            }
            Step::Load(index) => {
                let handle = self.handles[index % live].clone();
                let load = async move { handle.load_message(*TOPIC, 0, 0).await };
                self.pending.push(self.runtime.spawn(load));
                Ok(true)
            }
        }
    }

    /// Returns whether the poll thread and each pending load still wait. The
    /// model expects both before the end.
    fn waits_until_the_end(&self) -> bool {
        self.ended
            || (self.stopped.clone().now_or_never().is_none()
                && !self.pending.iter().any(JoinHandle::is_finished))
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

    /// Marks the end in the model and waits for the poll thread to end.
    /// Returns whether the thread ended cleanly and each pending load failed
    /// with [`KafkaLoaderError::LoaderShutdown`].
    fn end(&mut self) -> Result<bool> {
        self.ended = true;
        let clean = within(&self.runtime, "the poll thread end", self.stopped.clone())?.is_ok();
        let mut refused_all = true;
        for load in self.pending.drain(..) {
            let loaded = within(&self.runtime, "a pending load", load)??;
            refused_all &= refused(&loaded);
        }
        Ok(clean && refused_all)
    }

    /// Ends the loader through a live handle. Without one, a runtime drop
    /// cancels the pending loads and so ends it. Then drops the runtime.
    /// Returns whether the loader agrees with the model.
    fn finish(mut self) -> Result<bool> {
        let agrees = if let Some(handle) = self.handles.first() {
            within(&self.runtime, "the final shutdown", handle.shutdown())?;
            self.end()?
        } else {
            self.step(Step::Restart)?
        };
        self.handles.clear();
        drop_runtime(self.runtime)?;
        Ok(agrees)
    }
}

/// Whether `loaded` is the failure of a load after the end.
fn refused(loaded: &Loaded) -> bool {
    matches!(loaded, Err(KafkaLoaderError::LoaderShutdown))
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

/// Shutdowns through any clone, concurrent shutdowns, the drop of the last
/// clone, loads, and runtime drops, in any order, agree with the model. No
/// runtime drop or shutdown hangs, and the poll thread always ends cleanly.
/// This holds with a permit for each load and with no permit.
#[test]
fn every_lifecycle_ends_the_poll_thread_cleanly() {
    fn property((starved, steps): (bool, Vec<Step>)) -> Result<bool> {
        let max_permits = if starved { 0 } else { Semaphore::MAX_PERMITS };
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

/// The defect that this module guards: a runtime drops while a clone and a
/// load live. The drop must not wait for the poll thread, and it must not wake
/// the thread into a stopped timer driver. The thread then stops cleanly on
/// request.
#[test]
fn runtime_drop_with_a_live_loader_neither_hangs_nor_panics() -> Result<()> {
    let mut harness = Harness::start(Semaphore::MAX_PERMITS)?;
    ensure!(harness.apply(Step::Load(0))?, "the load did not wait");
    ensure!(
        harness.apply(Step::Restart)?,
        "the runtime drop ended the loader"
    );
    ensure!(harness.finish()?, "the poll thread did not end cleanly");
    Ok(())
}
