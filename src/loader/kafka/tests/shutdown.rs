//! The lifecycle of the poll thread: a shutdown through any clone, the end
//! after the last clone drops, and a Tokio runtime drop while a clone lives.
//!
//! The loader needs no broker to start, wait, and stop, so these tests need no
//! Kafka.

use super::*;
use crate::test_util::ModelProperty;
use color_eyre::eyre::{Result, ensure, eyre};
use std::mem::replace;
use tokio::runtime::{Builder, Runtime};

/// Bounds each wait. A wait that reaches it is a hang, not a slow pass.
const DEADLINE: Duration = Duration::from_secs(30);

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
    /// Loads through a handle after the thread ends. A load before the end
    /// waits for a broker, so the step skips it.
    Load(usize),
    /// Drops the Tokio runtime while every handle lives, then builds another.
    Restart,
}

/// Drives one loader and checks it against the model: the poll thread ends
/// only through a shutdown or the drop of the last handle, and it always ends
/// cleanly.
struct Harness {
    runtime: Runtime,
    handles: Vec<KafkaLoader<JsonCodec>>,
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
    /// Builds one loader inside a runtime, as an owner does.
    fn start() -> Result<Self> {
        let runtime = runtime()?;
        let loader = {
            let _entered = runtime.enter();
            KafkaLoader::<JsonCodec>::new(loader_config(), &HeartbeatRegistry::test())?
        };
        Ok(Self {
            runtime,
            stopped: loader.stopped.clone(),
            handles: vec![loader],
            ended: false,
        })
    }

    /// Applies one step. Returns whether the loader agrees with the model.
    fn apply(&mut self, step: Step) -> Result<bool> {
        if let Step::Restart = step {
            let previous = replace(&mut self.runtime, runtime()?);
            drop_runtime(previous)?;
            return Ok(true);
        }

        let live = self.handles.len();
        if live == 0 {
            return Ok(true);
        }

        match step {
            Step::Clone(index) => {
                let handle = self.handles[index % live].clone();
                self.handles.push(handle);
                Ok(true)
            }
            Step::Drop(index) => {
                self.handles.swap_remove(index % live);
                if !self.handles.is_empty() || self.ended {
                    return Ok(true);
                }
                self.ended = true;
                self.wait_for_end()
            }
            Step::Shutdown { from, callers } => {
                let from = from % live;
                let calls =
                    (from..from + callers).map(|index| self.handles[index % live].shutdown());
                within(&self.runtime, "a shutdown", join_all(calls))?;
                self.ended = true;
                Ok(matches!(self.stopped.clone().now_or_never(), Some(Ok(()))))
            }
            Step::Load(index) if self.ended => {
                let load = self.handles[index % live].load_message(Topic::from("orders"), 0, 0);
                let loaded = within(&self.runtime, "a load after the stop", load)?;
                Ok(matches!(loaded, Err(KafkaLoaderError::LoaderShutdown)))
            }
            Step::Load(_) | Step::Restart => Ok(true),
        }
    }

    /// Stops the loader through a live handle, if one remains, and drops the
    /// runtime. Returns whether the poll thread ended cleanly.
    fn finish(mut self) -> Result<bool> {
        if let Some(handle) = self.handles.first() {
            within(&self.runtime, "the final shutdown", handle.shutdown())?;
        }
        let clean = self.wait_for_end()?;
        self.handles.clear();
        drop_runtime(self.runtime)?;
        Ok(clean)
    }

    /// Waits for the poll thread to end. Returns whether it ended cleanly.
    fn wait_for_end(&self) -> Result<bool> {
        let ended = within(&self.runtime, "the poll thread end", self.stopped.clone())?;
        Ok(ended.is_ok())
    }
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
/// clone, and runtime drops, in any order, end the poll thread cleanly. No
/// runtime drop or shutdown hangs, and a load after the end fails with
/// [`KafkaLoaderError::LoaderShutdown`].
#[test]
fn every_lifecycle_ends_the_poll_thread_cleanly() {
    fn property(steps: Vec<Step>) -> Result<bool> {
        let mut harness = Harness::start()?;
        for step in steps {
            if !harness.apply(step)? {
                return Ok(false);
            }
        }
        harness.finish()
    }
    QuickCheck::new().quickcheck(ModelProperty(property));
}

/// The defect that this module guards: a runtime drops while a clone lives.
/// The drop must not wait for the poll thread, and it must not wake the thread
/// into a stopped timer driver. The thread then stops cleanly on request.
#[test]
fn runtime_drop_with_a_live_loader_neither_hangs_nor_panics() -> Result<()> {
    let mut harness = Harness::start()?;
    harness.apply(Step::Restart)?;
    ensure!(harness.finish()?, "the poll thread did not end cleanly");
    Ok(())
}
