//! The timer scheduler: one actor task that owns all in-memory timer state.
//!
//! [`TriggerScheduler`] is the handle. Every read and change of timer memory is
//! a command to the actor, so the actor applies them in the order of sending.
//! The actor owns:
//!
//! - **Timer memory**: the [`Timers`](crate::timers::active::Timers) of the
//!   partition.
//! - **Slab metadata** writes: before an insert, the actor registers the slab
//!   of the timer. Past-time slabs (`slab.id <= last_persisted_watermark`)
//!   route through an atomic UNLOGGED BATCH that also lowers the watermark, so
//!   invariant I1 holds across crashes.
//! - **Slab preloading**: future slabs are loaded from the store and their
//!   triggers queued.
//! - **Slab cleanup**: completed slabs are deleted from the store; the
//!   watermark is raised so the next restart skips the tombstones.
//!
//! An operation that changes a row is a start command, a row change that the
//! caller runs, and an end command. The start returns a [`Ticket`], which sends
//! the end when it drops. A caller that stops early thus ends its operation at
//! once, before it or anyone else on the key can start another operation.
//!
//! The actor loads the due slabs before its first command. Memory then holds
//! every timer that is due, also a timer whose only row is its slab row, and a
//! clear can delete that row. When this load fails, the actor serves commands
//! between the retries. Until a retry succeeds, a clear can miss such a timer,
//! and the timer then fires.

use crate::Key;
use crate::consumer::partition::{Assignment, ShutdownPhase};
use crate::error::{ClassifyError, ErrorCategory};
use crate::heartbeat::HeartbeatRegistry;
use crate::producer::transaction::Ownership;
use crate::timers::active::{Change, Insert, Listed, Outcome, TimerSnapshot};
use crate::timers::datetime::CompactDateTime;
use crate::timers::store::{StoredSegment, TriggerStore};
use crate::timers::{TimerType, Trigger, TriggerId};
use educe::Educe;
use smallvec::SmallVec;
use std::error::Error as StdError;
use thiserror::Error;
use tokio::select;
use tokio::spawn;
use tokio::sync::mpsc::{UnboundedSender, WeakUnboundedSender};
use tokio::sync::{mpsc, oneshot};

mod actor;
#[cfg(test)]
pub(crate) mod tests;

/// Size of the channel of expired triggers.
const BUFFER_SIZE: usize = 64;

/// Asynchronous scheduler for timer [`Trigger`]s.
///
/// Cloning shares the same actor task. A command send never waits, so a
/// dropped call cannot leave a command half sent. The command channel has no
/// bound: a live call waits for the reply to each command, and a dropped call
/// sends at most one more command.
#[derive(Debug, Educe)]
#[educe(Clone(bound()))]
pub struct TriggerScheduler<E> {
    command_tx: UnboundedSender<Command<E>>,
}

/// A command to the actor. A command that replies carries the reply sender.
#[derive(Debug)]
pub(super) enum Command<E> {
    /// Starts an operation that changes a row.
    Start(Start<E>),
    /// Ends an operation.
    End(Change, Outcome),
    /// Lists the times of a key that memory decides.
    List {
        key: Key,
        timer_type: TimerType,
        reply: oneshot::Sender<SmallVec<[(CompactDateTime, Listed); 2]>>,
    },
    /// Counts the timers in memory.
    Snapshot {
        now: CompactDateTime,
        reply: oneshot::Sender<TimerSnapshot>,
    },
}

/// A command on the timers of one key and timer type. The actor runs one
/// operation at a time on each key and type, and each of these commands waits
/// for the end of the operation before it. Thus no fire or abort comes between
/// the start and the end of an operation.
#[derive(Debug)]
pub(super) enum Start<E> {
    /// Registers the slab of `trigger`, and starts its insert.
    Insert {
        trigger: Trigger,
        insert: Insert,
        reply: oneshot::Sender<Result<Inserted<E>, E>>,
    },
    /// Starts the removal of one timer.
    Unschedule {
        id: TriggerId,
        reply: oneshot::Sender<Option<Ticket<E>>>,
    },
    /// Starts the removal of every timer of a key and type, except `kept`.
    UnscheduleAll {
        key: Key,
        timer_type: TimerType,
        kept: SmallVec<[CompactDateTime; 1]>,
        reply: oneshot::Sender<Ticket<E>>,
    },
    /// Starts the commit of the delivery of the attempt with `tag`.
    Complete {
        id: TriggerId,
        tag: i32,
        reply: oneshot::Sender<Option<Ticket<E>>>,
    },
    /// Starts the delivery of the attempt with `tag` that left the queue.
    Fire {
        id: TriggerId,
        tag: i32,
        reply: oneshot::Sender<bool>,
    },
    /// Aborts a delivery, or the delivered attempt with `tag`.
    Abort { id: TriggerId, tag: i32 },
}

/// An insert that the actor started.
#[derive(Debug)]
pub(crate) struct Inserted<E> {
    /// The attempt to write. It keeps the tag of an attempt that waits.
    pub(crate) trigger: Trigger,
    pub(crate) ticket: Ticket<E>,
    /// Whether the timer held no attempt and no delivery.
    pub(crate) idle: bool,
}

/// An operation that the actor started, whose row is unchanged.
#[derive(Debug)]
pub(crate) struct Ticket<E>(RowChange<E>);

/// An operation whose rows change.
///
/// It ends when it drops. Until [`RowChange::done`], the result is unknown, and
/// the end notes each row that may stay. So a caller that fails or stops cannot
/// lose track of a row.
#[derive(Debug)]
pub(crate) struct RowChange<E> {
    change: Option<Change>,
    outcome: Outcome,
    /// The actor makes each ticket, so the reply holds an end even if the
    /// caller drops it unread. The sender is weak, so that tickets do not keep
    /// the actor's command channel open after every handle drops.
    commands: WeakUnboundedSender<Command<E>>,
}

impl<E> TriggerScheduler<E>
where
    E: ClassifyError + StdError + Send + Sync + 'static,
{
    /// Creates a new scheduler, spawning the actor task.
    ///
    /// The actor serves commands through `Draining` (so settling handlers can
    /// still schedule) and stops at `Cancelling`, also in the middle of a store
    /// call. The assignment tracks it, because it deletes slabs that the next
    /// assignment can use. Returns the receiver end of the expired-trigger
    /// channel along with the handle.
    pub fn new<T>(
        store: T,
        segment: StoredSegment,
        heartbeats: &HeartbeatRegistry,
        assignment: &Assignment,
    ) -> (mpsc::Receiver<Trigger>, Self)
    where
        T: TriggerStore<Error = E>,
    {
        let (scheduler, commands_rx) = Self::channel();
        let (trigger_tx, triggers_rx) = mpsc::channel(BUFFER_SIZE);
        let heartbeat = heartbeats.register("timer scheduler");

        let actor = actor::run_actor(
            store,
            segment,
            scheduler.command_tx.downgrade(),
            commands_rx,
            trigger_tx,
            heartbeat,
        );
        let mut phase = assignment.subscribe();
        spawn(assignment.track(async move {
            select! {
                biased;
                _ = phase.wait_for(|phase| *phase >= ShutdownPhase::Cancelling) => {}
                () = actor => {}
            }
        }));

        (triggers_rx, scheduler)
    }

    /// Creates a handle and the receiver of its commands.
    fn channel() -> (Self, mpsc::UnboundedReceiver<Command<E>>) {
        let (command_tx, commands_rx) = mpsc::unbounded_channel();
        (Self { command_tx }, commands_rx)
    }

    /// Starts an insert of `trigger`.
    pub(crate) async fn insert(
        &self,
        trigger: Trigger,
        insert: Insert,
    ) -> Result<Inserted<E>, TimerSchedulerError<E>> {
        self.request(|reply| {
            Command::Start(Start::Insert {
                trigger,
                insert,
                reply,
            })
        })
        .await?
        .map_err(TimerSchedulerError::Store)
    }

    /// Starts the removal of one timer. Returns `None` when a delivery of the
    /// timer runs: it keeps its row, and only its waiting attempt goes.
    pub(crate) async fn unschedule(
        &self,
        id: TriggerId,
    ) -> Result<Option<Ticket<E>>, TimerSchedulerError<E>> {
        self.request(|reply| Command::Start(Start::Unschedule { id, reply }))
            .await
    }

    /// Starts the removal of every timer of a key and type, except the timers
    /// at `kept`.
    pub(crate) async fn unschedule_all(
        &self,
        key: Key,
        timer_type: TimerType,
        kept: SmallVec<[CompactDateTime; 1]>,
    ) -> Result<Ticket<E>, TimerSchedulerError<E>> {
        self.request(|reply| {
            Command::Start(Start::UnscheduleAll {
                key,
                timer_type,
                kept,
                reply,
            })
        })
        .await
    }

    /// Starts the commit of the delivery of the attempt with `tag`. Returns
    /// the ticket of the row delete, or `None` when no row needs a delete.
    pub(crate) async fn complete(
        &self,
        id: TriggerId,
        tag: i32,
    ) -> Result<Option<Ticket<E>>, TimerSchedulerError<E>> {
        self.request(|reply| Command::Start(Start::Complete { id, tag, reply }))
            .await
    }

    /// Aborts a delivery, or the delivered attempt with `tag` that never
    /// fired. The row stays for recovery.
    pub(crate) fn abort(&self, id: TriggerId, tag: i32) {
        // A closed channel means the actor stopped, and its state is gone.
        let _ = self
            .command_tx
            .send(Command::Start(Start::Abort { id, tag }));
    }

    /// Starts the delivery of the attempt with `tag` if it is still the
    /// attempt that fires next.
    pub(crate) async fn fire(
        &self,
        id: TriggerId,
        tag: i32,
    ) -> Result<bool, TimerSchedulerError<E>> {
        self.request(|reply| Command::Start(Start::Fire { id, tag, reply }))
            .await
    }

    /// Lists the times of a key that memory decides.
    pub(crate) async fn list(
        &self,
        key: Key,
        timer_type: TimerType,
    ) -> Result<SmallVec<[(CompactDateTime, Listed); 2]>, TimerSchedulerError<E>> {
        self.request(|reply| Command::List {
            key,
            timer_type,
            reply,
        })
        .await
    }

    /// Counts the timers in memory.
    pub(crate) async fn snapshot(
        &self,
        now: CompactDateTime,
    ) -> Result<TimerSnapshot, TimerSchedulerError<E>> {
        self.request(|reply| Command::Snapshot { now, reply }).await
    }

    /// Sends a command and waits for its reply. A closed channel means
    /// shutdown.
    async fn request<R>(
        &self,
        command: impl FnOnce(oneshot::Sender<R>) -> Command<E>,
    ) -> Result<R, TimerSchedulerError<E>> {
        let (reply, response) = oneshot::channel();
        self.command_tx
            .send(command(reply))
            .map_err(|_| TimerSchedulerError::Shutdown)?;
        response.await.map_err(|_| TimerSchedulerError::Shutdown)
    }
}

impl<E> Start<E> {
    /// The key and timer type of the command.
    fn lane(&self) -> (Key, TimerType) {
        match self {
            Self::Insert { trigger, .. } => (trigger.key.clone(), trigger.timer_type),
            Self::Unschedule { id, .. }
            | Self::Complete { id, .. }
            | Self::Fire { id, .. }
            | Self::Abort { id, .. } => (id.key.clone(), id.timer_type),
            Self::UnscheduleAll {
                key, timer_type, ..
            } => (key.clone(), *timer_type),
        }
    }
}

impl<E> Ticket<E> {
    fn new(change: Change, commands: WeakUnboundedSender<Command<E>>) -> Self {
        Self(RowChange {
            change: Some(change),
            outcome: Outcome::Unchanged,
            commands,
        })
    }

    /// Starts the row change.
    pub(crate) fn start(mut self) -> RowChange<E> {
        self.0.outcome = Outcome::Unknown;
        self.0
    }

    /// Runs `change`, the row change of the operation, and then ends the
    /// operation.
    pub(crate) async fn run<R, X>(
        self,
        change: impl Future<Output = Result<R, X>>,
    ) -> Result<R, X> {
        let rows = self.start();
        let result = change.await?;
        rows.done();
        Ok(result)
    }

    /// Takes the change back, so that the ticket sends no end.
    fn into_change(mut self) -> Option<Change> {
        self.0.change.take()
    }
}

impl<E> RowChange<E> {
    /// The times whose rows the operation deletes.
    pub(crate) fn deletes(&self) -> SmallVec<[CompactDateTime; 2]> {
        self.change.iter().flat_map(Change::deletes).collect()
    }

    /// Ends the operation after its row change succeeded.
    pub(crate) fn done(mut self) {
        self.outcome = Outcome::Done;
    }
}

/// Adds the times of key rows to a clear.
impl<E> Extend<CompactDateTime> for RowChange<E> {
    fn extend<I: IntoIterator<Item = CompactDateTime>>(&mut self, times: I) {
        if let Some(change) = &mut self.change {
            change.extend(times);
        }
    }
}

impl<E> Drop for RowChange<E> {
    fn drop(&mut self) {
        if let Some(change) = self.change.take()
            && let Some(commands) = self.commands.upgrade()
        {
            // A closed channel means the actor stopped, and its state is gone.
            let _ = commands.send(Command::End(change, self.outcome));
        }
    }
}

/// Errors returned by [`TriggerScheduler`] methods.
#[derive(Debug, Error)]
pub enum TimerSchedulerError<E>
where
    E: ClassifyError + StdError + Send + Sync + 'static,
{
    /// The scheduler has been shut down and cannot accept commands.
    #[error("Timer has been shutdown")]
    Shutdown,

    /// A store-layer write performed by the actor failed.
    #[error("Timer store error: {0:#}")]
    Store(E),
}

impl<E> ClassifyError for TimerSchedulerError<E>
where
    E: ClassifyError + StdError + Send + Sync + 'static,
{
    fn classify_error(&self) -> ErrorCategory {
        match self {
            // The actor ends only with its partition, so no retry can succeed.
            Self::Shutdown => ErrorCategory::Terminal,
            Self::Store(e) => e.classify_error(),
        }
    }
}
