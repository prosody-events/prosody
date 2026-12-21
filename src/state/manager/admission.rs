//! Admission resolves durable residue and retires committed sources before a
//! key dispatches.

use super::{Admission, StateManager};
use crate::Key;
use crate::consumer::middleware::deduplication::DeduplicationStore;
use crate::consumer::partition::ShutdownPhase;
use crate::error::{ClassifyError, RetryAlert};
use crate::state::CommitDecision;
use crate::state::marker::{EventMarker, LaterIds, MarkerState, MarkerVersion};
use crate::state::resolve::resolve_event_marker;
use crate::state::retry::{Step, StepOutcome, retry_step};
use crate::state::store::CellStore;
use crate::state::{
    CollectionId, CollectionRef, EventRef, STATE_FANOUT_CONCURRENCY, StateBackend, StateKey,
    StateName, StateType,
};
use crate::timers::TimerManager;
use crate::timers::store::TriggerStore;
use futures::stream::{self, StreamExt, TryStreamExt};
use opentelemetry::global::meter;
use opentelemetry::metrics::Counter;
use smallvec::SmallVec;
use std::error::Error;
use std::future::Future;
use std::sync::LazyLock;
use std::sync::atomic::{AtomicBool, Ordering};
use tokio::sync::watch;
use tokio::task::coop::cooperative;
use uuid::Uuid;

/// Counts each marker read that admission skips after a permanent rejection.
static CORRUPT_MARKER: LazyLock<Counter<u64>> = LazyLock::new(|| {
    meter("prosody")
        .u64_counter("prosody.state.admission.corrupt_marker")
        .with_description("Marker reads that admission skips after a permanent rejection")
        .with_unit("{marker}")
        .build()
});

/// Counts each committed-marker resolution that admission rolls back after a
/// permanent rejection.
static ADMISSION_TORN: LazyLock<Counter<u64>> = LazyLock::new(|| {
    meter("prosody")
        .u64_counter("prosody.state.admission.torn")
        .with_description("Permanent rejections of committed-marker resolutions during admission")
        .with_unit("{resolve}")
        .build()
});

/// The shutdown signal and the alert of one key's admission. The steps of one
/// admission share the alert.
pub(super) struct AdmissionScope<'a> {
    shutdown: &'a watch::Receiver<ShutdownPhase>,
    alert: RetryAlert,
    incomplete: AtomicBool,
}

/// A missing read can hide the only commit evidence for a sibling.
type Markers = SmallVec<[(CollectionRef, Option<MarkerState>); 8]>;

/// The sources that one marker names: its event, its dedup id, and its later
/// ids.
type Origin<'a> = (EventRef, Option<Uuid>, &'a LaterIds);

impl<'a> AdmissionScope<'a> {
    pub(super) fn new(shutdown: &'a watch::Receiver<ShutdownPhase>) -> Self {
        Self {
            shutdown,
            alert: RetryAlert::default(),
            incomplete: AtomicBool::default(),
        }
    }

    /// A skipped step can hide a committed event from the dedup filter.
    pub(super) fn incomplete(&self) -> bool {
        self.incomplete.load(Ordering::Relaxed)
    }

    fn cancelled(&self) -> bool {
        *self.shutdown.borrow() >= ShutdownPhase::Cancelling
    }
}

impl<B, L> StateManager<B, L>
where
    B: StateBackend,
{
    async fn load_markers(
        &self,
        key: &Key,
        scope: &AdmissionScope<'_>,
    ) -> Result<Markers, Admission> {
        let registry = &self.inner.registry;
        let state_key = StateKey::new(self.inner.segment_id, key.clone());
        let mut pending: SmallVec<[(StateType, StateName); 8]> = registry
            .collections()
            .map(|(kind, name)| (kind, name.clone()))
            .collect();
        let mut states = Markers::with_capacity(pending.len());

        while !pending.is_empty() {
            let loaded = stream::iter(pending.drain(..))
                .map(|(kind, name)| {
                    let ttl = registry.ttl_for(kind, &name);
                    let id = CollectionId::new(state_key.clone(), kind, name);
                    cooperative(async move {
                        let state = admission_step(
                            scope,
                            key,
                            "read a collection marker during admission",
                            Some(id.name()),
                            || self.inner.cell.marker_state(&id),
                        )
                        .await?;
                        if state.is_none() {
                            CORRUPT_MARKER.add(1, &[]);
                        }
                        let collection = CollectionRef::new(id, ttl);
                        Ok::<_, Admission>((collection, state))
                    })
                })
                .buffer_unordered(STATE_FANOUT_CONCURRENCY)
                .try_collect::<SmallVec<[_; 8]>>()
                .await?;
            states.extend(loaded);

            for (_, state) in known(&states) {
                let touched = state.staged.iter().flat_map(EventMarker::touched).chain(
                    state
                        .committed
                        .iter()
                        .flat_map(|marker| marker.touched.iter()),
                );
                for (kind, name) in touched {
                    if !states.iter().any(|(collection, _)| {
                        collection.id().state_type() == *kind && collection.id().name() == name
                    }) && !pending.contains(&(*kind, name.clone()))
                    {
                        pending.push((*kind, name.clone()));
                    }
                }
            }
        }

        Ok(states)
    }

    /// Discovers collection markers and certifies Staged rows through commit
    /// evidence. Resolves the discovered residue.
    /// Retires committed sources before dispatch.
    pub(super) async fn admit_unchecked<T: TriggerStore>(
        &self,
        key: &Key,
        timers: &TimerManager<T>,
        scope: &AdmissionScope<'_>,
    ) -> Result<(), Admission> {
        let states = self.load_markers(key, scope).await?;
        let mut legacy_events: SmallVec<[EventRef; 8]> = SmallVec::with_capacity(states.len());
        for marker in known(&states).filter_map(|(_, state)| state.staged.as_ref()) {
            if marker.version() == MarkerVersion::V1 && !legacy_events.contains(&marker.event()) {
                legacy_events.push(marker.event());
            }
        }
        let decisions = SmallVec::<[_; 8]>::with_capacity(legacy_events.len());
        let legacy = stream::iter(legacy_events)
            .map(|event| {
                cooperative(async move {
                    Ok::<_, Admission>((
                        event,
                        self.legacy_committed(key, event, timers, scope).await?,
                    ))
                })
            })
            .buffer_unordered(STATE_FANOUT_CONCURRENCY)
            .try_fold(decisions, |mut decisions, entry| async move {
                decisions.push(entry);
                Ok(decisions)
            })
            .await?;

        // Freeze decisions before any resolve changes the durable evidence.
        // The markers of one run repeat the same sources, so admission sizes
        // and retains each distinct set of sources once.
        let mut distinct: SmallVec<[Origin<'_>; 16]> = SmallVec::with_capacity(states.len() * 2);
        for (_, state) in known(&states) {
            let committed = state.committed.as_ref();
            let committed = committed.map(|marker| (marker.event, marker.dedup, &marker.run));
            let staged = state.staged.as_ref();
            let staged = staged.map(|marker| (marker.event(), marker.dedup(), marker.run()));
            for origin in committed.into_iter().chain(staged) {
                if !distinct.contains(&origin) {
                    distinct.push(origin);
                }
            }
        }
        let capacity = distinct.iter().map(|(.., run)| 2 + run.len()).sum();
        let mut sources: SmallVec<[EventRef; 32]> = SmallVec::with_capacity(capacity);
        let mut retained = SmallVec::<[Origin<'_>; 16]>::with_capacity(distinct.len());
        let mut resolutions: SmallVec<[_; 8]> = SmallVec::with_capacity(states.len());
        for (collection, state) in known(&states) {
            if let Some(marker) = &state.committed {
                let origin = (marker.event, marker.dedup, &marker.run);
                retain_sources(&mut sources, &mut retained, origin);
            }
            let Some(marker) = &state.staged else {
                continue;
            };
            let committed = if marker.version() == MarkerVersion::V1 {
                legacy
                    .iter()
                    .any(|(event, decision)| *event == marker.event() && *decision == Some(true))
            } else {
                known(&states)
                    .filter_map(|(_, state)| state.committed.as_ref())
                    .any(|entry| entry.certifies(marker))
            };
            let decision = if committed {
                let origin = (marker.event(), marker.dedup(), marker.run());
                retain_sources(&mut sources, &mut retained, origin);
                CommitDecision::Committed
            } else if scope.incomplete() && missing_sibling(&states, marker) {
                // Retry admission before a rollback can erase a committed
                // stage.
                continue;
            } else {
                CommitDecision::NotCommitted
            };
            resolutions.push((collection.clone(), marker.clone(), decision));
        }

        // Owned handles keep the futures small.
        stream::iter(resolutions)
            .map(|(collection, marker, decision)| {
                cooperative(async move {
                    self.resolve_admission(key, &collection, &marker, decision, scope)
                        .await
                })
            })
            .buffer_unordered(STATE_FANOUT_CONCURRENCY)
            .try_collect::<()>()
            .await?;
        let independent = (0..sources.len()).filter(|&index| {
            !sources[..index]
                .iter()
                .any(|&other| same_timer_coordinate(other, sources[index]))
        });
        stream::iter(independent)
            .map(|index| {
                cooperative(self.retire_source(
                    key,
                    sources[index],
                    &sources,
                    &legacy,
                    timers,
                    scope,
                ))
            })
            .buffer_unordered(STATE_FANOUT_CONCURRENCY)
            .try_collect::<()>()
            .await
    }

    async fn resolve_admission(
        &self,
        key: &Key,
        collection: &CollectionRef,
        marker: &EventMarker,
        decision: CommitDecision,
        scope: &AdmissionScope<'_>,
    ) -> Result<(), Admission> {
        if decision == CommitDecision::NotCommitted
            && !self.inner.registry.collections().any(|(kind, name)| {
                kind == collection.id().state_type() && name == collection.id().name()
            })
        {
            if marker.version() == MarkerVersion::V1 {
                admission_step(
                    scope,
                    key,
                    "legacy marker abort",
                    Some(collection.id().name()),
                    || self.inner.cell.abort_provisional(collection, &[]),
                )
                .await?;
            }
            return Ok(());
        }

        let marker = marker.for_admission(self.inner.dedup_ttl);
        let name = Some(collection.id().name());
        let resolved = admission_step(
            scope,
            key,
            "resolve a collection marker during admission",
            name,
            || resolve_event_marker(&self.inner.cell, collection, &marker, decision),
        )
        .await?;
        if resolved.is_none() && decision == CommitDecision::Committed {
            ADMISSION_TORN.add(1, &[]);
            admission_step(
                scope,
                key,
                "roll back a partial commit during admission",
                name,
                || {
                    resolve_event_marker(
                        &self.inner.cell,
                        collection,
                        &marker,
                        CommitDecision::NotCommitted,
                    )
                },
            )
            .await?;
        }
        Ok(())
    }

    async fn retire_source<T: TriggerStore>(
        &self,
        key: &Key,
        source: EventRef,
        sources: &[EventRef],
        legacy: &[(EventRef, Option<bool>)],
        timers: &TimerManager<T>,
        scope: &AdmissionScope<'_>,
    ) -> Result<(), Admission> {
        match source {
            EventRef::Message { dedup_id } => {
                // Reuse legacy reads, including Permanent rejections.
                let exists = match legacy.iter().find(|(event, _)| *event == source) {
                    Some((_, exists)) => *exists,
                    None => {
                        admission_step(
                            scope,
                            key,
                            "dedup read rejected; redelivery can reach the handler",
                            None,
                            || self.inner.dedup.exists(dedup_id),
                        )
                        .await?
                    }
                };
                if exists == Some(false) {
                    admission_step(
                        scope,
                        key,
                        "dedup write rejected; redelivery can reach the handler",
                        None,
                        || self.inner.dedup.insert(dedup_id),
                    )
                    .await?;
                }
            }
            EventRef::Timer(_) => {
                // Retire attempts at one coordinate in order.
                for &other in sources {
                    if let EventRef::Timer(timer) = other
                        && same_timer_coordinate(source, other)
                    {
                        admission_step(
                            scope,
                            key,
                            "retire a finished timer during admission",
                            None,
                            || timers.retire_committed(key, timer),
                        )
                        .await?;
                    }
                }
            }
        }
        Ok(())
    }

    /// Reads the old commit point for residue staged before the V4 layout.
    /// This rule remains necessary while an idle key can retain a version 1
    /// payload without expiry.
    async fn legacy_committed<T: TriggerStore>(
        &self,
        key: &Key,
        event: EventRef,
        timers: &TimerManager<T>,
        scope: &AdmissionScope<'_>,
    ) -> Result<Option<bool>, Admission> {
        match event {
            EventRef::Message { dedup_id } => {
                admission_step(
                    scope,
                    key,
                    "legacy dedup read; redelivery can reach the handler",
                    None,
                    || self.inner.dedup.exists(dedup_id),
                )
                .await
            }
            EventRef::Timer(timer) => {
                let tag = admission_step(
                    scope,
                    key,
                    "read a timer in the legacy format during admission",
                    None,
                    || timers.current_timer_tag(key, timer.time, timer.timer_type),
                )
                .await?;
                Ok(tag.map(|tag| tag != Some(timer.tag)))
            }
        }
    }
}

fn known(states: &Markers) -> impl Iterator<Item = (&CollectionRef, &MarkerState)> {
    states
        .iter()
        .filter_map(|(id, state)| state.as_ref().map(|state| (id, state)))
}

/// An unread sibling might hold the only commit record for this stage.
fn missing_sibling(states: &Markers, marker: &EventMarker) -> bool {
    states.iter().any(|(sibling, state)| {
        state.is_none()
            && marker.touched().iter().any(|(kind, name)| {
                sibling.id().state_type() == *kind && sibling.id().name() == name
            })
    })
}

/// Compares durable timer coordinates within one admitted key.
fn same_timer_coordinate(left: EventRef, right: EventRef) -> bool {
    match (left, right) {
        (EventRef::Timer(left), EventRef::Timer(right)) => {
            left.time == right.time && left.timer_type == right.timer_type
        }
        _ => false,
    }
}

/// Retains each dedup id and timer attempt of `origin` once for this
/// admission. Run ids follow the head id. A repeated origin retains nothing
/// new, so `retained` skips it.
fn retain_sources<'a>(
    sources: &mut SmallVec<[EventRef; 32]>,
    retained: &mut SmallVec<[Origin<'a>; 16]>,
    origin: Origin<'a>,
) {
    if retained.contains(&origin) {
        return;
    }
    retained.push(origin);
    let (event, dedup, run) = origin;
    let timer = match event {
        EventRef::Timer(_) => Some(event),
        EventRef::Message { .. } => None,
    };
    let messages = dedup.into_iter().chain(run.ids());
    for source in messages
        .map(|dedup_id| EventRef::Message { dedup_id })
        .chain(timer)
    {
        if !sources.contains(&source) {
            sources.push(source);
        }
    }
}

/// Retries one admission store operation. Its log events name the `step`
/// action, the key, and, for a collection operation, the collection.
pub(super) async fn admission_step<R, E, Fut>(
    scope: &AdmissionScope<'_>,
    key: &Key,
    step: &'static str,
    collection: Option<&StateName>,
    operation: impl FnMut() -> Fut,
) -> Result<Option<R>, Admission>
where
    Fut: Future<Output = Result<R, E>>,
    E: ClassifyError + Error,
{
    let step = Step {
        action: step,
        key: Some(key),
        collection: collection.map(StateName::as_str),
        on_rejection: "The store rejected the data, so admission continues without it.",
    };
    let outcome = retry_step(&scope.alert, || scope.cancelled(), step, operation).await;
    match outcome {
        StepOutcome::Done(value) => Ok(Some(value)),
        StepOutcome::Skip(_) => {
            scope.incomplete.store(true, Ordering::Relaxed);
            Ok(None)
        }
        StepOutcome::Abandon => Err(Admission::Abandoned),
    }
}
