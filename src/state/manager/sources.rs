//! Select the sources that generic admission can retire.

use crate::state::EventRef;
use crate::state::marker::LaterIds;
use crate::timers::TimerType;
use smallvec::SmallVec;
use uuid::Uuid;

/// The sources that one marker names: its event, its dedup id, and its later
/// ids.
pub(super) type Origin<'a> = (EventRef, Option<Uuid>, &'a LaterIds);

/// Compares durable timer coordinates within one admitted key.
pub(super) fn same_timer_coordinate(left: EventRef, right: EventRef) -> bool {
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
pub(super) fn retain_sources<'a>(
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
        EventRef::Timer(timer) if timer.timer_type == TimerType::DeferredTimer => None,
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
