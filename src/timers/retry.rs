//! A deferred retry wakes a key. Its slot can also name a previous delivery.
//! Only the matching Kafka decision or committed stage authorizes that work.
//!
//! Store the trigger, deadline and optional completion together in the key
//! index. For a legacy retry, restore the trigger with no completion.
//! Check expiry before you return a slot. A repair keeps the same deadline.

use crate::consumer::middleware::defer::timer::store::Next;
use crate::error::{ClassifyError, ErrorCategory};
use crate::state::TimerEventRef;
use crate::state::marker::StageId;
use crate::timers::{CompactDateTime, TimerType, Trigger};
use opentelemetry::Context;
use thiserror::Error;
use uuid::Uuid;

#[cfg(test)]
mod tests;

/// One snapshot of the inline retry. Slab entries hold only the wakeup.
#[derive(Clone, Debug)]
pub struct RetrySlot {
    pub(crate) trigger: Trigger,
    pub(crate) completion: Option<Completion>,
    pub(crate) expires: CompactDateTime,
}

/// The proof that allows recovery to finish a deferred delivery.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Authority {
    Kafka,
    State(StageId),
}

/// The fired retry and its selected timer have independent times and tags.
#[derive(Clone, Debug)]
pub struct Completion {
    pub(crate) retry: TimerEventRef,
    pub(crate) original: TimerEventRef,
    pub(crate) authority: Authority,
    pub(crate) successor: Option<Next>,
}

/// Which entries change when a retry moves or recovers.
#[derive(Clone, Copy, Debug)]
pub enum RetryWrite {
    /// Write the slot and move its slab entry from the previous time, if any.
    Replace(Option<CompactDateTime>),
    /// Add the instruction for a drain. The current retry stays in place.
    Keep,
    /// Restore the slot's wakeup before discarding this stale slab entry.
    Repair(CompactDateTime),
}

impl RetryWrite {
    pub(super) fn previous(self) -> Option<CompactDateTime> {
        match self {
            Self::Replace(old) => old,
            Self::Repair(stale) => Some(stale),
            Self::Keep => None,
        }
    }
}

impl RetrySlot {
    /// Restore a live retry from the key index.
    ///
    /// # Errors
    ///
    /// The trigger must be a deferred timer. Only a state commit that
    /// drains the queue can keep the identity of the fired retry.
    pub fn restored(
        trigger: Trigger,
        expires: CompactDateTime,
        completion: Option<Completion>,
    ) -> Result<Self, InvalidRetrySlot> {
        let slot = Self {
            trigger,
            completion,
            expires,
        };
        if slot.trigger.timer_type != TimerType::DeferredTimer
            || slot.completion.as_ref().is_some_and(|work| {
                slot.matches(work.retry)
                    && (work.authority == Authority::Kafka || work.successor.is_some())
            })
        {
            return Err(InvalidRetrySlot);
        }
        Ok(slot)
    }

    /// The wakeup that both indexes must contain.
    #[must_use]
    pub fn trigger(&self) -> &Trigger {
        &self.trigger
    }

    /// The absolute deadline for the slot and its wakeup.
    #[must_use]
    pub fn expires(&self) -> CompactDateTime {
        self.expires
    }

    /// The instruction for the previous delivery, if present.
    #[must_use]
    pub fn completion(&self) -> Option<&Completion> {
        self.completion.as_ref()
    }

    pub(crate) fn matches(&self, retry: TimerEventRef) -> bool {
        self.trigger.timer_type == retry.timer_type
            && self.trigger.time == retry.time
            && self.trigger.tag == retry.tag
    }
}

impl Completion {
    /// Restore the instruction from a retry slot. A missing stage ID
    /// means that recovery must check the Kafka decision.
    ///
    /// # Errors
    ///
    /// The retry must name a deferred timer. The original must name an
    /// application timer. A successor must have a different tag.
    pub fn restored(
        retry: TimerEventRef,
        original: TimerEventRef,
        stage_id: Option<Uuid>,
        successor: Option<(i32, Context)>,
    ) -> Result<Self, InvalidRetrySlot> {
        if retry.timer_type != TimerType::DeferredTimer
            || original.timer_type != TimerType::Application
            || successor
                .as_ref()
                .is_some_and(|(tag, _)| *tag == original.tag)
        {
            return Err(InvalidRetrySlot);
        }
        Ok(Self {
            retry,
            original,
            authority: stage_id.map_or(Authority::Kafka, |id| {
                Authority::State(StageId::from_uuid(id))
            }),
            successor: successor.map(|(tag, context)| Next { tag, context }),
        })
    }

    /// The retry that fired before this slot update.
    #[must_use]
    pub fn retry(&self) -> TimerEventRef {
        self.retry
    }

    /// The application timer that the retry selected.
    #[must_use]
    pub fn original(&self) -> TimerEventRef {
        self.original
    }

    /// The stage that must commit, or `None` for a Kafka decision.
    #[must_use]
    pub fn stage_id(&self) -> Option<Uuid> {
        match self.authority {
            Authority::Kafka => None,
            Authority::State(stage) => Some(stage.as_uuid()),
        }
    }

    /// The new tag and trace context at the original time, if requested.
    #[must_use]
    pub fn successor(&self) -> Option<(i32, &Context)> {
        self.successor
            .as_ref()
            .map(|next| (next.tag, &next.context))
    }
}

/// A stored retry or completion has inconsistent timer identities.
#[derive(Debug, Error)]
#[error("The stored retry has inconsistent timer identities")]
pub struct InvalidRetrySlot;

impl ClassifyError for InvalidRetrySlot {
    fn classify_error(&self) -> ErrorCategory {
        ErrorCategory::Terminal
    }
}
