//! What one response's journey came to, as counters an operator can watch.
//!
//! **No identity is ever an attribute.** A peer id and a claimed subsystem name
//! arrive in a Kafka header a topic writer controls, so a series keyed by one
//! is a cardinality attack on the metrics pipeline. Every attribute here is one
//! fixed `&'static str` a `const fn` chose.
//!
//! These counters are the operator's account of delivery.

use crate::peer::metrics::PeerMetrics;
use opentelemetry::KeyValue;

/// How far one response got.
///
/// Every offered response passes `Attempted`, and each later stage is reached
/// only from the one before it. So the differences between these counters are
/// where responses stop, and [`DropReason`] says why.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[cfg_attr(test, derive(strum::VariantArray))]
pub(super) enum Stage {
    /// A response was offered to the sender.
    Attempted,
    /// The sender framed the response.
    Framed,
    /// The destination accepted the frame. The sender records this stage only
    /// where the transport answered `Ok`, so an expired response is never
    /// counted here — not even when the peer holds its frame.
    Delivered,
}

/// Why the sender gave up on one response.
///
/// Each response that is not delivered moves exactly one reason.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[cfg_attr(test, derive(strum::VariantArray))]
pub enum DropReason {
    /// The codec could not encode the result.
    EncodeFailed,
    /// No live registration names the peer the response is addressed to.
    UnresolvablePeer,
    /// The directory lookup itself failed.
    LookupFailed,
    /// The request deadline elapsed during network delivery.
    DeadlineExceeded,
    /// The selected endpoint did not accept the response.
    SendFailed,
    /// The attempt ended before the delivery did. The phase signal fired,
    /// the handler call ended before the hold, or the held answer dropped
    /// before its flush.
    Stopped,
}

impl Stage {
    /// Counts one response reaching this stage.
    pub(super) fn record(self, metrics: &PeerMetrics) {
        metrics
            .response_stages
            .add(1, &[KeyValue::new("stage", self.label())]);
    }

    /// The metric label for this stage.
    pub(super) const fn label(self) -> &'static str {
        match self {
            Self::Attempted => "attempted",
            Self::Framed => "framed",
            Self::Delivered => "delivered",
        }
    }
}

impl DropReason {
    /// Counts one response dropped for this reason.
    pub(crate) fn record(self, metrics: &PeerMetrics) {
        metrics
            .responses_dropped
            .add(1, &[KeyValue::new("reason", self.label())]);
    }

    /// The metric label for this reason.
    pub(super) const fn label(self) -> &'static str {
        match self {
            Self::EncodeFailed => "encode_failed",
            Self::UnresolvablePeer => "unresolvable_requester",
            Self::LookupFailed => "lookup_failed",
            Self::DeadlineExceeded => "deadline_exceeded",
            Self::SendFailed => "send_failed",
            Self::Stopped => "stopped",
        }
    }
}
