//! Record the same outcomes for Kafka requests and direct queries.

use super::{RequestError, ResponseError, SubsystemOutcomes};
use opentelemetry::KeyValue;
use opentelemetry::metrics::Histogram;
use opentelemetry_semantic_conventions::attribute::ERROR_TYPE;
use std::error::Error;
use std::fmt::{Display, Formatter, Result as FmtResult};
use tokio::time::Instant;
use tracing::Span;
use tracing::field::display;

pub(super) fn record<V, E: Error>(
    latency: &Histogram<f64>,
    started: Instant,
    collected: &Result<SubsystemOutcomes<V>, RequestError<E>>,
) {
    let elapsed = started.elapsed();
    let waited = elapsed.as_secs_f64();
    Span::current().record(
        "request.latency_ms",
        elapsed.as_millis().min(i64::MAX as u128) as i64,
    );
    let outcome = if let Ok(results) = collected {
        let (succeeded, failed) = response_counts(results);
        let received = succeeded + failed;
        let completeness = completeness(received, results.len());
        Span::current().record("responses.received", received as i64);
        Span::current().record("responses.succeeded", succeeded as i64);
        Span::current().record("responses.failed", failed as i64);
        Span::current().record("responses.missing", display(Missing(results)));
        Span::current().record("responses.errors", display(Failures(results)));
        completeness
    } else {
        if let Err(error) = collected {
            record_request_error(error);
        }
        "failed"
    };
    Span::current().record("request.outcome", outcome);
    latency.record(waited, &[KeyValue::new("prosody.request.outcome", outcome)]);
}

pub(super) fn record_request_error<E: Error>(error: &RequestError<E>) {
    let error_type = match error {
        RequestError::EmptyKey => "empty_key",
        RequestError::NoSubsystems => "no_subsystems",
        RequestError::DuplicateSubsystem { .. } => "duplicate_subsystem",
        RequestError::ReservedHeader { .. } => "reserved_header",
        RequestError::DeadlineOutOfRange => "deadline_out_of_range",
        RequestError::ShuttingDown => "shutting_down",
        RequestError::Produce(_) => "produce_error",
    };
    Span::current().record(ERROR_TYPE, error_type);
}

struct Missing<'a, V>(&'a SubsystemOutcomes<V>);

pub(super) struct Failures<'a, V>(pub(super) &'a SubsystemOutcomes<V>);

impl<V> Display for Missing<'_, V> {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> FmtResult {
        let mut separator = "";
        for (subsystem, result) in self.0 {
            if !answered(result) {
                write!(formatter, "{separator}{subsystem}")?;
                separator = ",";
            }
        }
        Ok(())
    }
}

impl<V> Display for Failures<'_, V> {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> FmtResult {
        let mut separator = "";
        for (subsystem, result) in self.0 {
            let Err(error) = result else {
                continue;
            };
            let Some(reason) = response_failure(error) else {
                continue;
            };
            write!(formatter, "{separator}{subsystem}={reason}")?;
            separator = ",";
        }
        Ok(())
    }
}

fn response_failure(error: &ResponseError) -> Option<&'static str> {
    match error {
        ResponseError::TooLarge => Some("too_large"),
        ResponseError::Unavailable => Some("unavailable"),
        ResponseError::Handler { .. } => Some("handler"),
        ResponseError::FormatMismatch => Some("format_mismatch"),
        ResponseError::Malformed => Some("malformed"),
        ResponseError::Timeout => None,
    }
}

pub(super) fn response_counts<V>(responses: &SubsystemOutcomes<V>) -> (usize, usize) {
    responses
        .values()
        .fold((0, 0), |(succeeded, failed), response| match response {
            Ok(_) => (succeeded + 1, failed),
            Err(ResponseError::Timeout) => (succeeded, failed),
            Err(_) => (succeeded, failed + 1),
        })
}

/// Whether one subsystem answered at all.
fn answered<V>(response: &Result<V, ResponseError>) -> bool {
    !matches!(response, Err(ResponseError::Timeout))
}

/// How complete one request's answers were, as the fixed label its latency is
/// recorded under.
///
/// A label rather than a subsystem name or a peer id: those arrive from the
/// network, and a metric keyed by one is a cardinality attack.
const fn completeness(answered: usize, awaited: usize) -> &'static str {
    if answered == 0 {
        "none"
    } else if answered == awaited {
        "complete"
    } else {
        "partial"
    }
}
