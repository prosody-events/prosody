//! The measure of a record counts each byte of the record that
//! `ProsodyProducer::record` builds: the key, the value, and the name and
//! value of each header.

use super::{SOURCE, record, remote_context, traced};
use crate::batch::Record;
use crate::codec::JsonCodec;
use crate::producer::header_bytes;
use crate::producer::{ProducerConfiguration, ProsodyProducer};
use crate::propagator::new_propagator;
use crate::record::RecordId;
use crate::telemetry::Telemetry;
use crate::{KafkaCluster, Topic};
use color_eyre::Result;
use color_eyre::eyre::{ensure, eyre};
use opentelemetry::Context;
use opentelemetry::propagation::TextMapPropagator;
use quickcheck_macros::quickcheck;
use rdkafka::message::{Headers, OwnedHeaders};
use std::collections::HashMap;
use std::sync::LazyLock;
use tracing::info_span;
use tracing_opentelemetry::OpenTelemetrySpanExt;

/// A producer that builds records for `SOURCE`. It never connects.
static PRODUCER: LazyLock<Result<ProsodyProducer<JsonCodec>>> = LazyLock::new(|| {
    let kafka = KafkaCluster::new(vec!["localhost:9094".to_owned()])?;
    let config = ProducerConfiguration::builder()
        .source_system(SOURCE)
        .build(&kafka)?;
    Ok(ProsodyProducer::new(&config, Telemetry::new().sender())?)
});

/// Preflight includes each header that admission counts for the same event.
#[quickcheck]
fn preflight_counts_the_headers(
    custom_id: bool,
    state: Option<u8>,
    values: Vec<String>,
) -> Result<()> {
    let kafka = KafkaCluster::new(vec!["localhost:9094".to_owned()])?;
    let config = ProducerConfiguration::builder()
        .source_system(SOURCE)
        .build(&kafka)?;

    let mut values = values.into_iter();
    let event_id = if custom_id { values.next() } else { None };
    let context = match state {
        Some(state) => remote_context(state, values.as_slice())?,
        None => Context::new(),
    };
    let mut headers = HashMap::with_capacity(3);
    new_propagator().inject_context(&context, &mut headers);
    let value = |name: &str| headers.get(name).map_or("", String::as_str);

    let id = event_id
        .as_deref()
        .map_or_else(RecordId::fresh, RecordId::from);
    let checked = config.transactional_header_bytes(
        event_id.as_deref(),
        value("tracestate"),
        value("baggage"),
    );
    assert_eq!(
        checked,
        header_bytes(SOURCE, &id, &context),
        "header allowance"
    );
    Ok(())
}

/// The measure of each record equals the bytes of the record that the
/// producer builds, when the send span exports its trace. That holds for a
/// call with a remote parent, a trace state and baggage, and for a call
/// without a span, where the send span starts a new trace. Without an
/// `OpenTelemetry` layer, the measure is at least the built bytes.
///
/// Falsify: count only the identity header, skip the trace headers, or skip
/// the bound of a new trace.
#[quickcheck]
fn measure_counts_the_built_record(
    records: Vec<(u8, Option<u8>)>,
    parent: bool,
    state: u8,
    baggage: Vec<String>,
) -> Result<()> {
    let producer = PRODUCER.as_ref().map_err(|error| eyre!("{error}"))?;
    let baggage = baggage.into_iter().take(4).collect::<Vec<_>>();
    let parent = parent
        .then(|| remote_context(state, &baggage))
        .transpose()?;
    let topic = Topic::from("orders");
    let make = || {
        records
            .into_iter()
            .take(4)
            .map(|(key, size)| {
                let key = "k".repeat(usize::from(key % 8) + 1);
                record(topic, &key, size.map(usize::from))
            })
            .collect::<Vec<_>>()
    };

    let mut held = Vec::new();
    traced(|| {
        held = match parent {
            Some(parent) => {
                let call = info_span!("call");
                call.set_parent(parent)?;
                call.in_scope(make)
            }
            None => make(),
        };
        for record in &held {
            let built = built(producer, record)?;
            ensure!(
                record.bytes(SOURCE) == built,
                "measured {}, built {built}",
                record.bytes(SOURCE)
            );
        }
        Ok(())
    })?;

    for record in &held {
        let built = built(producer, record)?;
        ensure!(record.bytes(SOURCE) >= built, "the measure undercounts");
    }
    Ok(())
}

/// The key, value and header bytes of the record that `producer` builds for
/// `record`.
fn built(producer: &ProsodyProducer<JsonCodec>, record: &Record) -> Result<usize> {
    let span = record.span();
    let built = producer.record(
        OwnedHeaders::new_with_capacity(2),
        &record.topic,
        &record.key,
        &record.id,
        record.payload.as_deref(),
        &span,
    )?;
    let headers = built
        .headers
        .iter()
        .flat_map(|headers| headers.iter())
        .map(|header| header.key.len() + header.value.map_or(0, <[u8]>::len))
        .sum::<usize>();
    Ok(built.key.map_or(0, str::len) + built.payload.map_or(0, <[u8]>::len) + headers)
}
