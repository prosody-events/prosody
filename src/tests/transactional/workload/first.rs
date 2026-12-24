//! The first owner of a resend run. It decides one call, and the broker
//! aborts its transaction after the decision. The broker aborts in place of
//! the commit, or when the transaction outlives its timeout while a
//! promotion holds.

use super::super::fixture::{Fixture, GUARD, LEDGER};
use super::counted::Counted;
use super::dispatch::{
    EVENT, EXPIRY, Fault, KEY, TIMEOUT, Writer, coordinator, finished, pool, start,
};
use super::member::Probe;
use super::reader::{EXPIRED, Ordinary, Reader};
use crate::decision::SegmentKey;
use crate::decision::store::{DecisionStore, DecisionWriter, Pending};
use crate::state::StateName;
use bytes::Bytes;
use color_eyre::eyre::{Result, bail, ensure, eyre};
use std::num::NonZeroU16;
use std::sync::Arc;
use tokio::time::timeout;

/// Runs the call of `writer` as the first owner of the idle row `segment`
/// in `decisions`. `fault` decides how the broker aborts its transaction
/// after the decision. Returns the probe of its producers, the encoded
/// decision, and the committed source offset.
pub(super) async fn abort_first<S: DecisionStore + Clone>(
    fixture: &Fixture,
    writer: Writer,
    decisions: Counted<S>,
    segment: SegmentKey,
    fault: Fault,
) -> Result<(Arc<Probe>, Bytes, Option<i64>)> {
    let limits = writer.case.limits()?;
    let destination = writer.destination;
    decisions.write(segment, Bytes::new()).await?;
    let first = Arc::new(Probe::default());
    let gate = fixture.holds.promotion(&StateName::try_new(LEDGER)?);
    let expiry = match fault {
        Fault::Abort => {
            first.abort_next();
            TIMEOUT
        }
        Fault::Timeout => {
            gate.arm(1);
            EXPIRY
        }
        Fault::None => bail!("the first owner needs a broker abort"),
    };
    let transactions = pool(limits, expiry, NonZeroU16::MIN, &first)?;
    let coordinator = coordinator(limits, transactions, &decisions, segment).await?;
    let started = start(fixture, coordinator, writer, KEY, EVENT).await?;

    // The ledger promotion holds until the broker aborts the transaction by
    // its timeout. The commit then fails.
    if fault == Fault::Timeout {
        timeout(GUARD, gate.entered())
            .await
            .map_err(|_| eyre!("the call never reached its promotion"))?;
        expired(&destination).await?;
        gate.release();
    }
    finished(started.handle).await?;

    let (_, pending) = DecisionWriter::open(decisions.clone(), segment, limits).await?;
    ensure!(
        matches!(pending, Pending::Decided(_)),
        "the row lost its decision after the broker abort"
    );
    let decision = decisions
        .log()
        .decisions()
        .next()
        .cloned()
        .unwrap_or_default();
    Ok((first, decision, started.tracker.shutdown().await))
}

/// Waits until the broker aborts the open transaction on `destination`.
/// A committed reader sees an ordinary record behind that transaction only
/// after the abort.
async fn expired(destination: &str) -> Result<()> {
    let reader = Reader::open(destination)?;
    Ordinary::new()?.send(destination, EXPIRED).await?;
    reader.until(EXPIRED, 2).await?;
    Ok(())
}
