//! The failure rule of a live run, through the dispatch of one key.
//!
//! A failed call 1 splits the run, and each message processes again alone.
//! For a failed call k of 2 or more, the leaf discards the call, and calls 1
//! to k − 1 settle. When a batch object can hold work of call k, the leaf
//! cannot discard it. Then messages 1 to k − 1 run again as a shorter run.
//! Either way, message k then processes alone, and the rest forms a new run.
//! A terminal error abandons the run.

use std::iter::repeat;

use color_eyre::eyre::{Result, ensure};
use quickcheck::QuickCheck;

use super::shutdown::signaled_run;
use super::{Script, Step};
use crate::batch::tests::probe::PLAIN;
use crate::consumer::middleware::tests::test_support::paused;
use crate::consumer::partition::ShutdownPhase;

/// The handler calls and the settled messages of one run of `steps`, by
/// the failure rule. With `batch`, each call uses a batch object, so the
/// leaf discards no call.
fn rule(steps: &[Step], batch: bool) -> (usize, Vec<bool>) {
    let fails = |step| matches!(step, Step::Permanent | Step::Terminal);
    let (mut calls, mut settled) = (0, vec![false; steps.len()]);
    let mut alone = |index: usize, calls: &mut usize| {
        *calls += 1;
        settled[index] = steps[index] != Step::Terminal;
    };
    let (mut start, mut failed) = (0, None);
    let mut prefixes = Vec::new();
    while start < steps.len() {
        let end = failed.unwrap_or(steps.len());
        if steps.len() - start == 1 || end - start < 2 {
            alone(start, &mut calls);
            if end == start {
                failed = None;
            }
            start += 1;
            continue;
        }
        let Some(at) = (start..end).find(|&index| fails(steps[index])) else {
            calls += end - start;
            prefixes.push(start..end);
            start = end;
            continue;
        };
        calls += at - start + 1;
        match steps[at] {
            Step::Terminal => break,
            _ if at == start => {
                (start..steps.len()).for_each(|index| alone(index, &mut calls));
                break;
            }
            _ if batch => failed = Some(at),
            _ => {
                prefixes.push(start..at);
                (start, failed) = (at, Some(at));
            }
        }
    }
    for prefix in prefixes {
        settled[prefix].fill(true);
    }
    (calls, settled)
}

/// The dispatch of one run follows the failure rule. Its handler calls, its
/// committed offset, its dedup records, and its stored count equal the model
/// of [`rule`]. Each call gets one apply hook. A failure at call k of a run
/// of N costs N + 1 calls with a discard. A terminal error abandons the
/// whole run, also after a later call failed.
///
/// With `drain`, the partition drains at the first failed call. Then only a
/// discard settles a prefix: a rerun, a split, and an abandon settle
/// nothing. A terminal error never settles a prefix.
#[test]
fn prop_failed_calls_follow_the_rule() {
    fn property(kinds: Vec<u8>, batch: bool, drain: bool) -> Result<()> {
        const STEPS: [Step; 8] = [
            Step::Count,
            Step::Count,
            Step::Count,
            Step::Pass,
            Step::Pass,
            Step::Permanent,
            Step::Permanent,
            Step::Terminal,
        ];
        let length = kinds.len().clamp(2, 8);
        let steps: Vec<Step> = (kinds.into_iter().chain(repeat(0)).take(length))
            .map(|kind| STEPS[usize::from(kind) % STEPS.len()])
            .collect();
        let first =
            (steps.iter()).position(|&step| matches!(step, Step::Permanent | Step::Terminal));
        let signal = first
            .filter(|_| drain)
            .map(|at| (at + 1, ShutdownPhase::Draining));
        let (calls, settled) = match signal {
            None => rule(&steps, batch),
            Some((at, _)) => {
                let discards = at >= 2 && !batch && steps[at - 1] == Step::Permanent;
                let settled = (0..length).map(|index| discards && index + 1 < at);
                (at, settled.collect())
            }
        };
        let script = Script {
            batch: batch.then_some(PLAIN),
            ..Script::one_key(&steps, length)
        };
        let ran = paused(signaled_run(&script, signal, None, None, None))?;

        let unsettled = settled.iter().position(|settled| !settled);
        let watermark = unsettled.unwrap_or(length).checked_sub(1);
        let watermark = watermark.map(i64::try_from).transpose()?;
        let counted = (0..length).filter(|&index| settled[index] && steps[index] == Step::Count);
        let count: Vec<usize> = counted.collect();
        let case = format!("{steps:?}, batch {batch}, drain {drain}");
        ensure!(
            (ran.calls, ran.hooks) == (calls, calls),
            "{case}: {} calls and {} hooks, model {calls}",
            ran.calls,
            ran.hooks
        );
        ensure!(
            (ran.watermark, &ran.recorded) == (watermark, &settled),
            "{case}: offset {:?} and ids {:?}, model {watermark:?} and {settled:?}",
            ran.watermark,
            ran.recorded
        );
        ensure!(
            ran.count == count,
            "{case}: count {:?}, model {count:?}",
            ran.count
        );
        ensure!(!ran.residue, "{case} left a staged row");
        Ok(())
    }
    QuickCheck::new().quickcheck(property as fn(Vec<u8>, bool, bool) -> Result<()>);
}
