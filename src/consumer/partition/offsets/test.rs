//! A log models the commit boundary. Paused time checks the oldest reservation.

use std::sync::Arc;
use std::time::Duration;

use color_eyre::Result;
use quickcheck_macros::quickcheck;
use tokio::runtime::Builder;
use tokio::time::{advance, timeout};

use super::OffsetTracker;
use crate::Offset;
use crate::consumer::Uncommitted;
use crate::consumer::partition::Assignment;
use crate::test_util::TEST_RUNTIME;

/// Replay a log with gaps, repeated ends and out-of-order completions.
/// A dropped reservation blocks every later offset, including an EOF.
#[quickcheck]
fn tracks_commit_watermark(steps: Vec<(u8, u8)>) -> Result<()> {
    TEST_RUNTIME.block_on(async {
        let tracker = OffsetTracker::new(
            "test-topic".into(),
            0,
            steps.len() + 1,
            Duration::from_mins(5),
            Arc::default(),
            Assignment::default(),
        );
        let mut log = Vec::with_capacity(steps.len());
        let mut open = Vec::with_capacity(steps.len());
        let mut next = 0;
        for (op, value) in steps {
            match op % 5 {
                0 | 1 => {
                    next += Offset::from(value % 4);
                    open.push((log.len(), tracker.take(next).await?));
                    log.push((next, false));
                    next += 1;
                }
                2 | 3 if !open.is_empty() => {
                    let (index, reservation) = open.swap_remove(usize::from(value) % open.len());
                    if op % 5 == 2 {
                        reservation.commit().await;
                        log[index].1 = true;
                    } else {
                        reservation.abort().await;
                    }
                }
                _ => {
                    next += Offset::from(value % 4);
                    tracker.eof(next).await?;
                    if next > 0 {
                        log.push((next - 1, true));
                    }
                }
            }
        }
        drop(open);
        let expected = log
            .iter()
            .take_while(|(_, done)| *done)
            .last()
            .map(|&(offset, _)| offset);
        assert_eq!(tracker.shutdown().await, expected);
        Ok(())
    })
}

/// Later commits and EOFs cannot clear a stall. Only the oldest record can.
#[quickcheck]
fn detects_stalls(start: u32, gaps: Vec<u8>, delay: u8) -> Result<()> {
    let runtime = Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .build()?;
    let limit = Duration::from_millis(10 + u64::from(delay));
    runtime.block_on(async {
        let tracker = OffsetTracker::new(
            "test-topic".into(),
            0,
            2,
            limit,
            Arc::default(),
            Assignment::default(),
        );
        let mut next = Offset::from(start);
        let held = tracker.take(next).await?;
        next += 1;
        tracker.eof(next).await?;
        advance(limit / 2).await;
        assert!(!tracker.is_stalled(), "the stall threshold has not elapsed");
        timeout(limit, tracker.progress.wait_for_stall_state(true)).await??;

        for gap in gaps {
            next += Offset::from(gap);
            tracker.take(next).await?.commit().await;
            next += 1;
            tracker.eof(next).await?;
        }
        next += 1;
        tracker.eof(next).await?;
        // The held record owns one slot. Acquire the other two only
        // after the tracker has received every action.
        let barrier = tracker.action_tx.reserve_many(2).await?;
        assert!(tracker.is_stalled(), "an EOF cleared the stall");
        assert_eq!(tracker.watermark(), None);
        drop(barrier);

        held.commit().await;
        timeout(limit, tracker.progress.wait_for_stall_state(false)).await??;
        assert_eq!(tracker.shutdown().await, Some(next - 1));
        Ok(())
    })
}
