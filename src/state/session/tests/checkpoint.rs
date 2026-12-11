//! A checkpoint's Committed row never names a source.

use super::{Fixture, message};
use crate::error::{ClassifyError, ErrorCategory};
use crate::state::session::sealed::StateLifecycle;
use crate::state::tests::cell_suite::{Poison, value_cell};
use crate::state::{EventRef, StateName, StateType, StoreOutcome, TimerEventRef};
use crate::test_util::TEST_RUNTIME;
use crate::timers::TimerType;
use crate::timers::datetime::CompactDateTime;
use bytes::Bytes;
use color_eyre::eyre::{Result, ensure};
use quickcheck::QuickCheck;

/// A checkpoint commits the collections in its scope, and nothing else. The
/// scope is collection `a`. With `whole`, the scope is every collection that
/// the event wrote. Each `(to_b, byte)` write sets `a` or `b` to `byte`.
///
/// After the checkpoint, the buffer holds each written collection that did
/// not commit, and only those. Then the session drops without an attempt stage, as at
/// a crash. Each written collection in the scope holds its last write, and its
/// Committed row names no dedup id, no run, and not the session's event. The
/// event is a timer with `timer`. With `reject`, the store rejects the stage
/// of `a`, or of `b` when `reject` holds `true`. A checkpoint that writes the
/// rejected collection in its scope then fails, commits nothing, and keeps
/// the buffer.
#[test]
fn prop_checkpoint_marker_names_no_source() {
    fn property(
        timer: bool,
        whole: bool,
        reject: Option<bool>,
        writes: Vec<(bool, u8)>,
    ) -> Result<()> {
        let writes = writes.into_iter().take(8).collect();
        TEST_RUNTIME.block_on(checkpoint(timer, whole, reject, writes))
    }
    QuickCheck::new()
        .quickcheck(property as fn(bool, bool, Option<bool>, Vec<(bool, u8)>) -> Result<()>);
}

async fn checkpoint(
    timer: bool,
    whole: bool,
    reject: Option<bool>,
    writes: Vec<(bool, u8)>,
) -> Result<()> {
    let fx = Fixture::with_collections(&["a", "b"])?;
    let names = [StateName::try_new("a")?, StateName::try_new("b")?];
    let event = if timer {
        EventRef::Timer(TimerEventRef {
            timer_type: TimerType::Application,
            time: CompactDateTime::from(1_000_u32),
            tag: 0,
        })
    } else {
        message(1).0
    };
    let last = |to_b: bool| {
        let bytes = writes.iter().rev().find(|(b, _)| *b == to_b);
        bytes.map(|&(_, byte)| Bytes::copy_from_slice(&[byte]))
    };
    let written = [last(false), last(true)];
    let in_scope = [true, whole];
    let poisoned = reject.map(usize::from);
    if let Some(index) = poisoned {
        fx.set_poison(Some(Poison::WriteProvisional(
            names[index].clone(),
            ErrorCategory::Permanent,
        )));
    }

    let scope = fx.session(event);
    let session = scope.handle();
    for &(to_b, byte) in &writes {
        let name = &names[usize::from(to_b)];
        session
            .seed(StateType::Application, name, &value_cell(), Some(&[byte]))
            .await;
    }
    let result = if whole {
        session.checkpoint().await.map(drop)
    } else {
        let outcome = session.commit(StateType::Application, &names[0]).await;
        let expected = if written[0].is_some() {
            StoreOutcome::Applied
        } else {
            StoreOutcome::NoOp
        };
        if let Ok(outcome) = &outcome {
            ensure!(*outcome == expected, "commit gave {outcome:?}");
        }
        outcome.map(drop)
    };
    let rejected = poisoned.is_some_and(|index| in_scope[index] && written[index].is_some());
    let category = result.as_ref().err().map(ClassifyError::classify_error);
    ensure!(
        category == rejected.then_some(ErrorCategory::Permanent),
        "the checkpoint gave {result:?}, rejected {rejected}"
    );
    let lands = |index: usize| in_scope[index] && !rejected && written[index].is_some();
    let buffered = fx.dirty.touched_collections(&fx.state_key.key);
    for (index, name) in names.iter().enumerate() {
        let kept = written[index].is_some() && !lands(index);
        ensure!(
            buffered.iter().any(|(_, touched)| touched == name) == kept,
            "{}: the buffer holds {buffered:?}",
            name.as_str()
        );
    }
    drop(scope);

    for (index, name) in names.iter().enumerate() {
        let id = fx.id(name);
        let name = name.as_str();
        let committed = fx.committed(&id, &value_cell()).await?;
        let lands = lands(index);
        let expected = written[index].clone().filter(|_| lands);
        ensure!(
            committed == expected,
            "{name}: committed {committed:?}, expected {expected:?}"
        );
        let marker = fx.cells.marker_state(&id).await;
        ensure!(marker.staged.is_none(), "{name}: a Staged row remains");
        let Some(row) = marker.committed else {
            ensure!(!lands, "{name}: no Committed row");
            continue;
        };
        ensure!(lands, "{name}: a Committed row without a checkpoint");
        ensure!(row.dedup.is_none(), "{name}: the row names a dedup id");
        ensure!(row.run.len() == 0, "{name}: the row names a run");
        ensure!(
            matches!(row.event, EventRef::Message { .. }) && row.event != event,
            "{name}: the row names the event {:?}",
            row.event
        );
    }
    Ok(())
}
