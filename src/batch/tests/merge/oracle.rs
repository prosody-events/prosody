//! The oracles of the merger property: the outcome and the bound of each
//! attempt, and the log of each object.

use color_eyre::eyre::{Result, bail, ensure};

use super::script::Case;
use super::subject::Subject;
use super::{Ended, SLACK, TIMEOUT};
use crate::batch::BatchSettings;
use crate::batch::tests::probe::{Call, Entry, Log};
use crate::state::session::StageStatus;

/// Checks the outcome and the bound of each attempt.
pub(super) fn check_attempts(case: &Case, ended: &[Ended], settings: BatchSettings) -> Result<()> {
    let bound = TIMEOUT + settings.flush_budget.get() * 3 + SLACK;
    for (id, end) in ended.iter().enumerate() {
        ensure!(end.took <= bound, "attempt {id} took {:?}", end.took);
        let revoked = case
            .revoke
            .is_some_and(|(partition, _)| partition == end.partition);
        if revoked {
            continue;
        }
        if let Some(ok) = end.ok {
            let model = end.attempt.model(&case.defs);
            ensure!(ok == model, "attempt {id}: ok {ok}, alone {model}");
        }
    }
    Ok(())
}

/// Checks the log of every object of subject `S`.
pub(super) fn check_objects<S: Subject>(case: &Case, ended: &[Ended], log: &Log) -> Result<()> {
    let entries = log.entries();
    let objects = entries.iter().map(|entry| entry.object).max().unwrap_or(0);
    let calls = |object: usize| entries.iter().filter(move |entry| entry.object == object);
    let ok_flush = |entry: &&Entry| entry.ok_flush();
    let group = |entry: &Entry| !entry.members.is_empty();

    for object in 1..=objects {
        let count = |call: Call| calls(object).filter(|entry| entry.call == call).count();
        let (made, dropped) = (count(Call::Made), count(Call::Dropped));
        ensure!(
            made == 1 && dropped == 1,
            "object {object} made {made} and dropped {dropped} times"
        );
        ensure!(
            count(Call::Abort) + count(Call::PostFlush) <= 1,
            "object {object} ended twice"
        );
        let covered = entries
            .iter()
            .filter(ok_flush)
            .any(|entry| entry.object == object || entry.members.contains(&object));
        ensure!(
            !(covered && count(Call::Abort) > 0),
            "object {object} aborted after its flush"
        );
        // Each member object holds the records of one attempt, and the ended
        // attempts keep the order of their ids.
        let grouped = calls(object).any(group);
        let finished = calls(object)
            .find_map(|entry| entry.records.first())
            .and_then(|&id| ended.get(id))
            .is_some_and(|end| end.ok.is_some());
        let failed = calls(object).any(|entry| entry.ok == Some(false));
        let unflushed = S::DROP_ABORTS || (finished && !grouped) || (grouped && failed);
        ensure!(
            !unflushed || covered || count(Call::Abort) == 1,
            "object {object} had no completed flush and no abort"
        );
        if grouped {
            ensure!(
                count(Call::PostFlush) == 0,
                "group object {object} got post_flush"
            );
            let stepped = calls(object).find(|entry| {
                matches!(entry.call, Call::PreFlush | Call::Flush) && entry.members.len() < 2
            });
            ensure!(stepped.is_none(), "a group of one member ran: {stepped:?}");
        }
    }

    for (id, end) in ended.iter().enumerate() {
        let mine = |entry: &&Entry| entry.records.contains(&id);
        if !end.attempt.eligible() {
            let shared = entries.iter().filter(mine).find(|entry| group(entry));
            ensure!(shared.is_none(), "ineligible attempt {id} reached a group");
        }
        let after = |entry: &&Entry| !case.defs[entry.def].prepares && entry.at > end.at;
        let late = entries.iter().filter(ok_flush).filter(mine).find(after);
        ensure!(
            end.ok.is_some() || late.is_none(),
            "attempt {id} left, and a later flush held its work: {late:?}"
        );
        let attempt = end.attempt;
        let poisoned = (0..2).any(|def| attempt.uses[def] && attempt.poison[def]);
        if attempt.status != StageStatus::Ready || poisoned {
            let prepared = |entry: &&Entry| case.defs[entry.def].prepares;
            let flushed = entries.iter().filter(ok_flush).filter(mine).find(prepared);
            ensure!(
                flushed.is_none(),
                "attempt {id} failed phase 1, and its prepared work flushed: {flushed:?}"
            );
        }
        if end.ok == Some(true) {
            for def in (0..2).filter(|&def| end.attempt.uses[def]) {
                let flushes = entries
                    .iter()
                    .filter(ok_flush)
                    .filter(mine)
                    .filter(|entry| entry.def == def)
                    .count();
                ensure!(
                    flushes == 1,
                    "attempt {id} flushed in {flushes} flushes of {def}"
                );
            }
        }
    }

    if case.shares {
        for def in 0..2 {
            let users = case
                .keys
                .iter()
                .filter(|key| key.attempts.first().is_some_and(|first| first.uses[def]))
                .count();
            let shared = entries
                .iter()
                .filter(ok_flush)
                .any(|entry| entry.def == def && entry.members.len() >= 2);
            if users >= 2 && !shared {
                bail!("a clean run of {users} keys shared no flush of {def}");
            }
        }
    }
    Ok(())
}
