//! The model of messages processed alone, and the checks of the leaf against
//! it.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::atomic::Ordering;

use color_eyre::eyre::{Result, bail, ensure};
use serde_json::{Value, from_value};
use uuid::Uuid;

use super::KEYS;
use super::leaf::{Leaf, Read, Script, Step, Times, fire_time};

/// What the messages of a script leave when each processes alone, in
/// offset order.
pub(super) struct Model {
    /// The indices of each key's counting messages.
    pub(super) lists: [BTreeSet<usize>; KEYS as usize],
    /// The application timers of each key.
    pub(super) scheduled: [Times; KEYS as usize],
    /// The indices that each message reads.
    pub(super) settled: Vec<BTreeSet<usize>>,
    /// The timers that each message reads.
    pub(super) visible: Vec<Times>,
    /// The dedup ids with a record, each with the index of the message that
    /// records it.
    pub(super) recorded: HashMap<Uuid, usize>,
    /// The indices that a split can process again on their committed
    /// writes, so they can count twice. A commit of the count commits the
    /// writes of its message and of the earlier calls of its run. A whole
    /// checkpoint completes the earlier calls, so only its own message can
    /// count again.
    pub(super) replayable: BTreeSet<usize>,
}

/// The model of `script`, whose messages have the dedup `ids`. A message
/// whose id has a record is a duplicate and does nothing. With `poisoned`,
/// the stage of a poison step fails, so it records nothing.
pub(super) fn model(script: &Script, ids: &[Uuid], poisoned: bool) -> Model {
    let total = script.messages.len();
    let mut model = Model {
        lists: [const { BTreeSet::new() }; KEYS as usize],
        scheduled: [const { Vec::new() }; KEYS as usize],
        settled: Vec::with_capacity(total),
        visible: Vec::with_capacity(total),
        recorded: HashMap::with_capacity(total),
        replayable: BTreeSet::new(),
    };
    for (index, &(key, step)) in script.messages.iter().enumerate() {
        let key = usize::from(key);
        model.settled.push(model.lists[key].clone());
        model.visible.push(model.scheduled[key].clone());
        match step {
            Step::Commit => model.replayable.extend(
                (0..=index).filter(|&earlier| usize::from(script.messages[earlier].0) == key),
            ),
            Step::Checkpoint => {
                model.replayable.insert(index);
            }
            _ => {}
        }
        if model.recorded.contains_key(&ids[index]) {
            continue;
        }
        if step != Step::Poison || !poisoned {
            model.recorded.insert(ids[index], index);
        }
        match step {
            Step::Count
            | Step::Heals(_)
            | Step::Commit
            | Step::Checkpoint
            | Step::Repeat
            | Step::Excise => {
                model.lists[key].insert(index);
            }
            Step::Timer => model.scheduled[key].push(fire_time(index)),
            _ => {}
        }
    }
    model
}

/// Checks the stored count of `key` against the model: each index of the
/// model once, a `replayable` index at most twice, and no other index.
pub(super) fn check_count(
    key: usize,
    stored: Option<Value>,
    list: &BTreeSet<usize>,
    replayable: &BTreeSet<usize>,
) -> Result<()> {
    let stored: Read = stored.map(from_value).transpose()?.unwrap_or_default();
    let mut counts = BTreeMap::<usize, usize>::new();
    for &index in &stored {
        *counts.entry(index).or_default() += 1;
    }
    ensure!(
        counts.keys().eq(list),
        "key {key}: count {stored:?}, model {list:?}"
    );
    for (index, count) in counts {
        let allowed = if replayable.contains(&index) { 2 } else { 1 };
        ensure!(
            count <= allowed,
            "key {key}: message {index} counted {count} times in {stored:?}"
        );
    }
    Ok(())
}

/// Checks the `answers` of the transport against the model, as pairs of a
/// message index and an output. Each requesting message that the model
/// processes got one or more answers. Each answer carries the output of the
/// call of its own message.
pub(super) fn check_answers(
    script: &Script,
    ids: &[Uuid],
    model: &Model,
    answers: &[(usize, usize)],
) -> Result<()> {
    for &(index, output) in answers {
        ensure!(
            index == output,
            "message {index} got the answer of message {output}"
        );
    }
    let requests = (script.messages.iter().enumerate()).filter(|&(index, &(_, step))| {
        step == Step::Request && model.recorded.contains_key(&ids[index])
    });
    for (index, _) in requests {
        ensure!(
            answers.iter().any(|&(answered, _)| answered == index),
            "message {index} got no answer"
        );
    }
    Ok(())
}

/// Checks what each call of `leaf` read against the model, and what each
/// first call read against the `visible` timers. It also checks these facts:
///
/// - Each call took the handler method of its record's kind.
/// - Each call got one apply hook.
/// - Each commit and checkpoint step committed.
/// - Each whole checkpoint followed the records of the key's earlier messages.
/// - The commit hooks of each key fire in offset order.
/// - The abort hooks of a discarded run fire newest first.
pub(super) fn check_leaf(leaf: &Leaf, script: &Script, model: &Model) -> Result<()> {
    for (index, attempt, read) in leaf.reads.lock().iter() {
        // The call appended its own index last.
        let Some((_, before)) = read.split_last().filter(|&(own, _)| own == index) else {
            bail!("message {index} attempt {attempt} read {read:?} after its write");
        };
        let read: BTreeSet<usize> = before.iter().copied().collect();
        let settled = &model.settled[*index];
        // A checkpoint at message k commits the writes of calls 1 to k. A
        // replay of an earlier message can then read the writes of later calls.
        let first = *attempt == 1 && read == *settled;
        let key = usize::from(script.messages[*index].0);
        let later = *attempt > 1 && read.is_superset(settled) && read.is_subset(&model.lists[key]);
        ensure!(
            first || later,
            "message {index} attempt {attempt} read {read:?}, model {settled:?}"
        );
    }
    for (index, read) in leaf.timers.lock().iter() {
        ensure!(
            *read == model.visible[*index],
            "message {index} read the timers {read:?}, model {:?}",
            model.visible[*index]
        );
    }
    let mismatched = leaf.mismatched.lock();
    ensure!(
        mismatched.is_empty(),
        "the records {mismatched:?} took the handler method of the other kind"
    );
    let (calls, hooks) = (
        leaf.calls.load(Ordering::SeqCst),
        leaf.hooks.load(Ordering::SeqCst),
    );
    ensure!(calls == hooks, "{calls} calls got {hooks} apply hooks");
    let committed = leaf.committed.lock();
    let checkpoints = (script.messages.iter().enumerate())
        .filter(|(_, (_, step))| matches!(step, Step::Commit | Step::Checkpoint));
    for (index, _) in checkpoints {
        ensure!(
            committed.iter().any(|&(done, _)| done == index),
            "message {index}: no mid-handler checkpoint returned Ok"
        );
    }
    let log = leaf.dedup.recorded();
    let log = log.lock();
    let whole = committed
        .iter()
        .filter(|&&(index, _)| script.messages[index].1 == Step::Checkpoint);
    for &(index, records) in whole {
        let key = script.messages[index].0;
        let earlier =
            (model.recorded.iter()).filter(|&(_, &by)| by < index && script.messages[by].0 == key);
        for (id, by) in earlier {
            ensure!(
                log.iter().take(records).any(|logged| logged == id),
                "message {index}: its checkpoint returned before the record of message {by}"
            );
        }
    }
    let commits = leaf.commits.lock();
    for key in 0..KEYS {
        let order = commits
            .iter()
            .filter(|&&index| script.messages[index].0 == key);
        ensure!(
            order.is_sorted_by(|earlier, later| earlier < later),
            "key {key}: the commit hooks {commits:?} are not in offset order"
        );
    }
    let aborts = leaf.aborts.lock();
    ensure!(
        aborts
            .windows(2)
            .all(|pair| pair[0].0 != pair[1].0 || pair[0].1 > pair[1].1),
        "the abort hooks {aborts:?} of a run are not newest first"
    );
    Ok(())
}
