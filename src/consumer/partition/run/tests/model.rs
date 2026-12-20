//! The model of messages processed alone, and the checks of the leaf against
//! it.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::atomic::Ordering;

use color_eyre::eyre::{Result, bail, ensure};
use serde_json::{Value, from_value};
use uuid::Uuid;

use super::KEYS;
use super::leaf::{Leaf, Read, Script, Step, Times, fire_time, target};
use crate::batch::tests::held::model::Model as Producer;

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
    /// writes, each with the most times that it can count. A commit of the
    /// count commits the writes of its message and of the earlier calls of
    /// its run. A whole checkpoint completes the earlier calls, so only its
    /// own message can count again. Such a message counts twice at most. A
    /// rerun adds one more attempt before the split, so it can count three
    /// times. See [`reruns`].
    pub(super) replayable: BTreeMap<usize, usize>,
    /// The index of each sending message, with how many times the producer
    /// can confirm its record.
    pub(super) sends: BTreeMap<usize, usize>,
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
        replayable: BTreeMap::new(),
        sends: BTreeMap::new(),
    };
    for (index, &(key, step)) in script.messages.iter().enumerate() {
        let key = usize::from(key);
        model.settled.push(model.lists[key].clone());
        model.visible.push(model.scheduled[key].clone());
        let allowed = |earlier| 2 + usize::from(reruns(script, earlier));
        match step {
            Step::Commit => model.replayable.extend(
                (0..=index)
                    .filter(|&earlier| usize::from(script.messages[earlier].0) == key)
                    .map(|earlier| (earlier, allowed(earlier))),
            ),
            Step::Checkpoint => {
                model.replayable.insert(index, allowed(index));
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
            | Step::FailsAt(_)
            | Step::Commit
            | Step::Checkpoint
            | Step::Repeat
            | Step::Excise => {
                model.lists[key].insert(index);
            }
            Step::Timer => model.scheduled[key].push(fire_time(index)),
            Step::Cancel { clear: true } => model.scheduled[key].clear(),
            Step::Cancel { clear: false } => {
                let time = fire_time(target(script, index));
                model.scheduled[key].retain(|&scheduled| scheduled != time);
            }
            Step::Send { .. } => {
                let again = resends(script, index, poisoned);
                let rerun = again && reruns(script, index);
                model
                    .sends
                    .insert(index, 1 + usize::from(again) + usize::from(rerun));
            }
            _ => {}
        }
    }
    model
}

/// Whether a rerun can run message `index` again before a split. A later
/// call of the key can fail, and the leaf cannot discard it when the call
/// used the batch object. Then the earlier messages of the run run again as
/// a shorter run, which can still split.
fn reruns(script: &Script, index: usize) -> bool {
    let key = script.messages[index].0;
    script.batch.is_some()
        && script.messages[index + 1..]
            .iter()
            .any(|&(by, step)| by == key && matches!(step, Step::Permanent | Step::Heals(_) | Step::FailsAt(_)))
}

/// Whether the record of the sending message at `index` can arrive a second
/// time. The producer skips no record, so a record with an event id can
/// arrive again too. Each copy carries the same record identity, so a
/// downstream consumer skips the copy.
///
/// A flush sends each record that the attempt held since the last flush. A
/// failed attempt drops the records that it did not flush. So a record
/// arrives again only when a run flushes it, then splits, and its message
/// then processes again. Two steps of the key cause this. A later commit
/// step flushes the record and records no dedup id, and a later call can
/// then fail. A poison step rejects the stage of a run after its flush. A
/// whole checkpoint is no cause: it records the ids of the earlier calls,
/// and its promote repeats until it succeeds. A replay flushes once, so a
/// record arrives at most two times. A rerun before the split can flush it
/// once more.
fn resends(script: &Script, index: usize, poisoned: bool) -> bool {
    let key = script.messages[index].0;
    script
        .messages
        .iter()
        .enumerate()
        .any(|(other, &(by, step))| {
            by == key
                && match step {
                    Step::Commit => other > index,
                    Step::Poison => poisoned,
                    _ => false,
                }
        })
}

/// Checks the records that `producer` confirmed against the model.
///
/// Each flush enqueues its records in offset order. The first records of each
/// key come in offset order. Each sending message's record arrives, and
/// arrives no more often than the model allows.
pub(super) fn check_sends(script: &Script, model: &Model, producer: &Producer) -> Result<()> {
    for flush in producer.flushes() {
        ensure!(
            flush.is_sorted_by(|earlier, later| earlier < later),
            "a flush enqueued {flush:?}, not in offset order"
        );
    }
    let confirmed = producer.confirmed();
    let mut counts = BTreeMap::<usize, usize>::new();
    let mut latest = [None; KEYS as usize];
    for index in confirmed.iter().copied().map(usize::from) {
        let Some(&(key, _)) = script.messages.get(index) else {
            bail!("the producer confirmed the record of no message {index}");
        };
        let key = usize::from(key);
        let count = counts.entry(index).or_default();
        *count += 1;
        if *count == 1 {
            ensure!(
                latest[key] < Some(index),
                "key {key}: the record of message {index} came after a later one in {confirmed:?}"
            );
            latest[key] = Some(index);
        }
    }
    ensure!(
        counts.keys().eq(model.sends.keys()),
        "the producer confirmed {confirmed:?}, model {:?}",
        model.sends
    );
    for ((index, count), allowed) in counts.iter().zip(model.sends.values()) {
        ensure!(
            count <= allowed,
            "the record of message {index} arrived {count} times in {confirmed:?}"
        );
    }
    Ok(())
}

/// Checks the stored count of `key` against the model: each index of the
/// model once, a `replayable` index at most as often as it allows, and no
/// other index.
pub(super) fn check_count(
    key: usize,
    stored: Option<Value>,
    list: &BTreeSet<usize>,
    replayable: &BTreeMap<usize, usize>,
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
        let allowed = replayable.get(&index).copied().unwrap_or(1);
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
/// - Each checkpoint followed the sent records of the key's earlier messages.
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
            committed.iter().any(|&(done, ..)| done == index),
            "message {index}: no mid-handler checkpoint returned Ok"
        );
    }
    let confirmed = leaf.producer.confirmed();
    for &(index, _, sent) in committed.iter() {
        let key = script.messages[index].0;
        let earlier =
            (model.sends.keys()).filter(|&&by| by < index && script.messages[by].0 == key);
        for &by in earlier {
            ensure!(
                confirmed[..sent].contains(&u8::try_from(by)?),
                "message {index}: its checkpoint returned before the record of message {by}"
            );
        }
    }
    let log = leaf.dedup.recorded();
    let log = log.lock();
    let whole = committed
        .iter()
        .filter(|&&(index, ..)| script.messages[index].1 == Step::Checkpoint);
    for &(index, records, _) in whole {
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
