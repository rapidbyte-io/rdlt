//! The rows a stream's table must hold after a phase, as groups: a merge stream's table holds one
//! row of each key, which may be the last of any partition's rows of that key.

#[cfg(test)]
mod tests;

use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};

use rdlt_connector::ReadMode;
use rdlt_engine::WriteMode;

use super::expected::{self, Chance};
use crate::destination::{completions, completions_through};
use crate::seed::Seed;
use crate::workload::{Relaxed, Rewritten, Row, SimStream, Switch};
use crate::world::World;

/// Rows a table must hold `count` times in all, any of `rows` each time, or where `at_most`, no
/// more often.
#[derive(Clone, Debug)]
pub(super) struct Group {
    pub(super) rows: Vec<Row>,
    pub(super) count: usize,
    pub(super) at_most: bool,
}

/// The groups of rows `stream`'s table holds after `phase`, as the model has them and as an
/// operator left the stream (`relaxed`), each held at most as often where the phase `stopped`
/// short: for a merge stream, one row of each key the policy keeps; otherwise each row the
/// filter and the policy keep, as often as the table holds it.
///
/// A row the policy perhaps drops is held at most as often.
pub(super) fn groups(
    world: &World,
    (stream, relaxed): (&SimStream, Relaxed),
    phase: usize,
    stopped: bool,
    seed: Seed,
) -> Vec<Group> {
    if stream.write == WriteMode::Merge {
        return merged(stream, relaxed, phase, stopped);
    }
    let mut counts: BTreeMap<String, Group> = BTreeMap::new();
    let loaded = loaded(world, (stream, relaxed), phase, stopped, seed);
    for row in loaded.into_iter().filter(|row| stream.reshaping.keeps(row)) {
        let dropped = expected::dropped(stream, &row);
        if dropped != Chance::Surely {
            let group = counts.entry(expected::ident(&row)).or_insert(Group {
                rows: vec![row],
                count: 0,
                at_most: stopped || dropped == Chance::Perhaps,
            });
            group.count += 1;
        }
    }
    counts.into_values().collect()
}

/// The rows a stream that does not merge loaded by `phase`, each as often as its table holds it:
/// each phase's that it reads in full, as often as its full reads completed and once more for a
/// full read an incremental one ended ([`taken_on`]), and the rows each phase that it reads
/// incrementally seals, once; none before a reset with its tables.
///
/// Where the phase `stopped` short, a full read may be in progress, and a replaced table may still
/// hold an earlier phase's rows.
fn loaded(
    world: &World,
    (stream, relaxed): (&SimStream, Relaxed),
    phase: usize,
    stopped: bool,
    seed: Seed,
) -> Vec<Row> {
    if let Some(anew) = relaxed.rewritten {
        return rewritten(world, (stream, relaxed, anew), phase, stopped);
    }
    if stream.write == WriteMode::Replace {
        return if stopped {
            (0..=phase).flat_map(|done| stream.all_rows(done)).collect()
        } else {
            stream.all_rows(phase)
        };
    }
    let mut loaded = Vec::new();
    for done in relaxed.reset.unwrap_or(0)..=phase {
        let rows = landing(stream, relaxed, done);
        if stream.reads[done] != ReadMode::Full {
            loaded.extend(rows);
            continue;
        }
        let unfinished = taken_on(world, (stream, relaxed), done, stopped && done == phase);
        let copies = completions(world, &stream.name, done) + usize::from(unfinished);
        assert!(
            copies > 0 || done < phase,
            "seed {seed}: stream {} never completed",
            stream.name
        );
        loaded.extend(std::iter::repeat_n(rows, copies).flatten());
    }
    loaded
}

/// The rows the table of `stream`, written anew as `rewritten` says, holds by `phase`, as an
/// operator left it (`relaxed`): the rows each phase it reads incrementally seals, once, and its
/// full reads in the order they completed, each written as the session whose commit completed it
/// wrote the stream: those of sessions no newer than the switch's as drawn, those since anew, a
/// replace leaving its phase's rows alone and an append adding a copy of them; none before a reset
/// with its tables.
///
/// Where the phase `stopped` short, a read in progress may have appended the phase's rows.
fn rewritten(
    world: &World,
    (stream, relaxed, rewritten): (&SimStream, Relaxed, Rewritten),
    phase: usize,
    stopped: bool,
) -> Vec<Row> {
    let mut table = Vec::new();
    for done in relaxed.reset.unwrap_or(0)..=phase {
        if stream.reads[done] != ReadMode::Full {
            table.extend(landing(stream, relaxed, done));
            continue;
        }
        let completed = completions(world, &stream.name, done);
        let before = match done.cmp(&rewritten.switch.phase) {
            Ordering::Less => completed,
            Ordering::Equal => {
                completions_through(world, &stream.name, done, rewritten.switch.epoch)
            }
            Ordering::Greater => 0,
        };
        for (reads, write) in [
            (before, stream.write),
            (completed - before, rewritten.write),
        ] {
            for _ in 0..reads {
                if write == WriteMode::Replace {
                    table = stream.all_rows(done);
                } else {
                    table.extend(landing(stream, relaxed, done));
                }
            }
        }
    }
    if stopped {
        table.extend(stream.all_rows(phase));
    }
    table
}

/// Checks that no stream read in full in `phase` completed its read more often than its
/// pipeline's runs `started` in the phase, nor, where the seed has neither faults nor
/// disruptions, less often than its runs of the phase's convergence `succeeded`, each by phase
/// and pipeline: a run reads each of its streams in full once at most, whatever its attempts, so
/// a read completed twice in one run lands a copy no run asked for, and a run that succeeded read
/// each to its end.
///
/// A stream a reset raced the runs of in the phase, as an operator left it (`relaxed`), may
/// complete one read more: a run it raced reads it in full again once the reset ends the read it
/// had completed. One an operator read incrementally part way through the phase completes no read
/// after, so it completes as many as its pipeline's runs succeeded by then at least, unless a
/// refusal had it read in full again.
pub(super) fn check_completed(
    world: &World,
    (started, succeeded, relaxed): (&[Vec<u64>], &[Vec<u64>], &[Relaxed]),
    phase: usize,
    seed: Seed,
) {
    let (pipelines, features) = (world.workload.pipelines, world.workload.features);
    let settled = !(features.faults || features.disruptions);
    for (index, stream) in world.workload.streams.iter().enumerate() {
        if stream.reads[phase] != ReadMode::Full {
            continue;
        }
        let completed = completions(world, &stream.name, phase);
        let pipeline = index % pipelines;
        let (runs, finished) = (started[phase][pipeline], succeeded[phase][pipeline]);
        let incremental = relaxed[index]
            .incremental
            .filter(|incremental| incremental.switch.phase == phase && !incremental.refused);
        let least = if settled {
            incremental.map_or(finished, |incremental| incremental.succeeded)
        } else {
            0
        };
        let most = runs + u64::from(relaxed[index].raced == Some(phase));
        assert!(
            u64::try_from(completed).is_ok_and(|completed| (least..=most).contains(&completed)),
            "seed {seed}: stream {} ({:?}) completed {completed} full reads in phase {phase}, \
             not {least} to {most}: its pipeline started {runs} runs there, {finished} of which \
             succeeded",
            stream.name,
            stream.write,
        );
    }
}

/// A merge key's identity: its key and, for a key spanning two columns, its tag.
type Identity = (i64, Option<String>);

/// The last phase in which rows of a key landed, and each partition's last of them.
struct Latest {
    phase: usize,
    /// By partition.
    rows: BTreeMap<i64, Row>,
}

/// What had landed of a workload's streams in a phase: each as an operator had left it, and how
/// many of its full reads had completed.
#[derive(Clone, Debug)]
pub(super) struct Landed {
    relaxed: Vec<Relaxed>,
    completed: Vec<usize>,
}

impl Landed {
    /// What had landed of `world`'s streams in `phase` by now, as `relaxed` leaves them.
    pub(super) fn now(world: &World, relaxed: &[Relaxed], phase: usize) -> Self {
        let streams = world.workload.streams.iter();
        Self {
            relaxed: relaxed.to_vec(),
            completed: streams
                .map(|stream| completions(world, &stream.name, phase))
                .collect(),
        }
    }
}

/// The rows of `world`'s stream `index` that landed in `phase` since `before`, or in all of it
/// where there is none, as an operator left it (`relaxed`), each as often: every row of each full
/// read completed since, and those its incremental reads sealed since.
///
/// Where the phase `stopped` short, a full read may be in progress too; where an operator read the
/// stream incrementally part way ([`taken_on`]), or its runs since left a read part way the other
/// way ([`left_anew`]), the full read left so, each beside the other.
pub(super) fn landed(
    world: &World,
    (index, relaxed): (usize, Relaxed),
    phase: usize,
    stopped: bool,
    before: Option<&Landed>,
) -> Vec<Row> {
    let stream = &world.workload.streams[index];
    if stream.reads[phase] == ReadMode::Full {
        let completed = before.map_or(0, |landed| landed.completed[index]);
        let copies = completions(world, &stream.name, phase).saturating_sub(completed);
        // A full read an incremental read ended before `before` landed there.
        let earlier = before.is_some_and(|landed| landed.relaxed[index].incremental.is_some());
        let unfinished = if earlier {
            stopped
        } else {
            taken_on(world, (stream, relaxed), phase, stopped)
        };
        let left = left_anew(world, (index, relaxed), phase, before);
        let copies = copies + usize::from(unfinished) + usize::from(left);
        return std::iter::repeat_n(stream.all_rows(phase), copies)
            .flatten()
            .collect();
    }
    let Some(before) = before else {
        return landing(stream, relaxed, phase);
    };
    let partitions = 0..stream.partitions.len();
    partitions
        .flat_map(|partition| {
            let from = stream.sealed(partition, phase, before.relaxed[index]);
            let to = stream.sealed(partition, phase, relaxed);
            let rows = stream
                .rows(partition, phase)
                .get(from..to)
                .unwrap_or_default();
            rows.iter().cloned()
        })
        .collect()
}

/// Whether the runs of `phase` since what had landed `before`, or in all of it where there is
/// none, left a read of `world`'s stream `index` part way the other way, as an operator left it
/// (`relaxed`): it was written anew since, and the read it found left part way stayed so.
pub(super) fn left_anew(
    world: &World,
    (index, relaxed): (usize, Relaxed),
    phase: usize,
    before: Option<&Landed>,
) -> bool {
    let Some(rewritten) = relaxed.rewritten else {
        return false;
    };
    let earlier = before.is_some_and(|landed| landed.relaxed[index].rewritten.is_some());
    let stream = &world.workload.streams[index].name;
    rewritten.switch.phase == phase && !earlier && still_left(world, stream, rewritten.switch)
}

/// Whether a full read of `stream` that no completion counts landed rows in `phase`, as an
/// operator left it (`relaxed`): the full read an incremental read met left part way, where it
/// stayed so and no refusal had it read in full again; else one in progress where the phase
/// `stopped` short.
fn taken_on(
    world: &World,
    (stream, relaxed): (&SimStream, Relaxed),
    phase: usize,
    stopped: bool,
) -> bool {
    let incremental = relaxed
        .incremental
        .filter(|incremental| !incremental.refused && incremental.switch.phase == phase);
    match incremental {
        Some(incremental) => still_left(world, &stream.name, incremental.switch),
        None => stopped,
    }
}

/// Whether the full read of `stream` an operator found left part way as it made `switch` stayed
/// so once the switch's sessions were over: no commit of theirs on its way then completed it.
pub(super) fn still_left(world: &World, stream: &str, switch: Switch) -> bool {
    completions_through(world, stream, switch.phase, switch.epoch) == switch.completed
}

/// The rows of `stream` that land in `phase`, as an operator left it (`relaxed`), each once:
/// every row of a phase read in full, and those its incremental reads seal.
pub(super) fn landing(stream: &SimStream, relaxed: Relaxed, phase: usize) -> Vec<Row> {
    let partitions = 0..stream.partitions.len();
    partitions
        .flat_map(|partition| stream.landing(partition, phase, relaxed).iter().cloned())
        .collect()
}

/// One group for each key of a merge stream: the last row the policy keeps of each partition's
/// rows of the key that landed in the last phase that landed any, as partitions race to merge a
/// key they share; none before a reset with its tables.
///
/// Where the phase `stopped` short, or the policy perhaps drops a row of the key, it is any row
/// of the key landed so far, at most once.
fn merged(stream: &SimStream, relaxed: Relaxed, phase: usize, stopped: bool) -> Vec<Group> {
    let mut keys: BTreeMap<Identity, Latest> = BTreeMap::new();
    let mut every: BTreeMap<Identity, Vec<Row>> = BTreeMap::new();
    let mut uncertain: BTreeSet<Identity> = BTreeSet::new();
    for landed in relaxed.reset.unwrap_or(0)..=phase {
        for row in landing(stream, relaxed, landed) {
            let dropped = expected::dropped(stream, &row);
            if dropped == Chance::Surely {
                continue;
            }
            let Some(key) = row.key else { continue };
            let identity = (key, row.tag.clone());
            if dropped == Chance::Perhaps {
                uncertain.insert(identity.clone());
            }
            every.entry(identity.clone()).or_default().push(row.clone());
            let latest = keys.entry(identity).or_insert(Latest {
                phase: landed,
                rows: BTreeMap::new(),
            });
            if latest.phase != landed {
                latest.phase = landed;
                latest.rows.clear();
            }
            latest.rows.insert(row.partition, row);
        }
    }
    keys.into_iter()
        .map(|(identity, latest)| {
            if stopped || uncertain.contains(&identity) {
                Group {
                    rows: every.remove(&identity).unwrap_or_default(),
                    count: 1,
                    at_most: true,
                }
            } else {
                Group {
                    rows: latest.rows.into_values().collect(),
                    count: 1,
                    at_most: false,
                }
            }
        })
        .collect()
}
