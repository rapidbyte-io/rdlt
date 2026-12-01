use std::collections::{BTreeMap, BTreeSet};
use std::panic::AssertUnwindSafe;

use rdlt_connector::{Epoch, GenerationId, PipelineId, ReadMode};
use rdlt_engine::WriteMode;

use super::{Landed, check_completed, groups, landed, left_anew, merged};
use crate::destination::{complete, complete_by, completions};
use crate::oracle::PIPELINES;
use crate::rng::SplitMix64;
use crate::seed::Seed;
use crate::swarm::Features;
use crate::workload::{Incremental, PHASES, Relaxed, Rewritten, SimStream, Switch, Workload};
use crate::world::{Registered, World};

/// A merge stream whose partitions share keys, with rows in more than one partition.
fn shared() -> SimStream {
    (0..400)
        .flat_map(|seed| Workload::generate(&mut SplitMix64::new(seed), Features::ALL).streams)
        .find(|stream| {
            stream.write == WriteMode::Merge
                && stream.shared_keys
                && stream.partitions.iter().filter(|rows| rows[1] > 0).count() > 1
        })
        .expect("a merge stream sharing keys across partitions")
}

#[test]
fn a_shared_key_may_hold_the_last_row_of_any_partition_delivering_it_last() {
    let stream = shared();
    for group in merged(&stream, Relaxed::default(), 1, false) {
        assert_eq!(group.count, 1);
        let partitions: BTreeSet<i64> = group.rows.iter().map(|row| row.partition).collect();
        assert_eq!(partitions.len(), group.rows.len(), "one row per partition");
        let phases: BTreeSet<usize> = group.rows.iter().map(|row| row.delivered).collect();
        assert_eq!(
            phases.len(),
            1,
            "all delivered in the last phase with the key"
        );
        let keys: BTreeSet<_> = group.rows.iter().map(|row| (row.key, &row.tag)).collect();
        assert_eq!(keys.len(), 1, "all of one key");
    }
    assert!(
        merged(&stream, Relaxed::default(), 1, false)
            .iter()
            .any(|group| group.rows.len() > 1),
        "some key races across partitions"
    );
}

#[test]
fn a_phase_stopped_short_may_hold_any_row_of_a_key() {
    let stream = shared();
    let every: usize = merged(&stream, Relaxed::default(), 1, true)
        .iter()
        .map(|group| group.rows.len())
        .sum();
    let latest: usize = merged(&stream, Relaxed::default(), 1, false)
        .iter()
        .map(|group| group.rows.len())
        .sum();
    assert!(every >= latest);
    assert!(
        merged(&stream, Relaxed::default(), 1, true)
            .iter()
            .all(|group| group.count == 1)
    );
}

#[test]
fn a_run_that_succeeded_without_completing_its_full_read_fails_a_settled_seed() {
    let (registered, index) = (0..)
        .find_map(|seed| {
            let name = format!("completed-short-{seed}");
            let registered = World::register(&name, &mut SplitMix64::new(seed));
            let workload = &registered.world().workload;
            let settled = !(workload.features.faults || workload.features.disruptions);
            let appended = workload.streams.iter().position(|stream| {
                stream.reads[0] == ReadMode::Full && stream.write == WriteMode::Append
            })?;
            settled.then_some((registered, appended))
        })
        .expect("some settled seed appends a stream read in full");
    let world = registered.world();
    let pipeline = PipelineId::parse(PIPELINES[index % world.workload.pipelines]).unwrap();
    let name = world.workload.streams[index].name.clone();
    complete(world, &pipeline, (&name, 0), GenerationId(1));
    let seed = Seed::new(0);
    let relaxed = vec![Relaxed::default(); world.workload.streams.len()];
    // Two runs started and succeeded; the read of one of them completed.
    let mut started = vec![vec![0; world.workload.pipelines]; PHASES];
    started[0][index % world.workload.pipelines] = 2;
    let mut succeeded = vec![vec![0; world.workload.pipelines]; PHASES];
    succeeded[0][index % world.workload.pipelines] = 1;
    check_completed(world, (&started, &succeeded, &relaxed), 0, seed);
    succeeded[0][index % world.workload.pipelines] = 2;
    let checked =
        AssertUnwindSafe(|| check_completed(world, (&started, &succeeded, &relaxed), 0, seed));
    let caught = std::panic::catch_unwind(checked);
    assert!(
        caught.is_err(),
        "a run that succeeded without its full read passed"
    );
}

#[test]
fn a_stream_read_in_full_twice_by_one_run_fails_the_seed_though_the_model_holds_both_copies() {
    let (registered, index) = (0..)
        .find_map(|seed| {
            let name = format!("completed-twice-{seed}");
            let registered = World::register(&name, &mut SplitMix64::new(seed));
            let streams = &registered.world().workload.streams;
            let appended = streams.iter().position(|stream| {
                stream.reads[0] == ReadMode::Full
                    && stream.write == WriteMode::Append
                    && !stream.all_rows(0).is_empty()
            })?;
            Some((registered, appended))
        })
        .expect("some seed appends a stream read in full");
    let world = registered.world();
    let pipeline = PipelineId::parse(PIPELINES[index % world.workload.pipelines]).unwrap();
    let name = world.workload.streams[index].name.clone();
    // One run's read completed twice, under two generations.
    for generation in [GenerationId(1), GenerationId(2)] {
        complete(world, &pipeline, (&name, 0), generation);
    }
    let stream = &world.workload.streams[index];
    let seed = Seed::new(0);
    let copies = groups(world, (stream, Relaxed::default()), 0, false, seed);
    assert!(
        !copies.is_empty() && copies.iter().all(|group| group.count == 2),
        "the model holds each row as often as the reads completed"
    );
    let succeeded = vec![vec![0; world.workload.pipelines]; PHASES];
    let mut relaxed = vec![Relaxed::default(); world.workload.streams.len()];
    let mut started = vec![vec![0; world.workload.pipelines]; PHASES];
    started[0][index % world.workload.pipelines] = 2;
    check_completed(world, (&started, &succeeded, &relaxed), 0, seed);
    started[0][index % world.workload.pipelines] = 1;
    let checked =
        AssertUnwindSafe(|| check_completed(world, (&started, &succeeded, &relaxed), 0, seed));
    let caught = std::panic::catch_unwind(checked);
    assert!(caught.is_err(), "a read completed twice by one run passed");
    // A run a reset raced reads the stream in full again once the reset ends its read.
    relaxed[index].raced = Some(0);
    check_completed(world, (&started, &succeeded, &relaxed), 0, seed);
    // Once more, though the reset ended only one read: a copy no run asked for.
    complete(world, &pipeline, (&name, 0), GenerationId(3));
    let checked =
        AssertUnwindSafe(|| check_completed(world, (&started, &succeeded, &relaxed), 0, seed));
    let caught = std::panic::catch_unwind(checked);
    assert!(caught.is_err(), "a raced read completed twice more passed");
}

/// A world registered as `name` with a stream written as `write` and read in full in every
/// phase, with rows in each; the stream's index.
fn read_in_full(name: &str, write: WriteMode) -> (Registered, usize) {
    (0..)
        .find_map(|seed| {
            let registered = World::register(&format!("{name}-{seed}"), &mut SplitMix64::new(seed));
            let streams = &registered.world().workload.streams;
            let index = streams.iter().position(|stream| {
                stream.reads == [ReadMode::Full; PHASES]
                    && stream.write == write
                    && stream.drift.is_empty()
                    && !stream.all_rows(0).is_empty()
                    && !stream.all_rows(1).is_empty()
            })?;
            Some((registered, index))
        })
        .expect("some seed reads such a stream in full in every phase")
}

/// How often the groups `held` hold each row, by its identity.
fn counted(held: &[super::Group]) -> BTreeMap<String, usize> {
    held.iter()
        .map(|group| (super::expected::ident(&group.rows[0]), group.count))
        .collect()
}

/// How often the rows of `stream`'s `phases` are held by a table holding each phase's as often
/// as the list says.
fn copies(stream: &SimStream, phases: &[(usize, usize)]) -> BTreeMap<String, usize> {
    let mut copies = BTreeMap::new();
    for &(phase, times) in phases {
        let rows = stream.all_rows(phase);
        let kept = rows.iter().filter(|row| stream.reshaping.keeps(row));
        for row in kept.filter(|row| super::expected::dropped(stream, row) != super::Chance::Surely)
        {
            *copies.entry(super::expected::ident(row)).or_default() += times;
        }
    }
    copies
}

#[test]
fn a_stream_written_anew_holds_its_reads_each_as_the_session_that_completed_it_wrote_it() {
    let seed = Seed::new(0);
    // Completes a full read of `stream`, of the pipeline that loads it, in `phase`, by the commit
    // of a session of `epoch`.
    let completing = |world: &World, (index, name): (usize, &str), phase: usize, epoch: u64| {
        let pipeline = PipelineId::parse(PIPELINES[index % world.workload.pipelines]).unwrap();
        let read = u64::try_from(completions(world, name, phase)).unwrap();
        let generation = GenerationId(100 * u64::try_from(phase).unwrap() + read);
        complete_by(world, &pipeline, (name, phase), (generation, Epoch(epoch)));
    };
    let anew = |write, epoch| Relaxed {
        rewritten: Some(Rewritten {
            switch: Switch {
                phase: 1,
                epoch: Epoch(epoch),
                completed: 0,
            },
            write,
        }),
        ..Relaxed::default()
    };
    // Appended in the first phase and once in the second, then replaced there.
    let (registered, index) = read_in_full("appended-then-replaced", WriteMode::Append);
    let (world, stream) = (
        registered.world(),
        &registered.world().workload.streams[index],
    );
    for (phase, epoch) in [(0, 1), (1, 2), (1, 3)] {
        completing(world, (index, &stream.name), phase, epoch);
    }
    let replaced = anew(WriteMode::Replace, 2);
    let held = groups(world, (stream, replaced), 1, false, seed);
    assert_eq!(counted(&held), copies(stream, &[(1, 1)]));
    // Stopped short in the phase, a read in progress may have appended.
    let stopped = groups(world, (stream, replaced), 1, true, seed);
    assert!(stopped.iter().all(|group| group.at_most));
    assert_eq!(counted(&stopped), copies(stream, &[(1, 2)]));
    drop(registered);
    // Replaced in the first phase, then appended twice in the second.
    let (registered, index) = read_in_full("replaced-then-appended", WriteMode::Replace);
    let (world, stream) = (
        registered.world(),
        &registered.world().workload.streams[index],
    );
    for (phase, epoch) in [(0, 1), (1, 3), (1, 4)] {
        completing(world, (index, &stream.name), phase, epoch);
    }
    // Written anew before a read of the phase completed, so on what the first left.
    let held = groups(world, (stream, anew(WriteMode::Append, 2)), 1, false, seed);
    assert_eq!(counted(&held), copies(stream, &[(0, 1), (1, 2)]));
    // Written anew while the commit completing a replace of the phase, of a session as old as
    // the switch, as a run it crashed leaves, was on its way: its rows, and an append of them.
    let held = groups(world, (stream, anew(WriteMode::Append, 3)), 1, false, seed);
    assert_eq!(counted(&held), copies(stream, &[(1, 2)]));
}

#[test]
fn a_read_left_part_way_the_other_way_lands_beside_the_reads_only_where_the_runs_left_it() {
    // Appended from the second phase's newest session, the 2nd, after a read it completed.
    let switched = Relaxed {
        rewritten: Some(Rewritten {
            switch: Switch {
                phase: 1,
                epoch: Epoch(2),
                completed: 1,
            },
            write: WriteMode::Append,
        }),
        ..Relaxed::default()
    };
    // In a world registered as `name`, completes a read of the stream in phase 1 by each session of
    // `epochs` in turn; the copies `landed` has since the `snapshot`-th read, if any, and whether
    // the runs since left a read the other way.
    let landing = |name: &str, epochs: &[u64], snapshot: Option<usize>| {
        let (registered, index) = read_in_full(name, WriteMode::Replace);
        let world = registered.world();
        let stream = &world.workload.streams[index];
        let pipeline = PipelineId::parse(PIPELINES[index % world.workload.pipelines]).unwrap();
        let mut relaxed = vec![Relaxed::default(); world.workload.streams.len()];
        relaxed[index] = switched;
        let mut since = None;
        for (read, epoch) in epochs.iter().enumerate() {
            if snapshot == Some(read) {
                since = Some(Landed::now(world, &relaxed, 1));
            }
            let generation = GenerationId(u64::try_from(read).unwrap());
            complete_by(
                world,
                &pipeline,
                (&stream.name, 1),
                (generation, Epoch(*epoch)),
            );
        }
        let rows = stream.all_rows(1).len();
        let copies = landed(world, (index, switched), 1, false, since.as_ref()).len() / rows;
        (
            copies,
            left_anew(world, (index, switched), 1, since.as_ref()),
        )
    };
    // The reads completed, and the read the switch found left.
    assert_eq!(landing("left-anew", &[1, 3], None), (3, true));
    // Since the switch, the reads completed alone: the runs before it left the read.
    assert_eq!(landing("left-before", &[1, 3, 4], Some(2)), (1, false));
    // A commit of the switch's session on its way completed the read it found left, landing
    // before any of a newer session.
    assert_eq!(landing("left-completed", &[1, 2, 3], None), (3, false));
}

#[test]
fn a_full_read_an_incremental_read_took_on_lands_once_in_all() {
    let seed = Seed::new(0);
    let (registered, index) = read_in_full("taken-on", WriteMode::Append);
    let world = registered.world();
    let stream = &world.workload.streams[index];
    let pipeline = PipelineId::parse(PIPELINES[index % world.workload.pipelines]).unwrap();
    for (phase, generation) in [(0, 1), (1, 2)] {
        let completed = (GenerationId(generation), Epoch(1));
        complete_by(world, &pipeline, (&stream.name, phase), completed);
    }
    // Read incrementally from the second phase's second session on, after a read completed there.
    let taken_on = Relaxed {
        incremental: Some(Incremental {
            switch: Switch {
                phase: 1,
                epoch: Epoch(2),
                completed: 1,
            },
            succeeded: 1,
            refused: false,
        }),
        ..Relaxed::default()
    };
    let held = groups(world, (stream, taken_on), 1, false, seed);
    assert_eq!(counted(&held), copies(stream, &[(0, 1), (1, 2)]));
    // A commit of the switch's session on its way completed the read it found left.
    complete_by(
        world,
        &pipeline,
        (&stream.name, 1),
        (GenerationId(3), Epoch(2)),
    );
    let held = groups(world, (stream, taken_on), 1, false, seed);
    assert_eq!(counted(&held), copies(stream, &[(0, 1), (1, 2)]));
}

#[test]
fn a_stream_read_incrementally_part_way_completes_a_read_for_each_run_that_succeeded_before() {
    let (registered, index) = (0..)
        .find_map(|seed| {
            let name = format!("taken-on-settled-{seed}");
            let registered = World::register(&name, &mut SplitMix64::new(seed));
            let workload = &registered.world().workload;
            let settled = !(workload.features.faults || workload.features.disruptions);
            let appended = workload.streams.iter().position(|stream| {
                stream.reads[PHASES - 1] == ReadMode::Full && stream.write == WriteMode::Append
            })?;
            settled.then_some((registered, appended))
        })
        .expect("some settled seed appends a stream read in full in its last phase");
    let world = registered.world();
    let pipelines = world.workload.pipelines;
    let pipeline = PipelineId::parse(PIPELINES[index % pipelines]).unwrap();
    let name = world.workload.streams[index].name.clone();
    complete(world, &pipeline, (&name, 1), GenerationId(1));
    let seed = Seed::new(0);
    let mut started = vec![vec![0; pipelines]; PHASES];
    started[1][index % pipelines] = 3;
    let mut succeeded = vec![vec![0; pipelines]; PHASES];
    succeeded[1][index % pipelines] = 3;
    let taken_on = |succeeded| Incremental {
        switch: Switch {
            phase: 1,
            epoch: Epoch(1),
            completed: 1,
        },
        succeeded,
        refused: false,
    };
    // Three runs succeeded, the last two reading it incrementally: one completed read is all.
    let mut relaxed = vec![Relaxed::default(); world.workload.streams.len()];
    relaxed[index].incremental = Some(taken_on(1));
    check_completed(world, (&started, &succeeded, &relaxed), 1, seed);
    // Two succeeded before the switch, one of which completed no read.
    relaxed[index].incremental = Some(taken_on(2));
    let checked =
        AssertUnwindSafe(|| check_completed(world, (&started, &succeeded, &relaxed), 1, seed));
    let caught = std::panic::catch_unwind(checked);
    assert!(
        caught.is_err(),
        "a run that succeeded without its full read passed"
    );
}

#[test]
fn a_replace_read_in_full_again_once_refused_lands_as_its_reads_completed() {
    let (registered, index) = read_in_full("read-again", WriteMode::Replace);
    let world = registered.world();
    let stream = &world.workload.streams[index];
    let pipeline = PipelineId::parse(PIPELINES[index % world.workload.pipelines]).unwrap();
    // A read completed, and another the switch found left and the read in full again completed.
    complete_by(
        world,
        &pipeline,
        (&stream.name, 1),
        (GenerationId(1), Epoch(1)),
    );
    let switched = |refused| Relaxed {
        incremental: Some(Incremental {
            switch: Switch {
                phase: 1,
                epoch: Epoch(2),
                completed: 1,
            },
            succeeded: 0,
            refused,
        }),
        ..Relaxed::default()
    };
    let rows = stream.all_rows(1).len();
    let copies = |relaxed, stopped| landed(world, (index, relaxed), 1, stopped, None).len() / rows;
    // Before the refusal, the read left part way landed what it committed.
    assert_eq!(copies(switched(false), false), 2);
    complete_by(
        world,
        &pipeline,
        (&stream.name, 1),
        (GenerationId(2), Epoch(3)),
    );
    assert_eq!(copies(switched(true), false), 2);
    // Stopped short, a full read may be in progress again.
    assert_eq!(copies(switched(true), true), 3);
}
