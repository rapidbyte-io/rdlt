use std::collections::BTreeSet;
use std::panic::AssertUnwindSafe;

use rdlt_connector::{GenerationId, PipelineId, ReadMode};
use rdlt_engine::WriteMode;

use super::{check_completed, groups, merged};
use crate::destination::complete;
use crate::oracle::PIPELINES;
use crate::rng::SplitMix64;
use crate::seed::Seed;
use crate::swarm::Features;
use crate::workload::{PHASES, Relaxed, SimStream, Workload};
use crate::world::World;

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
}
