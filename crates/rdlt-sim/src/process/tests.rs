use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use rdlt_connector::{CommitKey, CommitMeta, OpenContext, PipelineId, SegmentSet};

use super::{Installed, Spawning};
use crate::canary::Canary;
use crate::destination::landed;
use crate::network::{Serving, options};
use crate::rng::SplitMix64;
use crate::seed::{Seed, run};
use crate::world::{FaultPoint, World};

/// A check of `source` until one is answered with something other than a transient failure, at
/// most a hundred, 20 ms apart: the first may still meet a process that ended.
async fn answered(source: &dyn rdlt_connector::Source) -> rdlt_connector::Result<()> {
    for _ in 0..100 {
        match source.check().await {
            Err(error) if error.kind() == rdlt_connector::ConnectorErrorKind::Transient => {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            answer => return answer,
        }
    }
    Err(rdlt_connector::ConnectorError::internal(
        "every check failed transiently",
    ))
}

#[test]
fn a_played_source_serves_and_is_played_again_once_it_is_killed() {
    let (first, again, played) = run(Seed::new(1), |_env| async move {
        let mut rng = SplitMix64::new(7);
        let name = "played-killed";
        let registered = World::register(name, &mut rng);
        let canary = Canary::of(name);
        let options = options(&mut rng, rdlt_wire::Limits::default());
        let spawning = Spawning::new(Seed::new(1), &options, &canary, Serving::Rows);
        let source = spawning.source(&canary.config()).await;
        let first = tokio::time::timeout(Duration::from_secs(60), source.check()).await;
        spawning.sides[0].kills.kill();
        // The killed process ends before the next call is made.
        tokio::time::sleep(Duration::from_millis(10)).await;
        let again = tokio::time::timeout(Duration::from_secs(60), answered(&*source)).await;
        let played = spawning.sides[0].script.played();
        drop(source);
        drop(registered);
        (first, again, played)
    });
    first
        .expect("bounded")
        .expect("the played source serves its check");
    again
        .expect("bounded")
        .expect("the source played again serves it");
    assert_eq!(played, 2);
}

#[test]
fn a_played_socket_carries_a_call_and_its_answer_after_a_while() {
    let took = run(Seed::new(8), |_env| async move {
        let mut rng = SplitMix64::new(19);
        let name = "played-carrying";
        let registered = World::register(name, &mut rng);
        let canary = Canary::of(name);
        let options = options(&mut rng, rdlt_wire::Limits::default());
        let spawning = Spawning::new(Seed::new(8), &options, &canary, Serving::Rows);
        let source = spawning.source(&canary.config()).await;
        let bound = Duration::from_secs(60);
        let mut took = Vec::new();
        for _ in 0..8 {
            let began = tokio::time::Instant::now();
            tokio::time::timeout(bound, source.check())
                .await
                .expect("bounded")
                .expect("the played source serves its check");
            took.push(began.elapsed());
        }
        drop(source);
        drop(registered);
        took
    });
    // Each call and its answer cross the socket after a while, which is none now and then.
    assert!(
        took.iter().any(|took| !took.is_zero()),
        "every check took no time: {took:?}"
    );
}

#[test]
fn a_played_destination_killed_as_its_commit_waits_ends_the_commit_with_it() {
    let (answered, landed) = run(Seed::new(7), |_env| async move {
        let mut rng = SplitMix64::new(17);
        let name = "played-killed-committing";
        let registered = World::register(name, &mut rng);
        let world = Arc::clone(registered.world());
        let canary = Canary::of(name);
        let options = options(&mut rng, rdlt_wire::Limits::default());
        let spawning = Spawning::new(Seed::new(7), &options, &canary, Serving::Rows);
        let destination = spawning.destination(&canary.config()).await;
        let pipeline = PipelineId::parse("killed").unwrap();
        let context = OpenContext {
            pipeline: pipeline.clone(),
        };
        let bound = Duration::from_secs(60);
        let mut opened = tokio::time::timeout(bound, destination.open(&context))
            .await
            .expect("bounded")
            .expect("the played destination opens");
        let meta = CommitMeta {
            key: CommitKey {
                epoch: opened.epoch,
                seq: 1,
            },
            after: opened.landed.as_ref().map(|landed| landed.key),
            segments: SegmentSet::new(),
            abandoned: SegmentSet::new(),
            state_delta: Vec::new(),
            finish_generations: Vec::new(),
            child_tables: Vec::new(),
            drop_tables: Vec::new(),
        };
        // The commit waits a second before it lands; its process is killed a tenth in.
        world.delay_at(FaultPoint::CommitBefore, Duration::from_secs(1));
        let kill = async {
            tokio::time::sleep(Duration::from_millis(100)).await;
            spawning.sides[1].kills.kill();
        };
        let committing = tokio::time::timeout(bound, opened.session.commit(&meta));
        let (answered, ()) = tokio::join!(committing, kill);
        // Long past when the commit would have landed.
        tokio::time::sleep(Duration::from_secs(5)).await;
        let landed = landed(&world, &pipeline);
        drop((opened, destination));
        drop(registered);
        (answered, landed)
    });
    let error = answered
        .expect("bounded")
        .expect_err("a killed process answers no commit");
    assert_eq!(
        error.kind(),
        rdlt_connector::ConnectorErrorKind::Transient,
        "{error}"
    );
    assert_eq!(
        landed, None,
        "a commit under way landed after its process was killed"
    );
}

#[test]
fn a_stalled_source_is_lost_and_the_one_played_next_serves() {
    let (lost, again, played) = run(Seed::new(2), |_env| async move {
        let mut rng = SplitMix64::new(9);
        let name = "played-stalled";
        let registered = World::register(name, &mut rng);
        let canary = Canary::of(name);
        let options = options(&mut rng, rdlt_wire::Limits::default());
        let spawning = Spawning::new(Seed::new(2), &options, &canary, Serving::Rows);
        let source = spawning.source(&canary.config()).await;
        spawning.sides[0].script.stall(true);
        // A stalled process answers nothing: the host loses it once its heartbeats go unanswered.
        let lost = tokio::time::timeout(Duration::from_secs(60), source.check()).await;
        // Held past twice the host's patience, so the host has lost it, whatever ended the check.
        let patience = options.heartbeat.saturating_mul(options.missed.get());
        tokio::time::sleep(patience.saturating_mul(2)).await;
        spawning.sides[0].script.stall(false);
        let again = tokio::time::timeout(Duration::from_secs(60), answered(&*source)).await;
        let played = spawning.sides[0].script.played();
        drop(source);
        drop(registered);
        (lost, again, played)
    });
    let lost = lost
        .expect("bounded")
        .expect_err("a stalled process answers nothing");
    assert_eq!(
        lost.kind(),
        rdlt_connector::ConnectorErrorKind::Transient,
        "{lost}"
    );
    again
        .expect("bounded")
        .expect("the source played next serves");
    assert_eq!(played, 2);
}

#[test]
fn a_played_process_ends_with_the_connector_placed_in_it() {
    let alive = run(Seed::new(3), |_env| async move {
        let mut rng = SplitMix64::new(11);
        let name = "played-ended";
        let registered = World::register(name, &mut rng);
        let canary = Canary::of(name);
        let options = options(&mut rng, rdlt_wire::Limits::default());
        let spawning = Spawning::new(Seed::new(3), &options, &canary, Serving::Rows);
        let source = spawning.source(&canary.config()).await;
        tokio::time::timeout(Duration::from_secs(60), source.check())
            .await
            .expect("bounded")
            .expect("it serves");
        drop(source);
        // Its process lingers 300 ms at most once stopped; its tasks end with it.
        tokio::time::sleep(Duration::from_secs(1)).await;
        let alive = tokio::runtime::Handle::current()
            .metrics()
            .num_alive_tasks();
        drop(registered);
        alive
    });
    assert_eq!(
        alive, 0,
        "a played process outlived the connector placed in it"
    );
}

#[test]
fn a_played_connector_serves_however_it_is_installed() {
    let installs = [
        (4, Installed::Binary, "rdlt-connector-sim"),
        (
            5,
            Installed::Directory,
            "rdlt-connector-sim/bin/rdlt-connector",
        ),
    ];
    for (seed, installed, launched) in installs {
        let (launchers, source, destination) = run(Seed::new(seed), |_env| async move {
            let mut rng = SplitMix64::new(13);
            let name = format!("played-installed-{seed}");
            let registered = World::register(&name, &mut rng);
            let canary = Canary::of(&name);
            let options = options(&mut rng, rdlt_wire::Limits::default());
            let spawning =
                Spawning::installed(Seed::new(seed), &options, &canary, Serving::Rows, installed);
            let launchers = spawning
                .sides
                .each_ref()
                .map(|side| side.local.resolve(&side.reference));
            let source = spawning.source(&canary.config()).await;
            let destination = spawning.destination(&canary.config()).await;
            let bound = Duration::from_secs(60);
            let checked = (
                tokio::time::timeout(bound, source.check()).await,
                tokio::time::timeout(bound, destination.check()).await,
            );
            drop((source, destination));
            drop(registered);
            (launchers, checked.0, checked.1)
        });
        for found in launchers {
            let found = found.expect("the host finds what it launches");
            assert!(
                found.ends_with(Path::new(launched)),
                "{installed:?}: {found:?}"
            );
        }
        source
            .expect("bounded")
            .unwrap_or_else(|error| panic!("{installed:?}: the source serves its check: {error}"));
        destination.expect("bounded").unwrap_or_else(|error| {
            panic!("{installed:?}: the destination serves its check: {error}")
        });
    }
}

#[test]
fn a_directory_connector_is_found_by_its_id_in_the_connector_directory() {
    let launchers = run(Seed::new(6), |_env| async move {
        let mut rng = SplitMix64::new(15);
        let canary = Canary::of("played-found");
        let options = options(&mut rng, rdlt_wire::Limits::default());
        let spawning = Spawning::installed(
            Seed::new(6),
            &options,
            &canary,
            Serving::Changes,
            Installed::Directory,
        );
        spawning.sides.each_ref().map(|side| {
            assert_eq!(side.reference.path, None, "named by its id alone");
            side.local.resolve(&side.reference)
        })
    });
    let launched = [
        "rdlt-connector-changes/bin/rdlt-connector",
        "rdlt-connector-sim/bin/rdlt-connector",
    ];
    for (found, launched) in launchers.into_iter().zip(launched) {
        let found = found.expect("the host finds the tree by the id's last segment");
        assert!(found.ends_with(Path::new(launched)), "{found:?}");
    }
}
