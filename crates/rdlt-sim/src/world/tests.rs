use std::collections::{BTreeMap, BTreeSet};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;
use std::time::Duration;

use rdlt_connector::{ConnectorErrorKind, IdentifierChars};

use super::pushes::{Largest, Pushes};
use super::{Disruption, FaultPoint, World, capabilities};
use crate::rng::SplitMix64;
use crate::seed::{Seed, run};
use crate::swarm::Features;

#[test]
fn some_destinations_cannot_add_columns_until_granted() {
    let drawn: Vec<_> = (0..300)
        .map(|seed| capabilities(&mut SplitMix64::new(seed), Features::ALL))
        .collect();
    assert!(drawn.iter().any(|caps| !caps.schema_changes.add_column));
    let unset = Features {
        settings: false,
        ..Features::ALL
    };
    for seed in 0..100 {
        let caps = capabilities(&mut SplitMix64::new(seed), unset);
        assert!(caps.schema_changes.add_column);
    }
    let registered = World::register("granted", &mut SplitMix64::new(3));
    let world = registered.world();
    world.grant_add_column();
    assert!(world.capabilities().schema_changes.add_column);
    drop(registered);
}

#[test]
fn destinations_differ_in_identifier_rules() {
    let drawn: Vec<_> = (0..300)
        .map(|seed| capabilities(&mut SplitMix64::new(seed), Features::ALL))
        .collect();
    assert!(
        drawn
            .iter()
            .any(|caps| caps.identifiers.chars == IdentifierChars::Any)
    );
    assert!(
        drawn
            .iter()
            .any(|caps| caps.identifiers.reserved_table_prefixes.contains("s"))
    );
    assert!(
        drawn
            .iter()
            .any(|caps| caps.identifiers.reserved.contains("id"))
    );
    let plain = Features {
        identifiers: false,
        ..Features::ALL
    };
    for seed in 0..100 {
        let caps = capabilities(&mut SplitMix64::new(seed), plain);
        assert_eq!(caps.identifiers.chars, IdentifierChars::AsciiWord);
        assert!(caps.identifiers.reserved_table_prefixes.is_empty());
    }
}

#[test]
fn a_fault_is_transient_rate_limited_permanent_or_a_panic() {
    let name = "faults";
    let registered = World::register(name, &mut SplitMix64::new(3));
    let world = registered.world();
    world.set_faulty(true);
    let mut kinds = BTreeSet::new();
    for _ in 0..20_000 {
        let kind = match catch_unwind(AssertUnwindSafe(|| world.fault(FaultPoint::Writer))) {
            Err(_) => "panic",
            Ok(None) => continue,
            Ok(Some(error)) => match error.kind() {
                ConnectorErrorKind::Transient => "transient",
                ConnectorErrorKind::RateLimited => "rate limited",
                ConnectorErrorKind::Data => "permanent",
                other => panic!("an injected fault of kind {other:?}"),
            },
        };
        kinds.insert(kind);
    }
    drop(registered);
    assert_eq!(
        kinds,
        BTreeSet::from(["panic", "permanent", "rate limited", "transient"])
    );
}

#[test]
fn every_partition_s_cursor_together_stays_within_a_quarter_of_the_state_an_open_answers() {
    let limits = rdlt_wire::Limits {
        state_bytes: 1 << 20,
        ..rdlt_wire::Limits::default()
    };
    for partitions in [1_u64, 4, 64, 1_000] {
        let most = (0..300)
            .map(|seed| {
                super::Pressure::draw(&mut SplitMix64::new(seed), &limits, 4 << 20, partitions).pad
            })
            .max()
            .unwrap();
        let together = u64::try_from(most).unwrap() * partitions;
        assert!(together > 0, "{partitions} partitions press their cursors");
        assert!(
            together <= limits.state_bytes / 4,
            "{partitions}: {together}"
        );
    }
}

#[test]
fn a_world_leaves_the_registry_when_its_simulation_panics() {
    let name = "panicked";
    let unwound = catch_unwind(AssertUnwindSafe(|| {
        let _registered = World::register(name, &mut SplitMix64::new(3));
        assert!(World::named(name).is_some());
        panic!("the simulation fails");
    }));
    assert!(unwound.is_err());
    assert!(World::named(name).is_none());
}

#[test]
fn a_name_registered_twice_at_once_is_refused_and_keeps_its_first_world() {
    let name = "twice";
    let first = World::register(name, &mut SplitMix64::new(3));
    let again = catch_unwind(AssertUnwindSafe(|| {
        World::register(name, &mut SplitMix64::new(4))
    }));
    assert!(again.is_err());
    let named = World::named(name).expect("the first world stays registered");
    assert!(Arc::ptr_eq(&named, first.world()));
    drop(first);
    assert!(World::named(name).is_none());
}

/// How many of `calls` calls at `point` hang, with faults `faulty`.
fn hung(world: &Arc<World>, point: FaultPoint, faulty: bool, calls: usize) -> usize {
    let world = Arc::clone(world);
    run(Seed::new(3), move |_| async move {
        world.set_faulty(faulty);
        let mut hung = 0;
        for _ in 0..calls {
            let call = tokio::time::timeout(Duration::from_millis(1), world.hang(point)).await;
            hung += usize::from(call.is_err());
        }
        hung
    })
}

#[test]
fn a_bounded_call_now_and_then_hangs_where_faults_are_on_and_a_read_never_does() {
    let registered = World::register("hangs", &mut SplitMix64::new(3));
    let world = Arc::clone(registered.world());
    let commits = hung(&world, FaultPoint::CommitBefore, true, 20_000);
    assert!(
        (10..=100).contains(&commits),
        "{commits} of 20000 commits hung"
    );
    assert_eq!(hung(&world, FaultPoint::Read, true, 20_000), 0);
    assert_eq!(hung(&world, FaultPoint::CommitBefore, false, 20_000), 0);
    world.without_hangs();
    assert_eq!(hung(&world, FaultPoint::CommitBefore, true, 20_000), 0);
    drop(registered);
}

#[test]
fn a_point_a_test_names_hangs_every_call_there_faults_on_or_off() {
    let registered = World::register("hang-at", &mut SplitMix64::new(3));
    let world = Arc::clone(registered.world());
    world.hang_at(FaultPoint::Write);
    assert_eq!(hung(&world, FaultPoint::Write, false, 10), 10);
    assert_eq!(hung(&world, FaultPoint::Flush, false, 10), 0);
    drop(registered);
}

#[test]
fn a_disruption_lands_at_a_call_drawn_among_the_next_and_a_crash_holds_that_call() {
    let registered = World::register("landings", &mut SplitMix64::new(3));
    let world = Arc::clone(registered.world());
    let (landed_at, held) = run(Seed::new(3), move |_| async move {
        let mut landed_at = Vec::new();
        for _ in 0..1000 {
            // A stop lets the call it lands at go on.
            let landed = world.arm(Disruption::Stop, 10);
            let mut calls = 0;
            while !landed.is_cancelled() && calls <= 10 {
                world.hang(FaultPoint::Write).await;
                calls += 1;
            }
            landed_at.push(calls);
        }
        let landed = world.arm(Disruption::Crash, 1);
        let call = world.hang(FaultPoint::CommitAfter);
        let held = tokio::time::timeout(Duration::from_millis(1), call).await;
        // What a scenario armed and never landed lands nowhere after it.
        world.arm(Disruption::Crash, 1);
        world.disarm();
        let after = tokio::time::timeout(Duration::from_millis(1), world.hang(FaultPoint::Open));
        (
            landed_at,
            held.is_err() && landed.is_cancelled() && after.await.is_ok(),
        )
    });
    // Never before the run's first call, at any of the ten, each among the draws.
    let at: BTreeSet<usize> = landed_at.iter().copied().collect();
    assert_eq!(at, (1..=10).collect::<BTreeSet<usize>>(), "{landed_at:?}");
    assert!(held, "a crash let the call it landed at go on");
    drop(registered);
}

#[test]
fn some_placements_stall_where_faults_are_on_and_none_elsewhere() {
    let registered = World::register("stalls", &mut SplitMix64::new(3));
    let world = Arc::clone(registered.world());
    world.set_faulty(true);
    let stalled = (0..2_000).filter(|_| world.stalls()).count();
    assert!(
        (40..=200).contains(&stalled),
        "{stalled} of 2000 placements stalled"
    );
    world.set_faulty(false);
    assert_eq!((0..2_000).filter(|_| world.stalls()).count(), 0);
    drop(registered);
}

#[test]
fn pushes_count_the_largest_push_and_cursor_since_they_restarted() {
    let pushes = Pushes::default();
    drop(pushes.hold(10));
    let held = pushes.hold(4);
    pushes.cursor(2);
    assert_eq!(
        pushes.largest(),
        Largest {
            push: 10,
            cursor: 2
        }
    );
    pushes.restart();
    assert_eq!(pushes.largest(), Largest::default());
    drop((held, pushes.hold(3)));
    assert_eq!(pushes.largest().event(), 3);
    pushes.cursor(8);
    let largest = pushes.largest();
    assert_eq!(
        (largest.push, largest.event()),
        (3, 8),
        "a checkpoint's cursor is an event as a push is, not a push"
    );
}

#[test]
fn a_source_names_every_partition_unless_a_phase_churns_them() {
    let named = super::Named::default();
    assert!(named.names(0, 3) && named.naming().is_none());
    named.name(Some(BTreeMap::from([(1, BTreeSet::from([0]))])));
    assert!(
        named.names(0, 3),
        "a stream the naming leaves out is named whole"
    );
    assert!(named.names(1, 0) && !named.names(1, 1));
    named.name(Some(BTreeMap::from([(1, BTreeSet::new())])));
    assert!(
        !named.names(1, 0),
        "a stream may name none of its partitions"
    );
    named.name(None);
    assert!(named.names(1, 1));
}

#[tokio::test(start_paused = true)]
async fn a_churning_source_names_each_partition_since_it_last_began_to() {
    let ms = Duration::from_millis;
    let named = super::Named::default();
    let first = tokio::time::Instant::now();
    named.name(Some(BTreeMap::from([(0, BTreeSet::from([0, 1]))])));
    tokio::time::advance(ms(100)).await;
    let swapped = tokio::time::Instant::now();
    named.name(Some(BTreeMap::from([(0, BTreeSet::from([0, 2]))])));
    tokio::time::advance(ms(100)).await;
    named.name(Some(BTreeMap::from([(0, BTreeSet::from([0, 1, 2]))])));
    assert_eq!(
        named.since(),
        BTreeMap::from([
            ((0, 0), first),
            ((0, 1), tokio::time::Instant::now()),
            ((0, 2), swapped),
        ])
    );
    named.name(None);
    assert_eq!(named.since(), BTreeMap::new());
}
