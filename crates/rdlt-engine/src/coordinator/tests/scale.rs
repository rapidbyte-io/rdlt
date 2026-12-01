//! What the coordinator's bookkeeping costs as a plan's partitions grow, and across replans.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use parking_lot::Mutex;
use rdlt_connector::{
    BoxFuture, Catalog, ConnectorError, Cursor, Headroom, Partition, PartitionId, PartitionPlan,
    PartitionSink, PartitionState, ReadMode, ReadRequest, Result, Source, StreamName, StreamState,
};

use super::{Setup, cursor, name, position, stream};
use crate::coordinator::delta::Collected;
use crate::coordinator::{Coordinator, Phases, Template};
use crate::partition::{ChangeMode, Progress};
use crate::plan::{DeleteMode, OnTruncate, WriteMode};

/// Partitions: as many as an attempt may read at once, enough that work comparing each with
/// every other takes seconds.
const MANY: usize = rdlt_connector::limits::MAX_PLAN_PARTITIONS;

/// Work on `MANY` partitions done in time linear in them takes well under this much of a
/// thread's CPU time.
const LINEAR: Duration = Duration::from_secs(2);

/// The CPU time this thread has spent, which the work measured takes whatever else the machine
/// runs: other processes lengthen its wall-clock time, not this.
fn cpu() -> Duration {
    let spent = rustix::time::clock_gettime(rustix::time::ClockId::ThreadCPUTime);
    let seconds = u64::try_from(spent.tv_sec).expect("a thread's time is positive");
    let nanos = u32::try_from(spent.tv_nsec).expect("nanoseconds below a second");
    Duration::new(seconds, nanos)
}

/// A source whose next plan names the partitions `plans` holds next.
struct Planning {
    plans: Mutex<Vec<Vec<String>>>,
    /// The phase every plan names, if any.
    phase: Option<u16>,
}

impl Source for Planning {
    fn check(&self) -> BoxFuture<'_, Result<()>> {
        Box::pin(async { Ok(()) })
    }

    fn discover(&self) -> BoxFuture<'_, Result<Catalog>> {
        Box::pin(async { Err(ConnectorError::internal("unused")) })
    }

    fn plan<'a>(
        &'a self,
        _stream: &'a StreamName,
        _state: &'a StreamState,
    ) -> BoxFuture<'a, Result<PartitionPlan>> {
        Box::pin(async move {
            let ids = self.plans.lock().remove(0);
            let mut plan = PartitionPlan::new(ids.iter().map(|id| partition(id)).collect());
            plan.phase = self.phase;
            Ok(plan)
        })
    }

    fn read(&self, _request: ReadRequest, _sink: PartitionSink) -> BoxFuture<'_, Result<()>> {
        Box::pin(async { Err(ConnectorError::internal("unused")) })
    }

    fn committed<'a>(
        &'a self,
        _stream: &'a StreamName,
        _cursors: &'a [(PartitionId, Cursor)],
    ) -> BoxFuture<'a, Result<Vec<PartitionId>>> {
        Box::pin(async { Ok(Vec::new()) })
    }
}

fn partition(id: &str) -> Partition {
    Partition::new(PartitionId::parse(id).unwrap())
}

fn ids(count: usize) -> Vec<String> {
    (0..count).map(|index| format!("p{index:08}")).collect()
}

/// A coordinator of one change stream read in phases, its partitions started by nothing, whose
/// source plans as `plans` say, following its source where `follow`.
async fn phased(plans: Vec<Vec<String>>, follow: bool) -> Coordinator {
    tracking(&["orders"], plans, follow).await
}

/// A coordinator of change streams named `names`, each read in phases, their partitions started
/// by nothing, whose source plans as `plans` say, stream by stream in each pass, following its
/// source where `follow`.
async fn tracking(names: &[&str], plans: Vec<Vec<String>>, follow: bool) -> Coordinator {
    let streams = names.iter().map(|name| phased_stream(name)).collect();
    let (mut coordinator, _) = Setup::new(streams, Vec::new()).coordinator().await;
    coordinator.parts.launcher = Box::new(|_| Ok(()));
    coordinator.parts.source = Arc::new(Planning {
        plans: Mutex::new(plans),
        phase: None,
    });
    coordinator.parts.follow = follow;
    coordinator
}

/// A change stream named `name`, read in phases.
fn phased_stream(name: &str) -> crate::coordinator::StreamRun {
    let mut changes = stream(WriteMode::Append, None, 0);
    changes.name = StreamName::new(name).unwrap();
    changes.phases = Some(Phases {
        phase: None,
        reading: BTreeMap::new(),
        committed: BTreeMap::new(),
        begun: None,
        settled: false,
        template: Template {
            table: 0,
            read: ReadMode::Cdc,
            on_demand: true,
            changes: Some(ChangeMode {
                merge: false,
                deletes: DeleteMode::Hard,
                truncates: OnTruncate::Apply,
                partial_updates: false,
            }),
            reset_retention: false,
            exclude: rdlt_connector::Exclusion::default(),
            stage: None,
        },
    });
    changes
}

/// `coordinator`, its stream begun in phase 1 with `MANY` partitions.
async fn begun_with_many() -> Coordinator {
    let mut coordinator = phased(Vec::new(), false).await;
    let plan = PartitionPlan::new(ids(MANY).iter().map(|id| partition(id)).collect()).phase(1);
    let started = cpu();
    coordinator.begin(0, 1, plan).unwrap();
    let elapsed = cpu().saturating_sub(started);
    assert!(elapsed < LINEAR, "beginning took {elapsed:?}");
    assert_eq!(coordinator.parts.partitions.len(), MANY);
    coordinator
}

#[tokio::test]
async fn beginning_a_phase_of_many_partitions_takes_linear_time() {
    let coordinator = begun_with_many().await;
    assert!(!coordinator.all_ended());
}

#[tokio::test]
async fn the_lag_of_many_partitions_is_kept_and_forgotten_in_linear_time() {
    let mut coordinator = begun_with_many().await;
    let started = cpu();
    for index in 0..MANY {
        coordinator.behind(index, 2, Headroom::default());
    }
    assert_eq!(
        coordinator.parts.log.lock().behind.get(&name()),
        Some(&(2 * u64::try_from(MANY).unwrap(), Headroom::default()))
    );
    let forgotten: BTreeSet<PartitionId> = ids(MANY)
        .iter()
        .map(|id| PartitionId::parse(id).unwrap())
        .collect();
    coordinator.forget_lag(0, Some(&forgotten));
    let elapsed = cpu().saturating_sub(started);
    assert!(elapsed < LINEAR, "keeping lag took {elapsed:?}");
    assert!(!coordinator.parts.log.lock().behind.contains_key(&name()));
}

#[tokio::test]
async fn positions_of_many_partitions_are_recorded_and_weighed_in_linear_time() {
    let mut coordinator = begun_with_many().await;
    let positions: BTreeMap<usize, PartitionState> = (0..MANY)
        .map(|index| (index, PartitionState::Cursor(cursor(1))))
        .collect();
    let started = cpu();
    coordinator.record_positions(&positions);
    coordinator.landed(&positions, false);
    // Recorded again where they stand, the positions move nothing.
    let delta: Vec<_> = ids(MANY)
        .iter()
        .map(|id| position(id, PartitionState::Cursor(cursor(1))))
        .collect();
    let collected = Collected {
        segments: rdlt_connector::SegmentSet::new(),
        positions,
        reported: BTreeMap::new(),
        streams: BTreeMap::new(),
        held: Vec::new(),
    };
    assert!(!coordinator.progresses(&collected, &delta));
    let elapsed = cpu().saturating_sub(started);
    assert!(elapsed < LINEAR, "recording positions took {elapsed:?}");
    let phases = coordinator.parts.streams[0].phases.as_ref().unwrap();
    assert_eq!(phases.committed.len(), MANY);
}

#[tokio::test]
async fn ending_many_partitions_is_counted_in_linear_time() {
    let mut coordinator = begun_with_many().await;
    let started = cpu();
    for index in 0..MANY {
        assert!(!coordinator.all_ended());
        coordinator.observe(Progress::Ended {
            partition: index,
            stopped: false,
        });
    }
    assert!(coordinator.all_ended());
    let elapsed = cpu().saturating_sub(started);
    assert!(elapsed < LINEAR, "ending took {elapsed:?}");
}

#[tokio::test(start_paused = true)]
async fn replans_naming_new_partitions_take_the_places_of_those_they_dropped() {
    const REPLANS: usize = 200;
    let plans = (0..REPLANS)
        .map(|replan| vec![format!("r{replan}")])
        .collect();
    let mut coordinator = phased(plans, true).await;
    for _ in 0..REPLANS {
        coordinator.replan().await.unwrap();
        // The partition the plan named reads to its end before the next plan.
        let reading: Vec<usize> = coordinator.parts.streams[0]
            .phases
            .as_ref()
            .unwrap()
            .reading
            .values()
            .copied()
            .filter(|index| !coordinator.parts.partitions[*index].ended)
            .collect();
        for partition in reading {
            coordinator.observe(Progress::Ended {
                partition,
                stopped: false,
            });
        }
    }
    assert!(
        coordinator.parts.partitions.len() <= 2,
        "{} partitions tracked",
        coordinator.parts.partitions.len()
    );
    let phases = coordinator.parts.streams[0].phases.as_ref().unwrap();
    assert!(phases.reading.len() <= 2, "{} read", phases.reading.len());
}

#[tokio::test(start_paused = true)]
async fn a_partition_read_again_takes_its_place_and_a_new_one_a_retired_place() {
    let plans = vec![
        vec!["a".to_owned(), "b".to_owned()],
        vec!["a".to_owned(), "c".to_owned()],
    ];
    let mut coordinator = phased(plans, true).await;
    let launched = Arc::new(Mutex::new(Vec::new()));
    let seen = Arc::clone(&launched);
    coordinator.parts.launcher = Box::new(move |job| {
        seen.lock()
            .push((job.partition.id().as_str().to_owned(), job.index));
        Ok(())
    });
    coordinator.replan().await.unwrap();
    // Both end with nothing sealed, so `b`'s place is free once the plan drops it.
    for partition in [0, 1] {
        coordinator.observe(Progress::Ended {
            partition,
            stopped: false,
        });
    }
    coordinator.replan().await.unwrap();
    let launched = launched.lock().clone();
    assert_eq!(
        launched,
        [
            ("a".to_owned(), 0),
            ("b".to_owned(), 1),
            ("a".to_owned(), 0),
            ("c".to_owned(), 1),
        ],
        "`a` read again routes to its writer; `c` takes `b`'s retired place"
    );
}

#[tokio::test(start_paused = true)]
async fn a_partition_read_again_waits_for_no_seal_of_another_stream_s_partition_of_its_id() {
    let plans = vec![vec!["p0".to_owned()]; 4];
    let mut coordinator = tracking(&["orders", "returns"], plans, true).await;
    let launched = Arc::new(Mutex::new(Vec::new()));
    let seen = Arc::clone(&launched);
    coordinator.parts.launcher = Box::new(move |job| {
        seen.lock().push((job.stream.to_string(), job.index));
        Ok(())
    });
    coordinator.replan().await.unwrap();
    // `returns`' p0 ends with nothing sealed, while `orders`' p0 reads on with a seal waiting.
    coordinator.observe(Progress::Ended {
        partition: 1,
        stopped: false,
    });
    let state = PartitionState::Cursor(cursor(1));
    coordinator.observe(Progress::Sealed(super::seal(0, 1, 1, state, None)));
    coordinator.replan().await.unwrap();
    let launched = launched.lock().clone();
    assert_eq!(
        launched,
        [
            ("orders".to_owned(), 0),
            ("returns".to_owned(), 1),
            ("returns".to_owned(), 1),
        ]
    );
}

#[tokio::test(start_paused = true)]
async fn a_replan_naming_the_recorded_phase_reads_on_and_one_naming_another_waits_for_it() {
    // The stream records phase 1; a plan naming none stays in it, as one naming it does.
    for (named, reads) in [(None, true), (Some(1), true), (Some(2), false)] {
        let mut coordinator = phased(Vec::new(), true).await;
        coordinator.parts.source = Arc::new(Planning {
            plans: Mutex::new(vec![vec!["a".to_owned()]]),
            phase: named,
        });
        let phases = coordinator.parts.streams[0].phases.as_mut().unwrap();
        phases.phase = Some(1);
        let launched = Arc::new(Mutex::new(Vec::new()));
        let seen = Arc::clone(&launched);
        coordinator.parts.launcher = Box::new(move |job| {
            seen.lock().push(job.partition.id().as_str().to_owned());
            Ok(())
        });
        coordinator.replan().await.unwrap();
        assert_eq!(!launched.lock().is_empty(), reads, "{named:?}");
    }
}
