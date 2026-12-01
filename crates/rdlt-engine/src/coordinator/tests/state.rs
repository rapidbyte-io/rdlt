//! The state a commit leaves: never more decoded than an open may answer, so a pipeline can open
//! again whatever it committed.

use std::collections::BTreeMap;
use std::io;

use rdlt_connector::wire::commit_bytes;
use std::sync::Arc;

use rdlt_connector::{
    CommitKey, CommitMeta, Cursor, Epoch, PartitionId, PartitionPlan, PartitionState,
    PipelineState, SegmentSet, StateChange, StateRecord,
};

use super::{Harness, Planned, Setup, bounded, ended, name, partition, phased, position, stream};
use crate::coordinator::{Coordinator, StreamRun};
use crate::error::codes;
use crate::partition::Progress;
use crate::plan::WriteMode;
use crate::stored::{MEASURES, StateLimits, Stored};

/// A cursor of `bytes` padding.
fn padded(bytes: usize) -> Cursor {
    Cursor::encode(1, &"x".repeat(bytes)).unwrap()
}

/// Runs one partition sealing a row at a cursor of `bytes` padding, under a budget whose
/// answers' share holds 64 KiB: how the attempt ended, and the commits that landed.
async fn sealing(bytes: usize) -> (Result<(), crate::error::Error>, usize) {
    let mut setup = Setup::new(
        vec![stream(WriteMode::Append, None, 1)],
        vec![partition("p0", false)],
    );
    setup.budget = 1 << 20;
    let (task, harness) = setup.start().await;
    harness.send(Progress::Started { partition: 0 });
    harness.seal(0, 1, 1, PartitionState::Cursor(padded(bytes)), None);
    harness.end(0, false);
    let outcome = ended(task).await;
    let commits = harness.commits.lock().len();
    (outcome, commits)
}

#[tokio::test(start_paused = true)]
async fn a_commit_whose_state_an_open_could_not_answer_is_refused_before_it_lands() {
    let (ended, commits) = sealing(32 << 10).await;
    ended.expect("state well within the bound commits");
    assert_eq!(commits, 1);
    let (ended, commits) = sealing(64 << 10).await;
    let refused = ended.expect_err("state beyond the bound is refused");
    assert_eq!(
        refused.code(),
        Some(codes::STATE_BYTES_EXCEEDED),
        "{refused}"
    );
    assert_eq!(commits, 0, "nothing of it was committed");
}

#[tokio::test(start_paused = true)]
async fn state_is_bounded_with_all_the_commits_before_it() {
    // Each of two partitions' cursors is within the bound alone, and the two are not.
    let mut setup = Setup::new(
        vec![stream(WriteMode::Append, None, 2)],
        vec![partition("p0", false), partition("p1", false)],
    );
    setup.budget = 1 << 20;
    setup.policy = crate::config::CommitPolicy::new(None, Some(1), None).unwrap();
    let (task, harness) = setup.start().await;
    for (partition, segment) in [(0, 1), (1, 2)] {
        harness.send(Progress::Started { partition });
        harness.seal(
            partition,
            segment,
            1,
            PartitionState::Cursor(padded(32 << 10)),
            None,
        );
        harness.end(partition, false);
    }
    let refused = ended(task).await.expect_err("the second commit is refused");
    assert_eq!(
        refused.code(),
        Some(codes::STATE_BYTES_EXCEEDED),
        "{refused}"
    );
    assert_eq!(harness.commits.lock().len(), 1, "the first landed");
}

/// The record of `id`'s done marker.
fn done(id: &str) -> StateRecord {
    let StateChange::Put(record) = position(id, PartitionState::Done) else {
        panic!("a position is put");
    };
    record
}

/// A commit of the first load whose state changes are `delta`.
fn committing(delta: Vec<StateChange>) -> CommitMeta {
    CommitMeta {
        key: CommitKey {
            epoch: Epoch(3),
            seq: 1,
        },
        after: None,
        segments: SegmentSet::new(),
        abandoned: SegmentSet::new(),
        state_delta: delta,
        finish_generations: Vec::new(),
        child_tables: Vec::new(),
        drop_tables: Vec::new(),
    }
}

/// A coordinator whose state holds `marker`, the done marker of a partition no plan names, held
/// to `limits`.
async fn marked(marker: &StateRecord, limits: StateLimits) -> (Coordinator, Harness) {
    let (mut coordinator, harness) = Setup::new(
        vec![stream(WriteMode::Append, None, 1)],
        vec![partition("p0", false)],
    )
    .coordinator()
    .await;
    let state = PipelineState::from_records(std::slice::from_ref(marker)).unwrap();
    coordinator.parts.done = crate::coordinator::DoneMarkers::from(&state);
    coordinator.parts.stored = Stored::of(std::slice::from_ref(marker), limits);
    (coordinator, harness)
}

/// Limits under which `marker` and `born` together pass what may be stored by a byte.
fn past_by_a_byte(marker: &StateRecord, born: &StateRecord, request: u64) -> StateLimits {
    let unlimited = StateLimits {
        stored: u64::MAX,
        request: u64::MAX,
    };
    let both = Stored::of(&[marker.clone(), born.clone()], unlimited).total();
    StateLimits {
        stored: both - 1,
        request,
    }
}

#[tokio::test(start_paused = true)]
async fn done_markers_make_room_for_state_and_never_for_new_child_tables() {
    let (marker, born) = (done("d0"), done("d1"));
    let limits = past_by_a_byte(&marker, &born, u64::MAX);
    let (coordinator, _harness) = marked(&marker, limits).await;
    let commit = || committing(vec![StateChange::Put(born.clone())]);
    // A new child table's record is refused as one; no marker goes for it.
    let mut meta = commit();
    let children = [(name(), born.key.clone())];
    let refused = coordinator.relieve(&mut meta, &children).unwrap_err();
    assert_eq!(
        refused.code(),
        Some(codes::CHILD_TABLES_EXCEEDED),
        "{refused}"
    );
    assert_eq!(meta.state_delta, commit().state_delta);
    // Any other record takes the marker's room, and the commit is admitted with its delete.
    let mut meta = commit();
    let (_, forgotten) = coordinator.relieve(&mut meta, &[]).unwrap();
    let d0 = PartitionId::parse("d0").unwrap();
    assert_eq!(forgotten, BTreeMap::from([(name(), vec![d0])]));
    assert_eq!(
        meta.state_delta.last(),
        Some(&StateChange::Delete(marker.key))
    );
}

/// A coordinator of `changes`, which starts no partition, whose state holds `marker` and is held
/// to `limits`, and whose source plans as `plans` say.
async fn pressed(
    changes: StreamRun,
    marker: &StateRecord,
    limits: StateLimits,
    plans: Vec<PartitionPlan>,
) -> (Coordinator, Harness) {
    let (mut coordinator, harness) = Setup::new(vec![changes], Vec::new()).coordinator().await;
    coordinator.parts.launcher = Box::new(|_| Ok(()));
    coordinator.parts.source = Arc::new(Planned::new(plans));
    let state = PipelineState::from_records(std::slice::from_ref(marker)).unwrap();
    coordinator.parts.done = crate::coordinator::DoneMarkers::from(&state);
    coordinator.parts.stored = Stored::of(std::slice::from_ref(marker), limits);
    (coordinator, harness)
}

/// Whether a commit of `born` beside the done marker `marker`, which only that marker's room
/// fits, is refused rather than made to fit by forgetting it.
fn keeps(coordinator: &Coordinator, marker: &StateRecord, born: &StateRecord) {
    let mut meta = committing(vec![StateChange::Put(born.clone())]);
    let relieved = coordinator.relieve(&mut meta, &[]);
    let refused = relieved.map(|(_, forgotten)| forgotten).unwrap_err();
    assert_eq!(
        refused.code(),
        Some(codes::STATE_BYTES_EXCEEDED),
        "{refused}"
    );
    assert!(
        !meta
            .state_delta
            .contains(&StateChange::Delete(marker.key.clone()))
    );
}

#[tokio::test(start_paused = true)]
async fn the_done_markers_of_partitions_the_plan_of_the_phase_named_stay_under_pressure() {
    let (marker, born) = (done("d0"), done("d1"));
    let limits = past_by_a_byte(&marker, &born, u64::MAX);
    // A phase the attempt begins: the plan that begins it names the done partition.
    let begun = PartitionPlan::new(vec![bounded("d0")]).phase(1);
    let (mut coordinator, _harness) = pressed(phased(&["s0"]), &marker, limits, Vec::new()).await;
    coordinator.begin(0, 1, begun).unwrap();
    keeps(&coordinator, &marker, &born);
    // A phase planned again that ends the stream's reads: the plan names the done partition.
    let settled = PartitionPlan::new(vec![bounded("d0")]);
    let (mut coordinator, _harness) =
        pressed(phased(&["s0"]), &marker, limits, vec![settled]).await;
    coordinator.advance_phases().await.unwrap();
    keeps(&coordinator, &marker, &born);
    // A following run's plan naming a phase not yet begun: the phase read still names it.
    let next = PartitionPlan::new(vec![bounded("n0")]).phase(1);
    let (mut coordinator, _harness) = pressed(phased(&["d0"]), &marker, limits, vec![next]).await;
    coordinator.parts.follow = true;
    coordinator.replan_stream(0).await.unwrap();
    keeps(&coordinator, &marker, &born);
}

#[tokio::test(start_paused = true)]
async fn a_relief_whose_deletes_take_the_request_past_its_limit_is_refused() {
    let (marker, born) = (done("d0"), done("d1"));
    let commit = || committing(vec![StateChange::Put(born.clone())]);
    let mut relieved = commit();
    relieved
        .state_delta
        .push(StateChange::Delete(marker.key.clone()));
    // The commit's request fits; with the marker's delete beside it, it passes by a byte.
    let request = commit_bytes(&relieved) - 1;
    assert!(commit_bytes(&commit()) <= request);
    let (coordinator, _harness) = marked(&marker, past_by_a_byte(&marker, &born, request)).await;
    let mut meta = commit();
    let refused = coordinator.relieve(&mut meta, &[]).unwrap_err();
    assert_eq!(
        refused.code(),
        Some(codes::STATE_BYTES_EXCEEDED),
        "{refused}"
    );
}

#[tokio::test(start_paused = true)]
async fn a_commit_whose_relief_deletes_nothing_is_refused_and_measured_once() {
    let (marker, born) = (done("d0"), done("d1"));
    let commit = || committing(vec![StateChange::Put(born.clone())]);
    // The state fits; only the request passes its limit, by a byte, and no delete helps it.
    let limits = StateLimits {
        stored: u64::MAX,
        request: commit_bytes(&commit()) - 1,
    };
    let (coordinator, _harness) = marked(&marker, limits).await;
    let mut meta = commit();
    MEASURES.with(|measures| measures.set(0));
    let refused = coordinator.relieve(&mut meta, &[]).unwrap_err();
    assert_eq!(
        refused.code(),
        Some(codes::STATE_BYTES_EXCEEDED),
        "{refused}"
    );
    assert_eq!(meta.state_delta, commit().state_delta);
    assert_eq!(MEASURES.with(std::cell::Cell::get), 1 + 1);
}

#[tokio::test(start_paused = true)]
async fn a_commit_is_measured_once_from_admission_to_landing() {
    let (marker, born) = (done("d0"), done("d1"));
    let puts = vec![
        StateChange::Put(done("d2")),
        StateChange::Put(done("d3")),
        StateChange::Put(done("d4")),
    ];
    // Relief leaves it alone: each record once, and the request once.
    let unlimited = StateLimits {
        stored: u64::MAX,
        request: u64::MAX,
    };
    let (mut coordinator, _harness) = marked(&marker, unlimited).await;
    let mut meta = committing(puts);
    MEASURES.with(|measures| measures.set(0));
    let (measured, forgotten) = coordinator.relieve(&mut meta, &[]).unwrap();
    assert!(forgotten.is_empty());
    coordinator.parts.stored.apply(measured);
    assert_eq!(MEASURES.with(std::cell::Cell::get), 3 + 1);
    // Relief deletes the marker: the request is measured once more, with the delete in it.
    let limits = past_by_a_byte(&marker, &born, u64::MAX);
    let (mut coordinator, _harness) = marked(&marker, limits).await;
    let mut meta = committing(vec![StateChange::Put(born.clone())]);
    MEASURES.with(|measures| measures.set(0));
    let (measured, forgotten) = coordinator.relieve(&mut meta, &[]).unwrap();
    assert_eq!(forgotten.len(), 1);
    coordinator.parts.stored.apply(measured);
    assert_eq!(MEASURES.with(std::cell::Cell::get), 1 + 2);
}

#[test]
fn a_commit_s_record_of_a_cursor_holds_its_json_and_no_more() {
    let state = PartitionState::Cursor(padded(1 << 20));
    let (held, change) = crate::cost::tests::held_alone(|| position("p0", state.clone()));
    let StateChange::Put(record) = change else {
        panic!("a position is put");
    };
    let json = u64::try_from(record.key.len() + record.value.len()).unwrap();
    assert!(held <= json + 256, "a record of {json} bytes held {held}");
}

#[test]
fn a_cursor_is_written_as_json_without_a_copy_of_its_text() {
    let cursor = Cursor::new(1, &vec![b'c'; 1 << 20]).unwrap();
    let (peak, ()) = crate::cost::tests::peak_alone(|| {
        serde_json::to_writer(io::sink(), &cursor).unwrap();
    });
    assert!(
        peak < 4 << 10,
        "writing a cursor allocated {peak} bytes at its peak"
    );
}

#[test]
fn a_cursor_is_read_from_json_into_one_allocation_of_its_bytes() {
    const CURSOR: usize = 1 << 20;
    let json = serde_json::to_vec(&Cursor::new(1, &vec![b'c'; CURSOR]).unwrap()).unwrap();
    let (peak, cursor) =
        crate::cost::tests::peak_alone(|| serde_json::from_slice::<Cursor>(&json).unwrap());
    assert_eq!(cursor.bytes().len(), CURSOR);
    let most = u64::try_from(CURSOR).unwrap() + (4 << 10);
    assert!(
        peak <= most,
        "reading a cursor of {CURSOR} bytes peaked at {peak}"
    );
}

#[test]
fn a_state_record_is_written_once_into_a_buffer_of_its_length() {
    let state = PartitionState::Cursor(padded(1 << 20));
    let (peak, change) = crate::cost::tests::peak_alone(|| position("p0", state.clone()));
    let StateChange::Put(record) = change else {
        panic!("a position is put");
    };
    let json = u64::try_from(record.key.len() + record.value.len()).unwrap();
    assert!(
        peak <= json + (4 << 10),
        "a record of {json} bytes peaked at {peak} as it was written"
    );
}
