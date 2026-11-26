//! A run a refusal fails changes no table, whichever of its streams is refused, where one whose
//! plan fails transiently prepares tables first.

use std::sync::atomic::Ordering;

use rdlt_connector::{Field, LogicalType, TableSchema};
use rdlt_engine::{Code, Error, ErrorKind, RunStatus, WriteMode, codes};

use crate::schema::{batch, ints};
use crate::support::batches::{BatchStream, batches};
use crate::support::hooked::{At, hooked, noting};
use crate::support::script::{Planning, Script, ScriptStream};
use crate::support::{commit_every, engine, memory, pipeline, stream};

/// Runs the pipeline `store` of `streams` from a source of two streams that declare their
/// schemas, `events` and `refused`, the second planned as `planning` says: the error the run
/// failed with, whether a table changed, and how many partitions were read.
async fn refused(store: &str, streams: &[&str], planning: Planning) -> (Error, bool, usize) {
    let mut refused = ScriptStream::new("refused", 1, 3, 3);
    refused.planning = Some(planning);
    let script = Script::new(vec![ScriptStream::new("events", 1, 3, 3), refused]);
    let (script, source) = script.connect(store).await;
    let (hook, changed) = noting();
    let destination = hooked(memory(store).await, At::Schema, hook);
    let plan = pipeline(store, streams.iter().copied().map(stream));
    let outcome = engine(commit_every(10))
        .run(plan, source, destination)
        .await;
    assert_eq!(outcome.report.status, RunStatus::Failed, "{store}");
    let error = outcome.error.expect("the run is refused");
    let reads = script.reads.load(Ordering::SeqCst);
    (error, changed.load(Ordering::SeqCst), reads)
}

/// Checks that `error`, which `refused` ended its run with, is of `kind` and `code`, that no retry
/// mends it, and that the run changed no table and read nothing.
fn refused_before_any_table(
    (error, changed, reads): (Error, bool, usize),
    (kind, code): (ErrorKind, Option<Code>),
) {
    assert_eq!(
        (error.kind(), error.code(), error.is_retryable()),
        (kind, code, false),
        "{error}"
    );
    assert!(!changed, "a table changed: {error}");
    assert_eq!(reads, 0, "{error}");
}

#[tokio::test(start_paused = true)]
async fn a_stream_the_checks_refuse_changes_no_table_of_a_stream_before_it() {
    let ran = refused("refused_checked", &["events", "absent"], Planning::Planned).await;
    refused_before_any_table(ran, (ErrorKind::Config, Some(codes::STREAM_NOT_FOUND)));
}

#[tokio::test(start_paused = true)]
async fn a_plan_naming_a_partition_twice_changes_no_table_of_any_stream() {
    let ran = refused("refused_twice", &["events", "refused"], Planning::Twice).await;
    refused_before_any_table(ran, (ErrorKind::Source, Some(codes::PLAN_INVALID)));
}

#[tokio::test(start_paused = true)]
async fn a_stream_not_read_as_changes_planned_in_phases_changes_no_table_of_any_stream() {
    let ran = refused("refused_phased", &["events", "refused"], Planning::Phased).await;
    refused_before_any_table(ran, (ErrorKind::Source, Some(codes::PHASE_UNEXPECTED)));
}

#[tokio::test(start_paused = true)]
async fn a_plan_its_source_fails_for_good_changes_no_table_of_any_stream() {
    // A `Data` error from the source: no retry plans the stream.
    let ran = refused("refused_failed", &["events", "refused"], Planning::Fails).await;
    refused_before_any_table(ran, (ErrorKind::Source, None));
}

#[tokio::test(start_paused = true)]
async fn a_plan_its_source_fails_transiently_comes_once_the_tables_before_it_are_prepared() {
    // Each retry prepares the same tables, so the failure waits for no other plan.
    let (error, changed, _) = refused(
        "refused_transient",
        &["events", "refused"],
        Planning::Transient,
    )
    .await;
    assert_eq!(
        (error.kind(), error.is_retryable()),
        (ErrorKind::Source, true),
        "{error}"
    );
    assert!(changed, "no table was prepared: {error}");
}

#[tokio::test(start_paused = true)]
async fn a_load_its_table_s_record_refuses_changes_no_table_of_a_stream_before_it() {
    let store = "refused_recorded";
    let rows = |ids: &[i64]| vec![batch(vec![("id", ints(ids)), ("tenant", ints(ids))])];
    let merged = || stream("events").write(WriteMode::Merge);
    let first = BatchStream::new("events", rows(&[1, 2])).primary_key(&["id"]);
    let source = batches(store, vec![first]).await;
    let plan = pipeline(store, [merged()]);
    let outcome = engine(commit_every(1))
        .run(plan, source, memory(store).await)
        .await;
    assert_eq!(
        outcome.report.status,
        RunStatus::Succeeded,
        "{:?}",
        outcome.error
    );
    // A stream whose declared table is new, before one merged by a key its table's rows were not.
    let fields = ["id", "tenant"].map(|name| Field::new(name, LogicalType::Int64, false));
    let declared = TableSchema::new(fields.to_vec()).unwrap();
    let before = BatchStream::new("before", rows(&[3])).declared(declared);
    let events = BatchStream::new("events", rows(&[3])).primary_key(&["id"]);
    let source = batches(store, vec![before, events]).await;
    let (hook, changed) = noting();
    let destination = hooked(memory(store).await, At::Schema, hook);
    let plan = pipeline(store, [stream("before"), merged().key(["tenant"])]);
    let outcome = engine(commit_every(1)).run(plan, source, destination).await;
    let error = outcome.error.expect("the run is refused");
    assert_eq!(
        (error.kind(), error.code(), error.is_retryable()),
        (ErrorKind::Config, Some(codes::TABLE_KEY_MISMATCH), false),
        "{error}"
    );
    assert!(!changed.load(Ordering::SeqCst), "a table changed");
}
