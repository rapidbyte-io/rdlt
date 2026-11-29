//! A run a refusal fails changes no table, whichever of its streams is refused: by the checks, by
//! its plan, by its table's record, or by a change preparing its table makes; one whose plan fails
//! transiently prepares tables first.

use std::sync::Arc;
use std::sync::atomic::Ordering;

use arrow_array::RecordBatch;
use rdlt_connector::{Destination, Field, LogicalType, TableSchema};
use rdlt_engine::{
    Code, EngineConfigBuilder, Error, ErrorKind, GrowthLimits, Nested, RunStatus, SchemaPolicy,
    SchemaSettings, StreamPlan, WriteMode, codes,
};

use crate::schema::{batch, ints};
use crate::support::batches::{BatchStream, batches};
use crate::support::destinations::limited;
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
    // Every plan arrives before any table is prepared, and a retry prepares the same tables: the
    // failure comes once the tables of the streams before it, and its own, are prepared.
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

/// Rows of `ids`, `id` and `extra` alike.
fn rows(ids: &[i64]) -> Vec<RecordBatch> {
    vec![batch(vec![("id", ints(ids)), ("extra", ints(ids))])]
}

/// A schema of integer columns named `columns`, the first not null.
fn declared(columns: &[&str]) -> TableSchema {
    let fields = columns
        .iter()
        .enumerate()
        .map(|(index, name)| Field::new(*name, LogicalType::Int64, index > 0));
    TableSchema::new(fields.collect()).expect("a valid schema")
}

/// The stream `before`, whose declared table is new to its store: preparing it changes a table.
fn before() -> (BatchStream, StreamPlan) {
    let rows = vec![batch(vec![("id", ints(&[1]))])];
    let declared = declared(&["id"]);
    (
        BatchStream::new("before", rows).declared(declared),
        stream("before"),
    )
}

/// Runs `streams` into `destination`, at `store`, under `config`, the stream `before` first:
/// checks that the run fails with an error of `kind` and `code` no retry mends, and that it
/// changed no table.
async fn refused_preparing(
    store: &str,
    (streams, plans): (Vec<BatchStream>, Vec<StreamPlan>),
    (destination, config): (Arc<dyn Destination>, EngineConfigBuilder),
    (kind, code): (ErrorKind, Code),
) {
    let (first, plan) = before();
    let source = batches(store, [first].into_iter().chain(streams).collect()).await;
    let (hook, changed) = noting();
    let destination = hooked(destination, At::Schema, hook);
    let plan = pipeline(store, [plan].into_iter().chain(plans));
    let outcome = engine(config).run(plan, source, destination).await;
    assert_eq!(outcome.report.status, RunStatus::Failed, "{store}");
    let error = outcome.error.expect("the run is refused");
    assert_eq!(
        (error.kind(), error.code(), error.is_retryable()),
        (kind, Some(code), false),
        "{error}"
    );
    assert!(!changed.load(Ordering::SeqCst), "a table changed: {error}");
}

/// Loads `events`, declaring only `id`, into `destination` at `store`.
async fn created(store: &str, destination: Arc<dyn Destination>) {
    let events = BatchStream::new("events", vec![batch(vec![("id", ints(&[1]))])])
        .declared(declared(&["id"]));
    let source = batches(store, vec![events]).await;
    let outcome = engine(commit_every(1))
        .run(pipeline(store, [stream("events")]), source, destination)
        .await;
    assert_eq!(
        outcome.report.status,
        RunStatus::Succeeded,
        "{:?}",
        outcome.error
    );
}

#[tokio::test(start_paused = true)]
async fn a_declared_schema_its_frozen_policy_refuses_changes_no_table_of_a_stream_before_it() {
    let store = "refused_frozen";
    created(store, memory(store).await).await;
    let events = BatchStream::new("events", rows(&[2])).declared(declared(&["id", "extra"]));
    let frozen = SchemaSettings::new().policy(SchemaPolicy::Freeze);
    refused_preparing(
        store,
        (vec![events], vec![stream("events").schema(frozen)]),
        (memory(store).await, commit_every(1)),
        (ErrorKind::Schema, codes::SCHEMA_FROZEN),
    )
    .await;
}

#[tokio::test(start_paused = true)]
async fn a_declared_column_the_destination_cannot_add_changes_no_table_of_a_stream_before_it() {
    let store = "refused_unsupported";
    let fixed = || async {
        limited(memory(store).await, |capabilities| {
            capabilities.schema_changes.add_column = false;
        })
    };
    created(store, fixed().await).await;
    let events = BatchStream::new("events", rows(&[2])).declared(declared(&["id", "extra"]));
    refused_preparing(
        store,
        (vec![events], vec![stream("events")]),
        (fixed().await, commit_every(1)),
        (ErrorKind::Schema, codes::SCHEMA_CHANGE_UNSUPPORTED),
    )
    .await;
}

#[tokio::test(start_paused = true)]
async fn declared_arrays_past_the_child_table_limit_change_no_table_of_a_stream_before_it() {
    let store = "refused_children";
    let list = || LogicalType::List(Box::new(Field::new("item", LogicalType::Int64, true)));
    let fields = vec![
        Field::new("id", LogicalType::Int64, false),
        Field::new("a", list(), true),
        Field::new("b", list(), true),
    ];
    let events = BatchStream::json("events", &[r#"{"id":1,"a":[1],"b":[2]}"#])
        .declared(TableSchema::new(fields).unwrap());
    let normalized = SchemaSettings::new().nested(Nested::normalize());
    let one = GrowthLimits::new(1, 128).expect("a valid limit");
    refused_preparing(
        store,
        (vec![events], vec![stream("events").schema(normalized)]),
        (memory(store).await, commit_every(1).growth(one)),
        (ErrorKind::Schema, codes::CHILD_TABLES_EXCEEDED),
    )
    .await;
}

#[tokio::test(start_paused = true)]
async fn a_merge_key_column_the_naming_refuses_changes_no_table_of_a_stream_before_it() {
    let store = "refused_key_name";
    let rows = vec![batch(vec![("_rdlt_id", ints(&[1]))])];
    let events = BatchStream::new("events", rows);
    let merged = stream("events").write(WriteMode::Merge).key(["_rdlt_id"]);
    refused_preparing(
        store,
        (vec![events], vec![merged]),
        (memory(store).await, commit_every(1)),
        (ErrorKind::Schema, codes::COLUMN_NAME_RESERVED),
    )
    .await;
}
