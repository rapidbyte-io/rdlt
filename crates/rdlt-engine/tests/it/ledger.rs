//! Regression tests for the defects of the previous engine that the new design fixes.

use std::sync::Arc;
use std::time::Duration;

use arrow_array::Int16Array;
use rdlt_connector::{
    ConnectorErrorKind, IdentifierCase, LogicalType, PipelineId, ReadMode, StreamName,
};
use rdlt_connector_reference::schema;
use rdlt_engine::{
    CommitPolicy, EngineConfig, ErrorKind, Origin, PipelinePlan, RetryPolicy, RunStatus,
    SchemaPolicy, SchemaSettings, StopMode, StreamPlan, WriteMode, codes,
};
use serde_json::json;

use crate::HEAP;
use crate::schema::{batch, ints, text};
use crate::support::batches::{BatchStream, batches};
use crate::support::destinations::{Step, buffering, failing, limited, null};
use crate::support::script::{Fault, Hang, Script, ScriptStream, id, reconnect};
use crate::support::{
    commit_every, engine, every_id, generator, memory, pipeline, published_ids, published_json,
    published_rows, stream, until,
};

fn ids(partitions: usize, rows: u64) -> Vec<i64> {
    let mut ids: Vec<i64> = (0..partitions)
        .flat_map(|partition| (0..rows).map(move |offset| id(partition, offset)))
        .collect();
    ids.sort_unstable();
    ids
}

fn idle(name: &str, rows: u64) -> ScriptStream {
    let mut stream = ScriptStream::new(name, 1, rows, 5);
    stream.idle = true;
    stream
}

/// D5: staging left by a crashed run is discarded when the next run opens.
#[tokio::test(start_paused = true)]
async fn redelivered_segments_are_never_published_twice() {
    // The partition never checkpoints, so its rows stay in one unsealed segment. The first
    // interval commit records the table's schema, which flushes that segment into staging.
    let mut unsealed = idle("events", 20);
    unsealed.checkpoint_every = u64::MAX;
    unsealed.final_checkpoint = false;
    let (script, source) = Script::new(vec![unsealed]).connect("d5").await;
    let plan = pipeline("d5", [stream("events").read(ReadMode::Incremental)]);
    let interval = CommitPolicy::new(Some(Duration::from_secs(1)), None, None).unwrap();
    let engine = engine(EngineConfig::builder().commit(interval).writers(1));
    let crashed = engine.run(plan.clone(), source, memory("d5").await);
    tokio::select! {
        biased;
        _ = crashed => panic!("the idle run never ends by itself"),
        () = tokio::time::sleep(Duration::from_secs(5)) => {}
    }
    assert_eq!(
        published_rows("d5", "events"),
        0,
        "the crashed run left its rows staged"
    );
    script.streams[0].idle_off();
    let outcome = engine
        .run(plan, reconnect("d5").await, memory("d5").await)
        .await;
    assert_eq!(outcome.report.status, RunStatus::Succeeded);
    assert_eq!(published_ids("d5", "events"), ids(1, 20));
}

/// D6: a report counts committed rows only, never rows merely written.
#[tokio::test(start_paused = true)]
async fn report_counts_only_committed_rows() {
    let (script, source) = Script::new(vec![idle("events", 40)]).connect("d6").await;
    let plan = pipeline("d6", [stream("events").read(ReadMode::Incremental)]);
    let run = engine(commit_every(15)).run(plan, source, memory("d6").await);
    let control = run.control();
    let stop = async {
        until(|| !script.acks.lock().is_empty()).await;
        control.stop(StopMode::Now);
    };
    let (outcome, ()) = tokio::join!(run, stop);
    assert_eq!(outcome.report.status, RunStatus::Cancelled);
    let published = u64::try_from(published_rows("d6", "events")).unwrap();
    assert_eq!(outcome.report.rows, published);
    assert!(published > 0);
}

/// D7: a report's totals cover every attempt, not only the last.
#[tokio::test(start_paused = true)]
async fn report_totals_span_all_attempts() {
    let fault = Fault {
        batch: 4,
        kind: ConnectorErrorKind::Transient,
        retry_after: None,
    };
    let (_, source) = Script::new(vec![ScriptStream::new("events", 1, 50, 5)])
        .fail(fault)
        .connect("d7")
        .await;
    let plan = pipeline("d7", [stream("events").read(ReadMode::Incremental)]);
    let retry = RetryPolicy::default()
        .initial(Duration::from_millis(1))
        .max_delay(Duration::from_millis(1));
    let outcome = engine(commit_every(5).retry(retry))
        .run(plan, source, memory("d7").await)
        .await;
    let attempts = &outcome.report.attempts;
    assert_eq!(attempts.len(), 2);
    assert!(
        attempts.iter().all(|attempt| attempt.rows > 0),
        "{attempts:?}"
    );
    assert_eq!(attempts.iter().map(|attempt| attempt.rows).sum::<u64>(), 50);
    assert_eq!(outcome.report.rows, 50);
    assert_eq!(published_ids("d7", "events"), ids(1, 50));
}

/// L1: two partitions whose batches each take more than half of what pushes may take of the
/// budget both make progress.
#[tokio::test(start_paused = true)]
async fn two_partitions_whose_pushes_do_not_fit_together_make_progress() {
    // Each push of a hundred thousand rows keeps about three megabytes alive, where pushes may
    // take four and a half of this budget.
    let source = generator(&[("orders", 400_000, 2, 100_000)]).await;
    let config = commit_every(4_000)
        .memory(40 << 20)
        .writers(1)
        .writer_window(1);
    let run = engine(config).run(
        pipeline("l1", [stream("orders")]),
        source,
        memory("l1").await,
    );
    let outcome = tokio::time::timeout(Duration::from_secs(60), run)
        .await
        .expect("both partitions make progress");
    assert_eq!(
        outcome.report.status,
        RunStatus::Succeeded,
        "{:?}",
        outcome.error
    );
    assert!(
        outcome.report.peak_memory > 2 << 20,
        "{}",
        outcome.report.peak_memory
    );
    assert_eq!(published_ids("l1", "orders"), every_id(400_000));
}

/// L2: a failed partition fails the attempt at once, even while another partition hangs.
#[tokio::test(start_paused = true)]
async fn failed_partition_fails_attempt_promptly() {
    let mut hanging = ScriptStream::new("events", 2, 20, 5);
    hanging.hang = Hang::Partition(1);
    let fault = Fault {
        batch: 1,
        kind: ConnectorErrorKind::Data,
        retry_after: None,
    };
    let (_, source) = Script::new(vec![hanging]).fail(fault).connect("l2").await;
    let run = engine(commit_every(10)).run(
        pipeline("l2", [stream("events")]),
        source,
        memory("l2").await,
    );
    let outcome = tokio::time::timeout(Duration::from_secs(60), run)
        .await
        .expect("the failure ends the attempt");
    assert_eq!(outcome.report.status, RunStatus::Failed);
    assert_eq!(
        outcome.error.map(|error| error.kind()),
        Some(ErrorKind::Source)
    );
}

/// L4: a quiet source still commits its checkpoints when the commit interval passes.
#[tokio::test(start_paused = true)]
async fn quiet_source_commits_on_interval() {
    let (_, source) = Script::new(vec![idle("events", 5)]).connect("l4").await;
    let interval = CommitPolicy::new(Some(Duration::from_secs(10)), None, None).unwrap();
    let plan = pipeline("l4", [stream("events").read(ReadMode::Incremental)]);
    let run =
        engine(EngineConfig::builder().commit(interval)).run(plan, source, memory("l4").await);
    let control = run.control();
    let watch = async {
        tokio::time::sleep(Duration::from_secs(9)).await;
        let before = published_rows("l4", "events");
        tokio::time::sleep(Duration::from_secs(2)).await;
        let after = published_rows("l4", "events");
        control.stop(StopMode::AfterCommit);
        (before, after)
    };
    let (outcome, (before, after)) = tokio::join!(run, watch);
    assert_eq!((before, after), (0, 5));
    assert_eq!(outcome.report.status, RunStatus::Stopped);
}

/// L5: dropping a run ends every task it started.
#[tokio::test(start_paused = true)]
async fn dropping_run_leaves_no_tasks() {
    let alive = || {
        tokio::runtime::Handle::current()
            .metrics()
            .num_alive_tasks()
    };
    let before = alive();
    let (_, source) = Script::new(vec![idle("events", 50)]).connect("l5").await;
    let run = engine(commit_every(10)).run(
        pipeline("l5", [stream("events")]),
        source,
        memory("l5").await,
    );
    let running = async {
        tokio::select! {
            biased;
            _ = run => panic!("the idle run never ends by itself"),
            () = tokio::time::sleep(Duration::from_secs(3)) => alive(),
        }
    };
    assert!(running.await > before, "the run started tasks");
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(alive(), before);
}

/// L6: invalid configuration is refused when it is built, before any run.
#[test]
fn invalid_config_is_rejected_at_build() {
    let config = |builder: rdlt_engine::EngineConfigBuilder| builder.build().unwrap_err();
    let backwards = RetryPolicy::default()
        .initial(Duration::from_secs(9))
        .max_delay(Duration::from_secs(1));
    for error in [
        config(EngineConfig::builder().memory(0)),
        config(EngineConfig::builder().writers(0)),
        config(EngineConfig::builder().writer_window(0)),
        config(EngineConfig::builder().partitions(0)),
        config(EngineConfig::builder().partition_buffer(0)),
        config(EngineConfig::builder().retry(backwards)),
    ] {
        assert_eq!(
            (error.kind(), error.code()),
            (ErrorKind::Config, Some(codes::CONFIG_INVALID))
        );
    }
    let policy = CommitPolicy::new(None, None, None).unwrap_err();
    assert_eq!(policy.code(), Some(codes::COMMIT_POLICY_INVALID));
    let pipeline = PipelineId::parse("l6").unwrap();
    let events = || StreamPlan::new(StreamName::new("events").unwrap());
    let plans = [
        (
            PipelinePlan::new(pipeline.clone(), []).unwrap_err(),
            codes::PLAN_EMPTY,
        ),
        (
            PipelinePlan::new(pipeline.clone(), [events(), events()]).unwrap_err(),
            codes::PLAN_DUPLICATE_STREAM,
        ),
        (
            PipelinePlan::new(
                pipeline,
                [events()
                    .read(ReadMode::Incremental)
                    .write(WriteMode::Replace)],
            )
            .unwrap_err(),
            codes::PLAN_MODE_INVALID,
        ),
    ];
    for (error, code) in plans {
        assert_eq!(
            (error.kind(), error.code()),
            (ErrorKind::Config, Some(code))
        );
    }
}

/// L7: an attempt that commits resets the count of failed attempts.
#[tokio::test(start_paused = true)]
async fn retry_budget_resets_after_commit() {
    let faults = |name: &str| {
        let script = Script::new(vec![ScriptStream::new("events", 1, 60, 5)]);
        let script = [3, 6, 9].into_iter().fold(script, |script, batch| {
            script.fail(Fault {
                batch,
                kind: ConnectorErrorKind::Transient,
                retry_after: None,
            })
        });
        let name = name.to_owned();
        async move { script.connect(&name).await.1 }
    };
    let retry = RetryPolicy::default()
        .max_attempts(2)
        .initial(Duration::from_millis(1))
        .max_delay(Duration::from_millis(1));
    let plan = pipeline("l7", [stream("events").read(ReadMode::Incremental)]);
    let resetting = engine(commit_every(5).retry(retry))
        .run(plan.clone(), faults("l7").await, memory("l7").await)
        .await;
    assert_eq!(resetting.report.status, RunStatus::Succeeded);
    assert_eq!(resetting.report.attempts.len(), 4);
    let strict = engine(commit_every(5).retry(retry.reset_after_progress(false)))
        .run(plan, faults("l7_strict").await, memory("l7_strict").await)
        .await;
    assert_eq!(strict.report.status, RunStatus::Failed);
    assert_eq!(strict.report.attempts.len(), 2);
}

#[tokio::test(start_paused = true)]
async fn receipts_counting_past_a_total_fail_the_run_typed() {
    // Two commits in one attempt, and one in each of two attempts, the first failing after its
    // commit landed: the attempt's totals, then the run's, would pass what they hold.
    for (name, faulted) in [("inflated_attempt", false), ("inflated_run", true)] {
        let mut script = Script::new(vec![ScriptStream::new("events", 1, 10, 5)]);
        if faulted {
            script = script.fail(Fault {
                batch: 2,
                kind: ConnectorErrorKind::Transient,
                retry_after: None,
            });
        }
        let (_, source) = script.connect(name).await;
        let destination = failing(memory(name).await, Step::InflateReceipts);
        let plan = pipeline(name, [stream("events").read(ReadMode::Incremental)]);
        let outcome = engine(commit_every(5)).run(plan, source, destination).await;
        assert_eq!(outcome.report.status, RunStatus::Failed, "{name}");
        let error = outcome.error.expect("the run failed");
        assert_eq!(
            (error.kind(), error.code()),
            (ErrorKind::Destination, Some(codes::RECEIPT_OVERFLOW)),
            "{name}"
        );
        assert_eq!(outcome.report.bytes, u64::MAX, "{name}");
    }
}

/// L8: the engine's memory stays within its budget plus a fixed overhead, even when the destination
/// is far slower than the source and every partition reads at once with the default buffers.
#[tokio::test(start_paused = true)]
async fn memory_stays_within_the_budget() {
    const BUDGET: u64 = 40 << 20;
    const PARTITIONS: u64 = 16;
    const ROWS: u64 = 2_000_000;
    let source = generator(&[("orders", ROWS, PARTITIONS, 20_000)]).await;
    let destination = null().await;
    // A deep writer queue, so the budget alone holds the source back.
    let config = commit_every(500_000)
        .memory(BUDGET)
        .partitions(16)
        .writers(1)
        .writer_window(1_000);
    let engine = engine(config);
    let plan = pipeline("l8", [stream("orders")]);
    HEAP.reset_peak_usage();
    let before = HEAP.current_usage();
    let outcome = engine.run(plan, source, destination).await;
    let peak = HEAP.peak_usage().saturating_sub(before);
    assert_eq!(outcome.report.rows, ROWS);
    let bound = BUDGET * 12 / 10 + (32 << 20) + PARTITIONS * (64 << 10);
    assert!(
        u64::try_from(peak).unwrap() <= bound,
        "peak {peak} bytes; bound {bound}"
    );
}

/// Encoded columns stay within the budget once decoded: a run of one 2 KB value over fifty
/// thousand rows is a few hundred bytes pushed and 100 MB decoded.
#[tokio::test(start_paused = true)]
async fn encoded_pushes_stay_within_the_budget_once_decoded() {
    use arrow_array::types::Int32Type;
    use arrow_array::{ArrayRef, DictionaryArray, Int32Array, Int64Array, RunArray, StringArray};
    const BUDGET: u64 = 40 << 20;
    const ROWS: i32 = 50_000;
    let value = "x".repeat(2_000);
    let pushes = |id: i64| {
        let rows = usize::try_from(ROWS).expect("positive");
        let runs = RunArray::<Int32Type>::try_new(
            &Int32Array::from(vec![ROWS]),
            &StringArray::from(vec![value.as_str()]),
        )
        .expect("a valid run array");
        let keys = Int32Array::from(vec![0; rows]);
        let words = DictionaryArray::<Int32Type>::try_new(
            keys,
            Arc::new(StringArray::from(vec![value.as_str()])),
        )
        .expect("a valid dictionary");
        let ids: ArrayRef = Arc::new(Int64Array::from(vec![id; rows]));
        batch(vec![
            ("id", ids),
            ("runs", Arc::new(runs) as ArrayRef),
            ("words", Arc::new(words) as ArrayRef),
        ])
    };
    let source = batches(
        "encoded_budget",
        vec![BatchStream::new("blobs", (0..4).map(pushes).collect())],
    )
    .await;
    let config = commit_every(1_000_000).memory(BUDGET).writers(1);
    HEAP.reset_peak_usage();
    let before = HEAP.current_usage();
    let outcome = engine(config)
        .run(pipeline("encoded", [stream("blobs")]), source, null().await)
        .await;
    let peak = HEAP.peak_usage().saturating_sub(before);
    assert_eq!(
        outcome.report.status,
        RunStatus::Succeeded,
        "{:?}",
        outcome.error
    );
    assert_eq!(outcome.report.rows, 200_000);
    let bound = BUDGET * 12 / 10 + (32 << 20);
    assert!(
        u64::try_from(peak).unwrap() <= bound,
        "peak {peak} bytes; bound {bound}"
    );
}

/// Table writers that keep what they stage until they flush are flushed once charges exceed the
/// budget: one push, whose slices no admission waits behind, decodes 100 MB into such table
/// writers.
#[tokio::test(start_paused = true)]
async fn one_encoded_push_stays_within_the_budget_into_table_writers_that_buffer() {
    use arrow_array::types::Int32Type;
    use arrow_array::{ArrayRef, Int32Array, Int64Array, RunArray, StringArray};
    const BUDGET: u64 = 40 << 20;
    const ROWS: i32 = 50_000;
    let runs = RunArray::<Int32Type>::try_new(
        &Int32Array::from(vec![ROWS]),
        &StringArray::from(vec!["x".repeat(2_000)]),
    )
    .expect("a valid run array");
    let ids: ArrayRef = Arc::new(Int64Array::from_iter_values(0..i64::from(ROWS)));
    let pushed = batch(vec![("id", ids), ("runs", Arc::new(runs) as ArrayRef)]);
    let source = batches(
        "buffered_budget",
        vec![BatchStream::new("blobs", vec![pushed])],
    )
    .await;
    let config = commit_every(1_000_000).memory(BUDGET).writers(1);
    HEAP.reset_peak_usage();
    let before = HEAP.current_usage();
    let outcome = engine(config)
        .run(
            pipeline("buffered", [stream("blobs")]),
            source,
            buffering().await,
        )
        .await;
    let peak = HEAP.peak_usage().saturating_sub(before);
    assert_eq!(
        outcome.report.status,
        RunStatus::Succeeded,
        "{:?}",
        outcome.error
    );
    assert_eq!(outcome.report.rows, 50_000);
    let bound = BUDGET * 12 / 10 + (32 << 20);
    assert!(
        u64::try_from(peak).expect("a peak within u64") <= bound,
        "peak {peak} bytes; bound {bound}"
    );
}

/// A push lowered in pieces is charged for the rows each piece holds, not for the buffers they
/// share: eight megabytes of integers take about that much of the budget, however they are cut.
#[tokio::test(start_paused = true)]
async fn a_push_lowered_in_pieces_is_charged_for_its_rows_once() {
    use arrow_array::{ArrayRef, Int64Array};
    // A budget whose frame holds the push's eight megabytes.
    const BUDGET: u64 = 128 << 20;
    const ROWS: i64 = 1 << 20;
    let ids: ArrayRef = Arc::new(Int64Array::from_iter_values(0..ROWS));
    let source = batches(
        "pieces_budget",
        vec![BatchStream::new("ids", vec![batch(vec![("id", ids)])])],
    )
    .await;
    let config = commit_every(10_000_000).memory(BUDGET).writers(1);
    let outcome = engine(config)
        .run(
            pipeline("pieces", [stream("ids")]),
            source,
            buffering().await,
        )
        .await;
    assert_eq!(
        outcome.report.status,
        RunStatus::Succeeded,
        "{:?}",
        outcome.error
    );
    // The push itself, and its rows once beside it while they are lowered.
    let bound = 2 * (8 << 20) + (64 << 10);
    assert!(outcome.report.peak_memory >= 8 << 20);
    assert!(
        outcome.report.peak_memory <= bound,
        "peak {}; bound {bound}",
        outcome.report.peak_memory
    );
}

fn column_names(store: &str, table: &str) -> Vec<(String, LogicalType)> {
    schema(store, table)
        .expect("the table exists")
        .fields()
        .iter()
        .filter(|field| !field.name().starts_with("_rdlt_"))
        .map(|field| (field.name().to_owned(), field.logical_type().clone()))
        .collect()
}

/// D2: a frozen schema holds against what earlier runs committed, not only within one run.
#[tokio::test(start_paused = true)]
async fn freeze_holds_across_runs() {
    let frozen = || stream("events").schema(SchemaSettings::new().policy(SchemaPolicy::Freeze));
    let engine = engine(commit_every(10));
    let first = vec![batch(vec![("id", ints(&[1]))])];
    let created = engine
        .run(
            pipeline("d2-freeze", [frozen()]),
            batches("d2_freeze", vec![BatchStream::new("events", first)]).await,
            memory("d2_freeze").await,
        )
        .await;
    assert_eq!(created.report.status, RunStatus::Succeeded);
    let changed = vec![batch(vec![("id", ints(&[2])), ("extra", text(&["e"]))])];
    let refused = engine
        .run(
            pipeline("d2-freeze", [frozen()]),
            batches("d2_freeze", vec![BatchStream::new("events", changed)]).await,
            memory("d2_freeze").await,
        )
        .await;
    let error = refused
        .error
        .expect("the second run changes a frozen table");
    assert_eq!(
        (error.kind(), error.code()),
        (ErrorKind::Schema, Some(codes::SCHEMA_FROZEN))
    );
    assert_eq!(
        column_names("d2_freeze", "events"),
        [("id".to_owned(), LogicalType::Int64)]
    );
}

/// D2: a column never narrows; a later run's narrower values load into the wider column.
#[tokio::test(start_paused = true)]
async fn types_never_narrow_across_runs() {
    let engine = engine(commit_every(10));
    for (run, values) in [
        (1, ints(&[1 << 40])),
        (2, Arc::new(Int16Array::from(vec![7])) as _),
    ] {
        let rows = vec![batch(vec![("id", values)])];
        let outcome = engine
            .run(
                pipeline("d2-narrow", [stream("events")]),
                batches("d2_narrow", vec![BatchStream::new("events", rows)]).await,
                memory("d2_narrow").await,
            )
            .await;
        assert_eq!(outcome.report.status, RunStatus::Succeeded, "run {run}");
        assert_eq!(
            column_names("d2_narrow", "events"),
            [("id".to_owned(), LogicalType::Int64)]
        );
    }
    assert_eq!(
        published_json("d2_narrow", "events"),
        [json!({"id": 1_i64 << 40}), json!({"id": 7})]
    );
}

/// D3: a column's identifier does not depend on the order columns arrive in, within a run or
/// across runs.
#[tokio::test(start_paused = true)]
async fn column_names_are_stable_across_runs_and_batches() {
    let destination = || async {
        limited(memory("d3").await, |capabilities| {
            capabilities.identifiers.case = IdentifierCase::Lower;
        })
    };
    let engine = engine(commit_every(10));
    let first = vec![
        batch(vec![("b", ints(&[1])), ("A", ints(&[2]))]),
        batch(vec![("a", ints(&[3]))]),
    ];
    let outcome = engine
        .run(
            pipeline("d3", [stream("events")]),
            batches("d3", vec![BatchStream::new("events", first)]).await,
            destination().await,
        )
        .await;
    assert_eq!(outcome.report.status, RunStatus::Succeeded);
    let names = column_names("d3", "events");
    let assigned: Vec<&str> = names.iter().map(|(name, _)| name.as_str()).collect();
    assert_eq!(assigned[..2], ["b", "a"], "A arrived first and took a");
    assert!(assigned[2].starts_with("a_"), "{assigned:?}");
    let second = vec![batch(vec![
        ("a", ints(&[4])),
        ("B", ints(&[5])),
        ("A", ints(&[6])),
        ("b", ints(&[7])),
    ])];
    let outcome = engine
        .run(
            pipeline("d3", [stream("events")]),
            batches("d3", vec![BatchStream::new("events", second)]).await,
            destination().await,
        )
        .await;
    assert_eq!(outcome.report.status, RunStatus::Succeeded);
    let after = column_names("d3", "events");
    assert_eq!(after[..3], names[..], "committed identifiers never move");
    let rows = published_json("d3", "events");
    let last = rows
        .iter()
        .find(|row| row["b"] == json!(7))
        .expect("the second run's row is published");
    assert_eq!(last["a"], json!(6), "A keeps the identifier it took first");
    assert_eq!(last[assigned[2]], json!(4));
}

/// A source of `streams`, each planned as `partitions` partitions, whose reads wait until they
/// are stopped, counting how many started.
struct Waiting {
    streams: &'static [&'static str],
    partitions: usize,
    started: Arc<std::sync::atomic::AtomicUsize>,
}

impl rdlt_connector::Source for Waiting {
    fn check(&self) -> rdlt_connector::BoxFuture<'_, rdlt_connector::Result<()>> {
        Box::pin(async { Ok(()) })
    }

    fn discover(
        &self,
    ) -> rdlt_connector::BoxFuture<'_, rdlt_connector::Result<rdlt_connector::Catalog>> {
        Box::pin(async {
            let specs = self.streams.iter().map(|name| {
                rdlt_connector::StreamSpec::new(StreamName::new(*name).expect("a name"))
            });
            Ok(rdlt_connector::Catalog::new(specs.collect()).expect("a catalog"))
        })
    }

    fn plan<'a>(
        &'a self,
        _stream: &'a StreamName,
        _state: &'a rdlt_connector::StreamState,
    ) -> rdlt_connector::BoxFuture<'a, rdlt_connector::Result<rdlt_connector::PartitionPlan>> {
        Box::pin(async move {
            let partitions = (0..self.partitions)
                .map(|index| {
                    let id = rdlt_connector::PartitionId::parse(format!("p{index}"))
                        .expect("a partition id");
                    rdlt_connector::Partition::new(id)
                })
                .collect();
            Ok(rdlt_connector::PartitionPlan::new(partitions))
        })
    }

    fn read(
        &self,
        _request: rdlt_connector::ReadRequest,
        sink: rdlt_connector::PartitionSink,
    ) -> rdlt_connector::BoxFuture<'_, rdlt_connector::Result<()>> {
        self.started
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Box::pin(async move {
            sink.stopped().await;
            Ok(())
        })
    }

    fn committed<'a>(
        &'a self,
        _stream: &'a StreamName,
        _cursors: &'a [(rdlt_connector::PartitionId, rdlt_connector::Cursor)],
    ) -> rdlt_connector::BoxFuture<'a, rdlt_connector::Result<Vec<rdlt_connector::PartitionId>>>
    {
        Box::pin(async { Ok(Vec::new()) })
    }
}

#[tokio::test(start_paused = true)]
async fn partitions_waiting_for_their_turn_to_read_cost_little() {
    const PARTITIONS: usize = rdlt_connector::limits::MAX_PLAN_PARTITIONS;
    let started = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let source = Arc::new(Waiting {
        streams: &["events"],
        partitions: PARTITIONS,
        started: Arc::clone(&started),
    });
    let plan = pipeline("waiting", [stream("events")]);
    let before = HEAP.current_usage();
    let running = engine(commit_every(10).partitions(4)).run(plan, source, memory("waiting").await);
    let control = running.control();
    let run = tokio::spawn(running);
    until(|| started.load(std::sync::atomic::Ordering::SeqCst) == 4).await;
    // Every partition's task is started before the first reads, the rest waiting for a slot.
    tokio::time::sleep(Duration::from_secs(1)).await;
    let held = HEAP.current_usage().saturating_sub(before);
    control.stop(StopMode::Now);
    let outcome = run.await.unwrap();
    assert_eq!(outcome.report.status, RunStatus::Cancelled);
    let each = held / PARTITIONS;
    assert!(each <= 2048, "{each} bytes a waiting partition");
}

#[tokio::test(start_paused = true)]
async fn a_destination_write_that_never_returns_fails_at_its_wait() {
    const WAIT: Duration = Duration::from_secs(120);
    let (_, source) = Script::new(vec![ScriptStream::new("events", 2, 400, 5)])
        .connect("stalled_writes")
        .await;
    let destination = failing(memory("stalled_writes").await, Step::StallWrites);
    let config = commit_every(1_000)
        .writers(1)
        .writer_window(1)
        .connector_wait(WAIT)
        .retry(RetryPolicy::default().max_attempts(1));
    let plan = pipeline("stalled-writes", [stream("events")]);
    let started = tokio::time::Instant::now();
    let outcome = engine(config).run(plan, source, destination).await;
    assert_eq!(outcome.report.status, RunStatus::Failed);
    let error = outcome.error.expect("the run failed");
    // The engine's wait ended the write: the engine says so, not the destination.
    assert_eq!(
        (
            error.kind(),
            error.origin(),
            error.code(),
            error.is_retryable()
        ),
        (
            ErrorKind::Destination,
            Origin::Engine,
            Some(codes::DEADLINE_EXCEEDED),
            true
        )
    );
    let elapsed = started.elapsed();
    assert!(elapsed >= WAIT && elapsed < WAIT * 2, "{elapsed:?}");
}

#[tokio::test(start_paused = true)]
async fn a_read_that_ignores_its_stop_is_dropped_at_the_stop_wait() {
    const WAIT: Duration = Duration::from_secs(30);
    let mut hanging = ScriptStream::new("events", 2, 20, 5);
    hanging.hang = Hang::Partition(1);
    let (_, source) = Script::new(vec![hanging]).connect("stop_ignored").await;
    let plan = pipeline("stop-ignored", [stream("events")]);
    let run =
        engine(commit_every(10).stop_wait(WAIT)).run(plan, source, memory("stop_ignored").await);
    let control = run.control();
    let stopping = async {
        tokio::time::sleep(Duration::from_secs(5)).await;
        control.stop(StopMode::AfterCommit);
        tokio::time::Instant::now()
    };
    let (outcome, asked) = tokio::join!(run, stopping);
    // The stop committed what the reading partition sealed, and the hanging read was dropped.
    assert_eq!(
        outcome.report.status,
        RunStatus::Stopped,
        "{:?}",
        outcome.error
    );
    let waited = asked.elapsed();
    assert!(waited >= WAIT && waited < WAIT * 2, "{waited:?}");
    assert_eq!(published_rows("stop_ignored", "events"), 20);
}

/// A source of one stream of one partition whose read ends saying it was stopped: at once
/// where `unasked`, else once the engine has stopped it.
struct SaysStopped {
    unasked: bool,
}

impl rdlt_connector::Source for SaysStopped {
    fn check(&self) -> rdlt_connector::BoxFuture<'_, rdlt_connector::Result<()>> {
        Box::pin(async { Ok(()) })
    }

    fn discover(
        &self,
    ) -> rdlt_connector::BoxFuture<'_, rdlt_connector::Result<rdlt_connector::Catalog>> {
        Box::pin(async {
            let spec = rdlt_connector::StreamSpec::new(StreamName::new("events").expect("a name"));
            Ok(rdlt_connector::Catalog::new(vec![spec]).expect("a catalog"))
        })
    }

    fn plan<'a>(
        &'a self,
        _stream: &'a StreamName,
        _state: &'a rdlt_connector::StreamState,
    ) -> rdlt_connector::BoxFuture<'a, rdlt_connector::Result<rdlt_connector::PartitionPlan>> {
        Box::pin(async {
            Ok(rdlt_connector::PartitionPlan::new(vec![
                rdlt_connector::Partition::single(),
            ]))
        })
    }

    fn read(
        &self,
        _request: rdlt_connector::ReadRequest,
        sink: rdlt_connector::PartitionSink,
    ) -> rdlt_connector::BoxFuture<'_, rdlt_connector::Result<()>> {
        Box::pin(async move {
            if !self.unasked {
                sink.stopped().await;
            }
            Err(rdlt_connector::ConnectorError::stopped())
        })
    }

    fn committed<'a>(
        &'a self,
        _stream: &'a StreamName,
        _cursors: &'a [(rdlt_connector::PartitionId, rdlt_connector::Cursor)],
    ) -> rdlt_connector::BoxFuture<'a, rdlt_connector::Result<Vec<rdlt_connector::PartitionId>>>
    {
        Box::pin(async { Ok(Vec::new()) })
    }
}

#[tokio::test(start_paused = true)]
async fn a_read_ends_stopped_only_where_the_engine_stopped_it() {
    let plan = || pipeline("says-stopped", [stream("events")]);
    let unasked = engine(commit_every(10)).run(
        plan(),
        Arc::new(SaysStopped { unasked: true }),
        memory("says_stopped").await,
    );
    let outcome = unasked.await;
    assert_eq!(outcome.report.status, RunStatus::Failed);
    let error = outcome.error.expect("the run failed");
    assert_eq!(
        (error.kind(), error.is_retryable()),
        (ErrorKind::Source, false)
    );
    let asked = engine(commit_every(10)).run(
        plan(),
        Arc::new(SaysStopped { unasked: false }),
        memory("says_stopped").await,
    );
    let control = asked.control();
    let stopping = async {
        tokio::time::sleep(Duration::from_secs(1)).await;
        control.stop(StopMode::AfterCommit);
    };
    let (outcome, ()) = tokio::join!(asked, stopping);
    assert_eq!(
        outcome.report.status,
        RunStatus::Stopped,
        "{:?}",
        outcome.error
    );
}

#[tokio::test(start_paused = true)]
async fn an_attempt_reads_no_more_partitions_at_once_than_a_plan_may_name() {
    const HALF: usize = rdlt_connector::limits::MAX_PLAN_PARTITIONS / 2;
    let started = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let source = Arc::new(Waiting {
        streams: &["events", "others"],
        partitions: HALF + 1,
        started: Arc::clone(&started),
    });
    let plan = pipeline("too_many", [stream("events"), stream("others")]);
    let outcome = engine(commit_every(10))
        .run(plan, source, memory("too_many").await)
        .await;
    assert_eq!(outcome.report.status, RunStatus::Failed);
    let error = outcome.error.expect("the attempt is refused");
    assert_eq!(
        (error.kind(), error.code(), error.is_retryable()),
        (ErrorKind::Source, Some(codes::PLAN_INVALID), false),
        "{error}"
    );
    assert_eq!(started.load(std::sync::atomic::Ordering::SeqCst), 0);
}

#[tokio::test(start_paused = true)]
async fn a_lost_answer_whose_receipt_counts_none_of_its_rows_fails_the_run_and_tells_nothing() {
    // Every try of the first commit lands and loses its answer, so the attempt fails with it in
    // flight; the next attempt's open finds it landed, counting none of the rows it staged, and
    // reads nothing past it.
    let name = "lost_empty_receipt";
    let (script, source) = Script::new(vec![ScriptStream::new("events", 1, 10, 5)])
        .connect(name)
        .await;
    let destination = failing(memory(name).await, Step::EmptyLostReceipts);
    let plan = pipeline(name, [stream("events").read(ReadMode::Incremental)]);
    let outcome = engine(commit_every(5)).run(plan, source, destination).await;
    assert_eq!(outcome.report.status, RunStatus::Failed);
    assert_eq!(outcome.report.attempts.len(), 2);
    assert_eq!((outcome.report.commits, outcome.report.rows), (0, 0));
    let error = outcome.error.expect("the run failed");
    let code = error.code().map(rdlt_engine::Code::as_str);
    assert_eq!(
        (error.kind(), code, error.is_retryable()),
        (ErrorKind::Destination, Some("receipt_rows_mismatch"), false),
        "{error}"
    );
    assert_eq!(error.stream(), Some(&StreamName::new("events").unwrap()));
    let acks = script.acks.lock().clone();
    assert!(acks.is_empty(), "{acks:?}");
}

#[tokio::test(start_paused = true)]
async fn a_receipt_counting_none_of_its_commit_s_rows_fails_the_run_and_tells_nothing() {
    // The destination may have landed the commit without its rows: a retry would open past them
    // and succeed, so the run fails at once, and its source hears of none of its positions.
    let name = "receipt_rows";
    let (script, source) = Script::new(vec![ScriptStream::new("events", 1, 10, 5)])
        .connect(name)
        .await;
    let destination = failing(memory(name).await, Step::EmptyReceipts);
    let plan = pipeline(name, [stream("events").read(ReadMode::Incremental)]);
    let outcome = engine(commit_every(5)).run(plan, source, destination).await;
    assert_eq!(outcome.report.status, RunStatus::Failed);
    assert_eq!(outcome.report.attempts.len(), 1);
    let error = outcome.error.expect("the run failed");
    let code = error.code().map(rdlt_engine::Code::as_str);
    assert_eq!(
        (error.kind(), code, error.is_retryable()),
        (ErrorKind::Destination, Some("receipt_rows_mismatch"), false),
        "{error}"
    );
    assert_eq!(error.stream(), Some(&StreamName::new("events").unwrap()));
    let acks = script.acks.lock().clone();
    assert!(acks.is_empty(), "{acks:?}");
}
