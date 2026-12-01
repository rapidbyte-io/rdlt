//! Resetting streams between runs: from their beginning into the tables they have, or into new
//! tables, handed to any pipeline.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use rdlt_connector::{
    BoxFuture, Capabilities, CommitMeta, ConnectContext, ConnectorError, ConnectorErrorKind,
    Destination, DestinationSession, DestinationWriter, OpenContext, OpenedSession, ReadMode,
    Receipt, Source, StateEntry, StateRecord, TABLE_OWNED, TableChange, TablePath, TableRef,
    source_factory,
};
use rdlt_connector_reference::LogSource;
use rdlt_connector_reference::changes::expected;
use rdlt_engine::{
    ErrorKind, Nested, ResetReport, ResetScope, RunStatus, SchemaSettings, WriteMode, codes,
};
use serde_json::json;

use crate::changes::{changes, orders, rows};
use crate::support::batches::{BatchStream, batches};
use crate::support::destinations::{Step, failing, limited};
use crate::support::script::{Script, ScriptStream};
use crate::support::targets::Target;
use crate::support::{
    commit_every, each, engine, every_id, generator, memory, pipeline, published_ids,
    published_json, retrying, stream,
};

/// A log of four messages in one partition, read by `group`.
async fn log(group: &str) -> Arc<dyn Source> {
    let config = json!({
        "seed": 3, "group": group,
        "streams": [{ "name": "events", "partitions": 1, "messages": 4 }],
    });
    let source = source_factory::<LogSource>()
        .connect(config, ConnectContext::new())
        .await
        .expect("the log connects");
    Arc::from(source)
}

/// Loads the log's events into `store` at `target` as pipeline `name`, which must succeed.
async fn load(target: Target, name: &str, store: &str) {
    let plan = pipeline(name, [stream("events").read(ReadMode::Incremental)]);
    let outcome = engine(commit_every(16))
        .run(plan, log(name).await, target.destination(store).await)
        .await;
    assert_eq!(
        outcome.report.status,
        RunStatus::Succeeded,
        "{target:?}: {:?}",
        outcome.error
    );
}

/// The offsets published to the events of `store` at `target`, sorted.
fn offsets(target: Target, store: &str) -> Vec<u64> {
    let mut offsets: Vec<u64> = target
        .json(store, "events")
        .iter()
        .map(|row| row["offset"].as_u64().expect("an offset"))
        .collect();
    offsets.sort_unstable();
    offsets
}

/// Resets the events of pipeline `name` in `store` at `target` as `scope` says.
async fn reset(target: Target, name: &str, store: &str, scope: ResetScope) -> ResetReport {
    engine(commit_every(16))
        .reset(
            name,
            &["events"],
            scope,
            log(name).await,
            target.destination(store).await,
        )
        .await
        .unwrap_or_else(|error| panic!("{target:?}: the reset commits: {error}"))
}

#[tokio::test]
async fn a_receipt_for_another_commit_fails_a_run_and_a_reset() {
    let skewing = || async { failing(memory("skewed_receipts").await, Step::SkewReceipts) };
    let plan = pipeline("skewed", [stream("events").read(ReadMode::Incremental)]);
    let outcome = engine(commit_every(16))
        .run(plan, log("skewed").await, skewing().await)
        .await;
    assert_eq!(outcome.report.status, RunStatus::Failed);
    let error = outcome.error.expect("the run failed");
    assert_eq!(
        (error.kind(), error.code(), error.is_retryable()),
        (ErrorKind::Destination, Some(codes::RECEIPT_MISMATCH), false)
    );
    let reset = engine(commit_every(16))
        .reset(
            "skewed",
            &["events"],
            ResetScope::Positions,
            log("skewed").await,
            skewing().await,
        )
        .await;
    let error = reset.expect_err("the reset fails");
    assert_eq!(
        (error.kind(), error.code()),
        (ErrorKind::Destination, Some(codes::RECEIPT_MISMATCH))
    );
}

#[tokio::test]
async fn a_stream_reset_to_its_beginning_is_read_again_into_its_table() {
    each(Target::IN_PROCESS, |target| async move {
        load(target, "again", "reset_positions").await;
        assert_eq!(
            offsets(target, "reset_positions"),
            [0, 1, 2, 3],
            "{target:?}"
        );
        let report = reset(target, "again", "reset_positions", ResetScope::Positions).await;
        assert!(report.dropped.is_empty(), "{target:?}");
        // Appended, every message lands twice: once from each read.
        load(target, "again", "reset_positions").await;
        let twice = [0, 0, 1, 1, 2, 2, 3, 3];
        assert_eq!(offsets(target, "reset_positions"), twice, "{target:?}");
    })
    .await;
}

#[tokio::test]
async fn a_stream_reset_with_its_tables_is_loaded_into_a_new_table() {
    let targets = Target::IN_PROCESS
        .into_iter()
        .chain(Target::SPAWNED)
        .chain(Target::REMOTE);
    each(targets, |target| async move {
        load(target, "anew", "reset_tables").await;
        let report = reset(target, "anew", "reset_tables", ResetScope::Tables).await;
        assert_eq!(report.dropped.len(), 1, "{target:?}");
        assert!(
            target.json("reset_tables", "events").is_empty(),
            "{target:?}"
        );
        load(target, "anew", "reset_tables").await;
        assert_eq!(offsets(target, "reset_tables"), [0, 1, 2, 3], "{target:?}");
    })
    .await;
}

#[tokio::test]
async fn a_reset_retried_changes_nothing_more() {
    let target = Target::Memory;
    load(target, "retried", "reset_retried").await;
    for _ in 0..2 {
        reset(target, "retried", "reset_retried", ResetScope::Tables).await;
    }
    load(target, "retried", "reset_retried").await;
    assert_eq!(offsets(target, "reset_retried"), [0, 1, 2, 3]);
}

#[tokio::test]
async fn a_reset_of_a_stream_the_pipeline_recorded_nothing_of_is_refused_and_changes_nothing() {
    let target = Target::Memory;
    load(target, "unknown", "reset_unknown").await;
    let refused = engine(commit_every(16))
        .reset(
            "unknown",
            &["events", "missing"],
            ResetScope::Positions,
            log("unknown").await,
            target.destination("reset_unknown").await,
        )
        .await
        .expect_err("a stream the pipeline never loaded is refused");
    assert_eq!(refused.kind(), ErrorKind::Config);
    assert_eq!(refused.code(), Some(codes::STREAM_NOT_FOUND));
    // Nothing was reset: the next run finds every message already loaded.
    load(target, "unknown", "reset_unknown").await;
    assert_eq!(offsets(target, "reset_unknown"), [0, 1, 2, 3]);
}

#[tokio::test]
async fn a_destination_that_drops_no_tables_refuses_to_reset_a_stream_s_tables() {
    let target = Target::Memory;
    load(target, "undroppable", "reset_undroppable").await;
    let destination = limited(memory("reset_undroppable").await, |capabilities| {
        capabilities.drop_tables = false;
    });
    let refused = engine(commit_every(16))
        .reset(
            "undroppable",
            &["events"],
            ResetScope::Tables,
            log("undroppable").await,
            destination,
        )
        .await
        .expect_err("the destination drops no tables");
    assert_eq!(refused.kind(), ErrorKind::Config);
    assert_eq!(refused.code(), Some(codes::DROP_UNSUPPORTED));
    assert_eq!(offsets(target, "reset_undroppable"), [0, 1, 2, 3]);
}

#[tokio::test]
async fn a_table_reset_with_its_stream_is_handed_to_any_pipeline() {
    each(Target::IN_PROCESS, |target| async move {
        let store = "reset_handed";
        load(target, "first", store).await;
        let plan = pipeline("second", [stream("events").read(ReadMode::Incremental)]);
        let refused = engine(commit_every(16))
            .run(
                plan.clone(),
                log("second").await,
                target.destination(store).await,
            )
            .await;
        assert_eq!(refused.report.status, RunStatus::Failed, "{target:?}");
        let error = refused.error.expect("the table is the first pipeline's");
        assert_eq!(error.connector_code(), Some(TABLE_OWNED), "{target:?}");
        reset(target, "first", store, ResetScope::Tables).await;
        let outcome = engine(commit_every(16))
            .run(plan, log("second").await, target.destination(store).await)
            .await;
        assert_eq!(
            outcome.report.status,
            RunStatus::Succeeded,
            "{target:?}: {:?}",
            outcome.error
        );
        assert_eq!(offsets(target, store), [0, 1, 2, 3], "{target:?}");
    })
    .await;
}

#[tokio::test]
async fn a_merge_table_reset_with_its_stream_takes_a_change_stream() {
    let store = "reset_to_changes";
    let merged = pipeline("switched", [stream("orders").write(WriteMode::Merge)]);
    let outcome = engine(commit_every(16))
        .run(
            merged,
            generator(&[("orders", 40, 1, 8)]).await,
            memory(store).await,
        )
        .await;
    assert_eq!(
        outcome.report.status,
        RunStatus::Succeeded,
        "{:?}",
        outcome.error
    );
    engine(commit_every(16))
        .reset(
            "switched",
            &["orders"],
            ResetScope::Tables,
            generator(&[("orders", 40, 1, 8)]).await,
            memory(store).await,
        )
        .await
        .expect("the reset commits");
    let cdc = pipeline(
        "switched",
        [stream("orders").read(ReadMode::Cdc).write(WriteMode::Merge)],
    );
    let outcome = engine(commit_every(16))
        .run(cdc, changes(13, &orders(&[])).await, memory(store).await)
        .await;
    assert_eq!(
        outcome.report.status,
        RunStatus::Succeeded,
        "{:?}",
        outcome.error
    );
    assert_eq!(rows(store, "orders"), expected(13, &orders(&[])));
}

#[tokio::test]
async fn a_stream_whose_source_cannot_read_again_is_not_reset() {
    let mut events = ScriptStream::new("events", 1, 10, 5);
    events.replayable = false;
    let (_, source) = Script::new(vec![events]).connect("reset_forgetful").await;
    let refused = engine(commit_every(16))
        .reset(
            "reset-forgetful",
            &["events"],
            ResetScope::Tables,
            source,
            memory("reset_forgetful").await,
        )
        .await
        .expect_err("a source that cannot read again cannot read from the beginning");
    assert_eq!(refused.kind(), ErrorKind::Config);
    assert_eq!(refused.code(), Some(codes::RESET_UNREPLAYABLE));
}

#[tokio::test]
async fn a_destination_that_panics_fails_the_reset_rather_than_its_caller() {
    let destination = failing(memory("reset_panicking").await, Step::PanicOnOpen);
    let failed = engine(commit_every(16))
        .reset(
            "panicking",
            &["events"],
            ResetScope::Positions,
            log("panicking").await,
            destination,
        )
        .await
        .expect_err("a panicking destination fails the reset");
    assert_eq!(failed.kind(), ErrorKind::Internal);
}

#[tokio::test(start_paused = true)]
async fn a_normalized_stream_reset_with_its_tables_drops_its_child_tables_too() {
    let store = "reset_children";
    let push = r#"{"id":1,"items":[{"sku":"x"},{"sku":"y"}]}"#;
    let source = batches(store, vec![BatchStream::json("events", &[push])]).await;
    let normalized = || {
        let settings = SchemaSettings::new().nested(Nested::normalize());
        pipeline("children", [stream("events").schema(settings)])
    };
    let load = || async {
        let outcome = engine(commit_every(16))
            .run(normalized(), Arc::clone(&source), memory(store).await)
            .await;
        assert_eq!(
            outcome.report.status,
            RunStatus::Succeeded,
            "{:?}",
            outcome.error
        );
    };
    load().await;
    let skus = [json!({"sku": "x"}), json!({"sku": "y"})];
    assert_eq!(published_json(store, "events__items"), skus);
    let report = engine(commit_every(16))
        .reset(
            "children",
            &["events"],
            ResetScope::Tables,
            Arc::clone(&source),
            memory(store).await,
        )
        .await
        .expect("the reset commits");
    assert_eq!(report.dropped.len(), 2, "{report:?}");
    assert!(published_json(store, "events").is_empty());
    assert!(published_json(store, "events__items").is_empty());
    // Loaded again, the child table is created anew beside its root.
    load().await;
    assert_eq!(published_json(store, "events__items"), skus);
    assert_eq!(published_json(store, "events"), [json!({"id": 1})]);
}

/// A destination whose `at`th commit, its first attempt at it, runs `reset` and then fails as a
/// lost connection would, so the run retries.
struct Racing {
    inner: Arc<dyn Destination>,
    commits: Arc<AtomicUsize>,
    at: usize,
    reset: Resetting,
}

/// What a racing destination runs before it fails a commit.
type Resetting = Arc<dyn Fn() -> BoxFuture<'static, ()> + Send + Sync>;

impl Destination for Racing {
    fn capabilities(&self) -> &Capabilities {
        self.inner.capabilities()
    }

    fn check(&self) -> BoxFuture<'_, rdlt_connector::Result<()>> {
        self.inner.check()
    }

    fn open<'a>(
        &'a self,
        context: &'a OpenContext,
    ) -> BoxFuture<'a, rdlt_connector::Result<OpenedSession>> {
        Box::pin(async move {
            let opened = self.inner.open(context).await?;
            Ok(OpenedSession {
                session: Box::new(RacingSession {
                    inner: opened.session,
                    commits: Arc::clone(&self.commits),
                    at: self.at,
                    reset: Arc::clone(&self.reset),
                }),
                ..opened
            })
        })
    }
}

struct RacingSession {
    inner: Box<dyn DestinationSession>,
    commits: Arc<AtomicUsize>,
    at: usize,
    reset: Resetting,
}

impl DestinationSession for RacingSession {
    fn apply_schema<'a>(
        &'a mut self,
        change: &'a TableChange,
    ) -> BoxFuture<'a, rdlt_connector::Result<()>> {
        self.inner.apply_schema(change)
    }

    fn writer<'a>(
        &'a mut self,
        table: &'a TableRef,
    ) -> BoxFuture<'a, rdlt_connector::Result<Box<dyn DestinationWriter>>> {
        self.inner.writer(table)
    }

    fn commit<'a>(
        &'a mut self,
        meta: &'a CommitMeta,
    ) -> BoxFuture<'a, rdlt_connector::Result<Receipt>> {
        Box::pin(async move {
            if self.commits.fetch_add(1, Ordering::SeqCst) + 1 == self.at {
                (self.reset)().await;
                let lost = ConnectorError::new(ConnectorErrorKind::Transient, "lost");
                return Err(lost.with_code(rdlt_host::CONNECTOR_LOST));
            }
            self.inner.commit(meta).await
        })
    }

    fn close(self: Box<Self>) -> BoxFuture<'static, rdlt_connector::Result<()>> {
        self.inner.close()
    }
}

/// Loads 64 rows of a replace stream into `store` at `target`, the load's second of four commits
/// racing a reset of the stream as `scope` says and then losing its connection, so a retry reads
/// the stream again.
async fn raced(target: Target, store: &'static str, scope: ResetScope) {
    let reset: Resetting = Arc::new(move || {
        Box::pin(async move {
            engine(commit_every(16))
                .reset(
                    "raced",
                    &["orders"],
                    scope,
                    generator(&[("orders", 64, 1, 8)]).await,
                    target.destination(store).await,
                )
                .await
                .expect("the reset commits");
        })
    });
    let destination: Arc<dyn Destination> = Arc::new(Racing {
        inner: target.destination(store).await,
        commits: Arc::new(AtomicUsize::new(0)),
        at: 2,
        reset,
    });
    let plan = pipeline("raced", [stream("orders").write(WriteMode::Replace)]);
    let outcome = engine(retrying(3))
        .run(plan, generator(&[("orders", 64, 1, 8)]).await, destination)
        .await;
    assert_eq!(
        outcome.report.status,
        RunStatus::Succeeded,
        "{target:?} {scope:?}: {:?}",
        outcome.error
    );
    assert_eq!(
        target.ids(store, "orders"),
        every_id(64),
        "{target:?} {scope:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn a_replace_run_retried_after_a_reset_of_positions_it_raced_fills_a_new_generation() {
    each(Target::IN_PROCESS, |target| async move {
        raced(target, "raced_positions", ResetScope::Positions).await;
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn a_replace_run_retried_after_a_reset_of_tables_it_raced_fills_a_new_generation() {
    each(Target::IN_PROCESS, |target| async move {
        raced(target, "raced_tables", ResetScope::Tables).await;
    })
    .await;
}

#[tokio::test]
async fn a_reset_of_no_streams_is_refused_before_it_fences_anything() {
    let destination = memory("reset_nothing").await;
    let context = OpenContext {
        pipeline: rdlt_connector::PipelineId::parse("nothing").expect("a valid id"),
    };
    let mut running = destination.open(&context).await.expect("a session opens");
    let refused = engine(commit_every(16))
        .reset(
            "nothing",
            &[],
            ResetScope::Positions,
            log("nothing").await,
            Arc::clone(&destination),
        )
        .await
        .expect_err("a reset of no streams is refused");
    assert_eq!(refused.kind(), ErrorKind::Config);
    assert_eq!(refused.code(), Some(codes::NO_STREAMS));
    // The session opened before it still commits: nothing fenced it.
    let meta = CommitMeta {
        key: rdlt_connector::CommitKey {
            epoch: running.epoch,
            seq: 1,
        },
        after: running.landed.as_ref().map(|landed| landed.key),
        segments: rdlt_connector::SegmentSet::new(),
        abandoned: rdlt_connector::SegmentSet::new(),
        state_delta: Vec::new(),
        finish_generations: Vec::new(),
        child_tables: Vec::new(),
        drop_tables: Vec::new(),
    };
    running
        .session
        .commit(&meta)
        .await
        .expect("the running session commits");
}

/// `inner`, noting whether each discovery it answers is made charging what decoding a remote
/// connector's answers holds to a memory budget.
struct Noting {
    inner: Arc<dyn Source>,
    charged: Arc<parking_lot::Mutex<Vec<bool>>>,
}

impl Source for Noting {
    fn check(&self) -> BoxFuture<'_, rdlt_connector::Result<()>> {
        self.inner.check()
    }

    fn discover(&self) -> BoxFuture<'_, rdlt_connector::Result<rdlt_connector::Catalog>> {
        Box::pin(async move {
            let charged = rdlt_wire::bounded::current().is_some();
            self.charged.lock().push(charged);
            self.inner.discover().await
        })
    }

    fn plan<'a>(
        &'a self,
        stream: &'a rdlt_connector::StreamName,
        state: &'a rdlt_connector::StreamState,
    ) -> BoxFuture<'a, rdlt_connector::Result<rdlt_connector::PartitionPlan>> {
        self.inner.plan(stream, state)
    }

    fn read(
        &self,
        request: rdlt_connector::ReadRequest,
        sink: rdlt_connector::PartitionSink,
    ) -> BoxFuture<'_, rdlt_connector::Result<()>> {
        self.inner.read(request, sink)
    }

    fn committed<'a>(
        &'a self,
        stream: &'a rdlt_connector::StreamName,
        cursors: &'a [(rdlt_connector::PartitionId, rdlt_connector::Cursor)],
    ) -> BoxFuture<'a, rdlt_connector::Result<Vec<rdlt_connector::PartitionId>>> {
        self.inner.committed(stream, cursors)
    }
}

#[tokio::test]
async fn a_reset_charges_what_decoding_its_connectors_answers_holds() {
    load(Target::Memory, "noted", "noted_reset").await;
    let charged = Arc::new(parking_lot::Mutex::new(Vec::new()));
    let source = Arc::new(Noting {
        inner: log("noted").await,
        charged: Arc::clone(&charged),
    });
    engine(commit_every(16))
        .reset(
            "noted",
            &["events"],
            ResetScope::Positions,
            source,
            Target::Memory.destination("noted_reset").await,
        )
        .await
        .expect("the reset commits");
    assert_eq!(*charged.lock(), [true]);
}

/// A destination whose opened state records are rewritten as a test's function says, as a
/// destination whose state was written otherwise would hold them.
struct Rewritten(Arc<dyn Destination>, fn(&mut Vec<StateRecord>));

impl Destination for Rewritten {
    fn capabilities(&self) -> &Capabilities {
        self.0.capabilities()
    }

    fn check(&self) -> BoxFuture<'_, rdlt_connector::Result<()>> {
        self.0.check()
    }

    fn open<'a>(
        &'a self,
        context: &'a OpenContext,
    ) -> BoxFuture<'a, rdlt_connector::Result<OpenedSession>> {
        Box::pin(async move {
            let mut opened = self.0.open(context).await?;
            (self.1)(&mut opened.state);
            Ok(opened)
        })
    }
}

/// `records` as the previous format of state records would hold them.
fn previous(records: &mut Vec<StateRecord>) {
    for record in records {
        let value: serde_json::Value =
            serde_json::from_slice(&record.value).expect("a record is JSON");
        let entry = &value["entry"];
        record.value = format!(r#"{{"v":1,"entry":{entry}}}"#).into_bytes().into();
    }
}

#[tokio::test(start_paused = true)]
async fn state_of_the_previous_format_is_refused_by_a_run_and_a_reset() {
    let store = "previous_format";
    load(Target::Memory, store, store).await;
    let previous: Arc<dyn Destination> =
        Arc::new(Rewritten(Target::Memory.destination(store).await, previous));
    let plan = pipeline(store, [stream("events").read(ReadMode::Incremental)]);
    let outcome = engine(commit_every(16))
        .run(plan, log(store).await, Arc::clone(&previous))
        .await;
    assert_eq!(outcome.report.status, RunStatus::Failed);
    let error = outcome.error.expect("the run fails");
    assert_eq!(error.code(), Some(codes::STATE_INVALID));
    assert!(!error.is_retryable());
    let refused = engine(commit_every(16))
        .reset(
            store,
            &["events"],
            ResetScope::Positions,
            log(store).await,
            previous,
        )
        .await
        .expect_err("a reset reads the state it resets");
    assert_eq!(refused.code(), Some(codes::STATE_INVALID));
}

/// `records` with each value followed by text that is not JSON.
fn trailed(records: &mut Vec<StateRecord>) {
    for record in records {
        let mut value = record.value.to_vec();
        value.extend_from_slice(b"x");
        record.value = value.into();
    }
}

#[tokio::test(start_paused = true)]
async fn a_destination_s_state_value_that_is_not_json_is_refused_before_anything_loads() {
    let store = "trailed_state";
    load(Target::Memory, store, store).await;
    let trailed: Arc<dyn Destination> =
        Arc::new(Rewritten(Target::Memory.destination(store).await, trailed));
    let plan = pipeline(store, [stream("events").read(ReadMode::Incremental)]);
    let outcome = engine(commit_every(16))
        .run(plan, log(store).await, trailed)
        .await;
    assert_eq!(outcome.report.status, RunStatus::Failed);
    let error = outcome.error.expect("the run fails");
    assert_eq!(error.code(), Some(codes::STATE_INVALID), "{error:?}");
    assert_eq!(outcome.report.rows, 0, "nothing loaded");
}

/// `records` with the table of stream `b` recorded under the identifier of stream `a`'s.
fn shared(records: &mut Vec<StateRecord>) {
    let b = TablePath::new(["b"]).expect("a valid path");
    for record in records {
        if let Ok(StateEntry::Names { table, names, .. }) = StateEntry::from_record(record)
            && table == b
        {
            let physical = "a".into();
            *record = StateEntry::Names {
                table,
                physical,
                names,
            }
            .to_record();
        }
    }
}

/// Loads one row into each of the tables of streams `a` and `b` in `store`.
async fn two_streams(store: &str) {
    let streams = vec![
        BatchStream::json("a", &[r#"{"id":1}"#]),
        BatchStream::json("b", &[r#"{"id":2}"#]),
    ];
    let source = batches(store, streams).await;
    let plan = pipeline(store, [stream("a"), stream("b")]);
    let outcome = engine(commit_every(16))
        .run(plan, source, memory(store).await)
        .await;
    assert_eq!(
        outcome.report.status,
        RunStatus::Succeeded,
        "{:?}",
        outcome.error
    );
}

#[tokio::test(start_paused = true)]
async fn two_tables_recorded_under_one_identifier_are_refused_at_open() {
    let store = "shared_open";
    two_streams(store).await;
    let source = batches(store, vec![BatchStream::json("b", &[r#"{"id":3}"#])]).await;
    let destination: Arc<dyn Destination> = Arc::new(Rewritten(memory(store).await, shared));
    let outcome = engine(commit_every(16))
        .run(pipeline(store, [stream("b")]), source, destination)
        .await;
    assert_eq!(outcome.report.status, RunStatus::Failed);
    assert_eq!(
        outcome.error.expect("the run fails").code(),
        Some(codes::STATE_INVALID)
    );
    assert_eq!(published_ids(store, "a"), [1]);
}

#[tokio::test(start_paused = true)]
async fn a_reset_drops_no_table_another_stream_records() {
    let store = "shared_reset";
    two_streams(store).await;
    let source = batches(store, Vec::new()).await;
    let destination: Arc<dyn Destination> = Arc::new(Rewritten(memory(store).await, shared));
    let report = engine(commit_every(16))
        .reset(store, &["b"], ResetScope::Tables, source, destination)
        .await
        .expect("the reset commits");
    assert!(report.dropped.is_empty(), "{report:?}");
    assert_eq!(published_ids(store, "a"), [1]);
}

/// A record of another format, as a version of rdlt that wrote another would have left it.
fn other_format() -> StateRecord {
    StateRecord {
        key: rdlt_connector::StateKey::Epoch.encode(),
        value: br#"{"v":6,"entry":{"epoch":1}}"#.to_vec().into(),
    }
}

/// A record of this format naming a table by an identifier no destination's rules give, as a
/// destination whose rules changed would hold it.
fn ungiven_name() -> StateRecord {
    StateEntry::Names {
        table: TablePath::new(["planted"]).expect("a valid path"),
        physical: "Not Given".into(),
        names: rdlt_connector::NameMap::default(),
    }
    .to_record()
}

/// Commits `record` into the state of pipeline `name` in `store` at `target`.
async fn planted(target: Target, name: &str, store: &str, record: StateRecord) {
    let destination = target.destination(store).await;
    let context = OpenContext {
        pipeline: rdlt_connector::PipelineId::parse(name).expect("a valid pipeline id"),
    };
    let mut opened = destination.open(&context).await.expect("the open succeeds");
    let meta = CommitMeta {
        key: rdlt_connector::CommitKey {
            epoch: opened.epoch,
            seq: 1,
        },
        after: opened.landed.as_ref().map(|landed| landed.key),
        segments: rdlt_connector::SegmentSet::new(),
        abandoned: rdlt_connector::SegmentSet::new(),
        state_delta: vec![rdlt_connector::StateChange::Put(record)],
        finish_generations: Vec::new(),
        child_tables: Vec::new(),
        drop_tables: Vec::new(),
    };
    opened
        .session
        .commit(&meta)
        .await
        .expect("the record commits");
    opened.session.close().await.expect("the session closes");
}

#[tokio::test]
async fn state_no_run_reads_is_cleared_with_every_table_of_its_pipeline() {
    // State of another format, which no stream reset reads either, and state naming a table by
    // an identifier the destination's rules do not give, which a stream reset of a stream
    // whose source cannot read again would leave.
    let cases = [
        ("unreadable", other_format as fn() -> StateRecord, true),
        ("ungiven", ungiven_name, false),
    ];
    for (name, record, undecoded) in cases {
        cleared(name, record, undecoded).await;
    }
}

/// Loads pipeline `name` at every target in process, plants `record` in its state, and resets
/// the pipeline whole, which a run refuses first, as a stream reset does where the state does
/// not decode, `undecoded`.
async fn cleared(name: &'static str, record: fn() -> StateRecord, undecoded: bool) {
    each(Target::IN_PROCESS, |target| async move {
        let store = format!("reset_{name}");
        let store = store.as_str();
        load(target, name, store).await;
        planted(target, name, store, record()).await;
        let plan = pipeline(name, [stream("events").read(ReadMode::Incremental)]);
        let refused = engine(commit_every(16))
            .run(plan, log(name).await, target.destination(store).await)
            .await;
        let code = refused.error.as_ref().and_then(rdlt_engine::Error::code);
        assert_eq!(code, Some(codes::STATE_INVALID), "{target:?}");
        if undecoded {
            let refused = engine(commit_every(16))
                .reset(
                    name,
                    &["events"],
                    ResetScope::Tables,
                    log(name).await,
                    target.destination(store).await,
                )
                .await
                .expect_err("a stream reset reads the state it resets");
            assert_eq!(refused.code(), Some(codes::STATE_INVALID), "{target:?}");
        }
        let report = engine(commit_every(16))
            .reset_all(name, target.destination(store).await)
            .await
            .unwrap_or_else(|error| panic!("{target:?}: the reset commits: {error}"));
        assert_eq!(report.dropped.len(), 1, "{target:?}: {report:?}");
        assert!(report.deleted > 1, "{target:?}: {report:?}");
        load(target, name, store).await;
        assert_eq!(offsets(target, store), [0, 1, 2, 3], "{target:?}");
    })
    .await;
}

#[tokio::test]
async fn a_pipeline_reset_whole_is_refused_where_a_run_reads_its_state() {
    let (name, store) = ("whole_readable", "reset_whole_readable");
    load(Target::Memory, name, store).await;
    let refused = engine(commit_every(16))
        .reset_all(name, Target::Memory.destination(store).await)
        .await
        .expect_err("a run reads the state");
    let code = refused.code().map(rdlt_engine::Code::as_str);
    assert_eq!(code, Some("reset_readable"), "{refused}");
    assert_eq!(refused.kind(), ErrorKind::Config);
    assert!(refused.to_string().contains("--tables"), "{refused}");
    // Nothing was cleared: a run reads on where the last left off, into the table it loaded.
    load(Target::Memory, name, store).await;
    assert_eq!(offsets(Target::Memory, store), [0, 1, 2, 3]);
}

#[tokio::test]
async fn a_pipeline_reset_whole_is_refused_where_its_destination_drops_no_tables() {
    let (name, store) = ("whole_undropped", "reset_whole_undropped");
    load(Target::Memory, name, store).await;
    let undropping = limited(Target::Memory.destination(store).await, |capabilities| {
        capabilities.drop_tables = false;
    });
    let refused = engine(commit_every(16))
        .reset_all(name, undropping)
        .await
        .expect_err("the destination drops no tables");
    assert_eq!(refused.code(), Some(codes::DROP_UNSUPPORTED));
    // Nothing was fenced or cleared: a run reads on where the last left off.
    load(Target::Memory, name, store).await;
    assert_eq!(offsets(Target::Memory, store), [0, 1, 2, 3]);
}
