//! Connectors and helpers the engine tests share.

pub(crate) mod batches;
pub(crate) mod destinations;
pub(crate) mod faults;
pub(crate) mod hooked;
pub(crate) mod listening;
pub(crate) mod making;
pub(crate) mod script;
pub(crate) mod served;
pub(crate) mod targets;

use std::future::Future;
use std::num::NonZeroUsize;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::task::{Context, Poll};
use std::time::Duration;

use arrow_array::{Array, Int64Array, RecordBatch};
use rdlt_connector::{
    Catalog, ConnectContext, Destination, PipelineId, Source, StreamName, destination_factory,
    source_factory,
};
use rdlt_connector_reference::{GeneratorSource, MemoryDestination, published};
use rdlt_engine::{
    CommitPolicy, ComputePool, Cores, Engine, EngineConfig, EngineConfigBuilder, Env, Event,
    EventKind, Job, PipelinePlan, ResetAllReport, ResetReport, ResetScope, RunControl, RunHandle,
    RunOutcome, Sleep, Status, StreamPlan, SystemEnv,
};
use serde_json::{Value, json};

/// Has `child`, spawned to lead a process group, killed with its group when this test's
/// process ends, however it ends.
pub(crate) fn guarded(child: &tokio::process::Child) {
    let leader = child.id().expect("the child runs");
    rdlt_testkit::process::guard(leader).expect("the child is guarded");
}

/// The example `name`, which the test build builds beside the tests: in the first directory above
/// the test binary that holds an `examples` directory with it, whichever layout the build uses.
pub(crate) fn example(name: &str) -> std::path::PathBuf {
    let tests = std::env::current_exe().expect("the test binary has a path");
    tests
        .ancestors()
        .map(|dir| dir.join("examples").join(name))
        .find(|example| example.is_file())
        .expect("the test build builds the examples")
}

/// Runs `scenario` against each of `targets`, in turn.
pub(crate) async fn each<Run>(
    targets: impl IntoIterator<Item = targets::Target>,
    scenario: impl Fn(targets::Target) -> Run,
) where
    Run: std::future::Future<Output = ()>,
{
    for target in targets {
        scenario(target).await;
    }
}

/// The cores an engine whose compute jobs run inline declares, whatever runtime the test runs on:
/// four, so writers default to four on every machine.
const INLINE: Cores = Cores::new(NonZeroUsize::new(4).expect("four is not zero"));

/// An engine on the system environment with `config`, running compute jobs inline.
pub(crate) fn engine(config: EngineConfigBuilder) -> TestEngine {
    counting_engine(config).0
}

/// An engine as [`engine`] makes it, and how many compute jobs it has run.
pub(crate) fn counting_engine(config: EngineConfigBuilder) -> (TestEngine, Arc<AtomicUsize>) {
    engine_on(config, inline_system())
}

fn inline_system() -> SystemEnv {
    SystemEnv::try_new(INLINE).expect("the pool starts")
}

/// What the environment of an engine's runs was told, in order.
#[derive(Clone, Default)]
pub(crate) struct Told(Arc<parking_lot::Mutex<Vec<Event>>>);

impl Told {
    /// Every event told so far.
    pub(crate) fn events(&self) -> Vec<Event> {
        self.0.lock().clone()
    }

    /// The kinds of the events told so far.
    pub(crate) fn kinds(&self) -> Vec<EventKind> {
        self.0
            .lock()
            .iter()
            .map(|event| event.kind.clone())
            .collect()
    }
}

/// An engine as [`engine`] makes it, its environment telling the events of its runs to what it
/// returns.
pub(crate) fn told_engine(config: EngineConfigBuilder) -> (TestEngine, Told) {
    let told = Told::default();
    let kept = Arc::clone(&told.0);
    let observer = move |event: &Event| kept.lock().push(event.clone());
    (observed_engine(config, Arc::new(observer)), told)
}

/// An engine as [`engine`] makes it, its environment telling `observer` the events of its runs.
///
/// Its wall clock follows the runtime's, so the times of events and of a status agree on a
/// paused runtime.
pub(crate) fn observed_engine(
    config: EngineConfigBuilder,
    observer: Arc<dyn Fn(&Event) + Send + Sync>,
) -> TestEngine {
    let system = inline_system().with_observer(observer);
    let config = config.build().expect("the test configuration is valid");
    let wall = Wall::Paused(system.now(), tokio::time::Instant::now());
    let env = InlineEnv(system, Inline(Arc::default(), false), wall);
    TestEngine::new(config, Arc::new(env))
}

/// An engine as [`engine`] makes it, declaring `cores` instead.
pub(crate) fn engine_within(config: EngineConfigBuilder, cores: Cores) -> TestEngine {
    let system = SystemEnv::try_new(cores).expect("the pool starts");
    engine_on(config, system).0
}

fn engine_on(config: EngineConfigBuilder, system: SystemEnv) -> (TestEngine, Arc<AtomicUsize>) {
    let config = config.build().expect("the test configuration is valid");
    let jobs = Arc::new(AtomicUsize::new(0));
    let env = InlineEnv(system, Inline(Arc::clone(&jobs), false), Wall::System);
    (TestEngine::new(config, Arc::new(env)), jobs)
}

/// An engine as [`engine`] makes it, whose compute jobs each run on a task of their own: a
/// partition that hands a job to the pool lets every other task run before it goes on.
pub(crate) fn yielding_engine(config: EngineConfigBuilder) -> TestEngine {
    let config = config.build().expect("the test configuration is valid");
    let env = InlineEnv(inline_system(), Inline(Arc::default(), true), Wall::System);
    TestEngine::new(config, Arc::new(env))
}

/// An engine on the system environment with `config`, within the cores of the current runtime's
/// workers and `threads` more, for tests on a runtime of several threads whose clock is not
/// paused.
pub(crate) fn pooled_engine(config: EngineConfigBuilder, threads: usize) -> TestEngine {
    let config = config.build().expect("the test configuration is valid");
    TestEngine::new(config, Arc::new(beside_runtime(threads)))
}

/// The system environment within the cores of the current runtime's workers and `threads` more.
fn beside_runtime(threads: usize) -> SystemEnv {
    let threads = NonZeroUsize::new(threads).expect("a pool has threads");
    let workers = tokio::runtime::Handle::current().metrics().num_workers();
    let workers = NonZeroUsize::new(workers).expect("a runtime has a worker");
    let count = workers
        .checked_add(threads.get())
        .expect("a count of cores fits");
    SystemEnv::try_new(Cores::new(count)).expect("the pool starts")
}

/// An engine as [`engine`] makes it, whose clock moves a millisecond on every reading, so no two
/// readings of it are alike.
pub(crate) fn ticking_engine(config: EngineConfigBuilder) -> TestEngine {
    stepping_engine(config, 1)
}

/// An engine as [`engine`] makes it, whose clock moves `step` milliseconds more on every
/// reading: back, where `step` is negative.
pub(crate) fn stepping_engine(config: EngineConfigBuilder, step: i64) -> TestEngine {
    let config = config.build().expect("the test configuration is valid");
    let jobs = Arc::new(AtomicUsize::new(0));
    let ticks = Wall::Ticking(Arc::new(AtomicU64::new(0)), step);
    let env = InlineEnv(inline_system(), Inline(jobs, false), ticks);
    TestEngine::new(config, Arc::new(env))
}

/// The system's clock and randomness, with compute jobs run on the calling thread: the paused
/// test runtime would otherwise advance its clock while a job runs on another thread; its wall
/// clock as `Wall` says.
struct InlineEnv(SystemEnv, Inline, Wall);

/// What an [`InlineEnv`]'s wall clock reads.
enum Wall {
    /// The system's.
    System,
    /// The system's, moving its step of milliseconds more on each reading, counted.
    Ticking(Arc<AtomicU64>, i64),
    /// The system's time when the environment was made, and the runtime's time since, so a
    /// paused runtime pauses it too.
    Paused(std::time::SystemTime, tokio::time::Instant),
}

impl Env for InlineEnv {
    fn now(&self) -> std::time::SystemTime {
        match &self.2 {
            Wall::System => self.0.now(),
            Wall::Ticking(ticks, step) => {
                let ticked =
                    i64::try_from(ticks.fetch_add(1, Ordering::SeqCst)).expect("few readings");
                let moved = Duration::from_millis(ticked.saturating_mul(*step).unsigned_abs());
                if *step < 0 {
                    self.0.now() - moved
                } else {
                    self.0.now() + moved
                }
            }
            Wall::Paused(wall, began) => *wall + began.elapsed(),
        }
    }

    fn instant(&self) -> std::time::Instant {
        self.0.instant()
    }

    fn sleep(&self, duration: Duration) -> Sleep {
        self.0.sleep(duration)
    }

    fn random(&self) -> u64 {
        self.0.random()
    }

    fn compute(&self) -> &dyn ComputePool {
        &self.1
    }

    fn cores(&self) -> NonZeroUsize {
        self.0.cores()
    }

    fn wait_aside(&self, wait: &mut dyn FnMut()) {
        self.0.wait_aside(wait);
    }

    fn observe(&self, event: &Event) {
        self.0.observe(event);
    }

    fn observes(&self) -> bool {
        self.0.observes()
    }
}

/// A [`ComputePool`] that runs each job at once, on the calling thread, or on a task of its own
/// where it yields, counting them.
struct Inline(Arc<AtomicUsize>, bool);

impl ComputePool for Inline {
    fn execute(&self, job: Job) {
        self.0.fetch_add(1, Ordering::SeqCst);
        if self.1 {
            tokio::spawn(async move { job() });
        } else {
            job();
        }
    }
}

/// How long a test waits, in the runtime's paused time, before it calls something hung, unless
/// its engine says otherwise ([`TestEngine::with_limit`]); the longest wait any other test
/// needs is a 90-second rate limit.
const LIMIT: Duration = Duration::from_secs(600);

/// An engine whose runs fail the test instead of hanging it, or where one reserved more than
/// its memory budget.
pub(crate) struct TestEngine {
    engine: Engine,
    /// Bytes: the memory budget.
    budget: u64,
    /// How long a run may take, in the runtime's paused time, before the test calls it hung.
    limit: Duration,
}

impl TestEngine {
    fn new(config: EngineConfig, env: Arc<dyn Env>) -> Self {
        let budget = config.memory().get();
        Self {
            engine: Engine::new(config, env),
            budget,
            limit: LIMIT,
        }
    }

    /// The engine, its runs taking up to `limit` before the test calls them hung: for a test of
    /// waits as long as the engine's deadlines.
    #[must_use]
    pub(crate) fn with_limit(mut self, limit: Duration) -> Self {
        self.limit = limit;
        self
    }

    /// Starts a run that panics if it has not ended within the engine's limit, or if it ever
    /// reserved more than its budget.
    pub(crate) fn run(
        &self,
        plan: PipelinePlan,
        source: Arc<dyn Source>,
        destination: Arc<dyn Destination>,
    ) -> Guarded {
        Guarded {
            handle: self.engine.run(plan, source, destination),
            limit: Box::pin(tokio::time::sleep(self.limit)),
            budget: self.budget,
        }
    }
}

impl TestEngine {
    /// Resets `streams` of `pipeline`, read from `source`, in `destination` as `scope` says,
    /// failing the test if it has not ended within [`LIMIT`].
    pub(crate) async fn reset(
        &self,
        pipeline: &str,
        streams: &[&str],
        scope: ResetScope,
        source: Arc<dyn Source>,
        destination: Arc<dyn Destination>,
    ) -> Result<ResetReport, rdlt_engine::Error> {
        let pipeline = PipelineId::parse(pipeline).expect("a valid pipeline id");
        let streams: Vec<StreamName> = streams
            .iter()
            .map(|name| StreamName::new(name).expect("a valid stream name"))
            .collect();
        let reset = self
            .engine
            .reset(&pipeline, &streams, scope, source, destination);
        tokio::time::timeout(LIMIT, reset)
            .await
            .expect("the reset ends within the test's limit")
    }

    /// Resets the whole of `pipeline` in `destination`, failing the test if it has not ended
    /// within [`LIMIT`].
    pub(crate) async fn reset_all(
        &self,
        pipeline: &str,
        destination: Arc<dyn Destination>,
    ) -> Result<ResetAllReport, rdlt_engine::Error> {
        let pipeline = PipelineId::parse(pipeline).expect("a valid pipeline id");
        let reset = self.engine.reset_all(&pipeline, destination);
        tokio::time::timeout(LIMIT, reset)
            .await
            .expect("the reset ends within the test's limit")
    }

    /// Checks `plan` against `source` and `destination`, failing the test if it has not ended
    /// within [`LIMIT`].
    pub(crate) async fn check(
        &self,
        plan: &PipelinePlan,
        source: Arc<dyn Source>,
        destination: Arc<dyn Destination>,
    ) -> Result<Catalog, rdlt_engine::Error> {
        let check = self.engine.check(plan, source, destination);
        tokio::time::timeout(LIMIT, check)
            .await
            .expect("the check ends within the test's limit")
    }
}

/// A run awaited under a time limit, which reserves no more than its memory budget.
pub(crate) struct Guarded {
    handle: RunHandle,
    limit: Pin<Box<tokio::time::Sleep>>,
    /// Bytes: the memory budget.
    budget: u64,
}

impl Guarded {
    pub(crate) fn control(&self) -> RunControl {
        self.handle.control()
    }

    /// What the run is doing now.
    pub(crate) fn status(&self) -> Status {
        self.handle.status()
    }
}

impl Future for Guarded {
    type Output = RunOutcome;

    fn poll(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<RunOutcome> {
        if let Poll::Ready(outcome) = Pin::new(&mut self.handle).poll(context) {
            let (peak, budget) = (outcome.report.peak_memory, self.budget);
            assert!(peak <= budget, "{peak} bytes were reserved of {budget}");
            return Poll::Ready(outcome);
        }
        assert!(
            self.limit.as_mut().poll(context).is_pending(),
            "the run ends within the test's limit"
        );
        Poll::Pending
    }
}

/// A configuration that commits every `rows` rows and never waits for barriers long.
pub(crate) fn commit_every(rows: u64) -> EngineConfigBuilder {
    let policy = CommitPolicy::new(None, Some(rows), None).expect("a row threshold is valid");
    EngineConfig::builder()
        .commit(policy)
        .writers(2)
        .barrier_wait(Duration::from_millis(100))
}

pub(crate) fn pipeline(name: &str, streams: impl IntoIterator<Item = StreamPlan>) -> PipelinePlan {
    let pipeline = PipelineId::parse(name).expect("valid pipeline id");
    PipelinePlan::new(pipeline, streams).expect("the test plan is valid")
}

pub(crate) fn stream(name: &str) -> StreamPlan {
    StreamPlan::new(StreamName::new(name).expect("valid stream name"))
}

/// A generator source of `streams`, each `(name, rows, partitions, batch_rows)`.
pub(crate) async fn generator(streams: &[(&str, u64, u64, u64)]) -> Arc<dyn Source> {
    let source = source_factory::<GeneratorSource>()
        .connect(generated(streams), ConnectContext::new())
        .await
        .expect("the generator connects");
    Arc::from(source)
}

/// The generator's configuration for `streams`: each a name, rows, partitions and batch rows.
fn generated(streams: &[(&str, u64, u64, u64)]) -> Value {
    let streams: Vec<Value> = streams
        .iter()
        .map(|(name, rows, partitions, batch_rows)| {
            json!({ "name": name, "rows": rows, "partitions": partitions, "batch_rows": batch_rows })
        })
        .collect();
    json!({ "seed": 7, "streams": streams })
}

/// Places connectors in processes of their own, whose coverage, when measured, is kept.
pub(crate) fn local() -> rdlt_host::Local {
    rdlt_host::Local::trusting_binaries().env_passthrough("LLVM_PROFILE_FILE")
}

/// The generator, as [`generator`], spawned in a process of its own.
pub(crate) async fn spawned_generator(streams: &[(&str, u64, u64, u64)]) -> Arc<dyn Source> {
    use rdlt_host::Provider as _;
    let id = rdlt_connector::ConnectorId::parse("io.rapidbyte.generator").expect("a valid id");
    let reference = rdlt_host::ConnectorRef::new(id).path(example("serve_generator"));
    let placed = local()
        .source(&reference, &generated(streams))
        .await
        .expect("the generator starts");
    Arc::from(placed.connector)
}

/// A memory destination writing to `store`.
pub(crate) async fn memory(store: &str) -> Arc<dyn Destination> {
    let destination = destination_factory::<MemoryDestination>()
        .connect(json!({ "store": store }), ConnectContext::new())
        .await
        .expect("the memory destination connects");
    Arc::from(destination)
}

/// The sorted ids published to `table` in `store`.
pub(crate) fn published_ids(store: &str, table: &str) -> Vec<i64> {
    let mut ids: Vec<i64> = published(store, table)
        .iter()
        .flat_map(|batch: &RecordBatch| {
            let column = batch
                .column_by_name("id")
                .expect("tables have an id column");
            let ids = column
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("ids are Int64");
            (0..ids.len()).map(|row| ids.value(row)).collect::<Vec<_>>()
        })
        .collect();
    ids.sort_unstable();
    ids
}

/// `0..rows` as ids.
pub(crate) fn every_id(rows: i64) -> Vec<i64> {
    (0..rows).collect()
}

/// Waits, in the runtime's time, until `condition` holds.
pub(crate) async fn until(condition: impl Fn() -> bool) {
    let waiting = async {
        while !condition() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    };
    tokio::time::timeout(LIMIT, waiting)
        .await
        .expect("the condition holds within the test's limit");
}

/// The number of rows published to `table` in `store`.
pub(crate) fn published_rows(store: &str, table: &str) -> usize {
    published(store, table)
        .iter()
        .map(RecordBatch::num_rows)
        .sum()
}

/// An engine configuration that commits every 10 rows and makes `attempts` attempts, quickly.
pub(crate) fn retrying(attempts: u32) -> EngineConfigBuilder {
    let retry = rdlt_engine::RetryPolicy::default()
        .max_attempts(attempts)
        .initial(Duration::from_millis(10))
        .max_delay(Duration::from_millis(100));
    commit_every(10).retry(retry)
}

/// Every published row of `table` in `store` as a JSON object, without the metadata columns,
/// sorted by their rendering.
pub(crate) fn published_json(store: &str, table: &str) -> Vec<Value> {
    let mut rows = Vec::new();
    for batch in published(store, table) {
        let mut writer = arrow_json::ArrayWriter::new(Vec::new());
        writer
            .write(&batch)
            .expect("published batches render as JSON");
        writer.finish().expect("the JSON array closes");
        let rendered: Vec<Value> =
            serde_json::from_slice(&writer.into_inner()).expect("arrow writes valid JSON");
        for mut row in rendered {
            if let Value::Object(columns) = &mut row {
                columns.retain(|name, _| !name.starts_with("_rdlt_"));
            }
            rows.push(row);
        }
    }
    rows.sort_by_key(ToString::to_string);
    rows
}
