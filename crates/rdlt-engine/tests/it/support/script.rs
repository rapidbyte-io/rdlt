//! A source whose behaviour each test scripts: rows, checkpoints, faults, hangs and idling.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock};
use std::time::Duration;

use arrow_array::{Int64Array, RecordBatch, StringArray};
use parking_lot::Mutex;
use rdlt_connector::{
    Checkpointing, ConnectContext, ConnectorError, ConnectorErrorKind, Emitter, Field, Headroom,
    LogicalType, Partition, PartitionId, PartitionPlan, ReadMode, ReadStream, Result, Source,
    SourceConnector, StreamName, StreamSpec, StreamState, Streams, TableSchema, source_factory,
};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::json;

/// What a stream pushes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PushKind {
    /// Arrow batches matching the declared schema.
    Arrow,
    /// The same rows as JSON.
    Json,
    /// Arrow batches whose `id` column is text.
    WrongType,
    /// Arrow batches whose `id` column holds nulls.
    Nulls,
}

/// A failure injected before a batch.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Fault {
    /// The script-wide batch number the failure replaces, counting from 1 across runs.
    pub(crate) batch: u64,
    pub(crate) kind: ConnectorErrorKind,
    pub(crate) retry_after: Option<Duration>,
}

/// One scripted stream.
#[expect(
    clippy::struct_excessive_bools,
    reason = "each behavior is scripted on or off, independently"
)]
pub(crate) struct ScriptStream {
    pub(crate) name: String,
    /// Rows each partition holds; tests grow them between runs.
    pub(crate) rows: Vec<AtomicU64>,
    pub(crate) batch_rows: u64,
    pub(crate) checkpointing: Checkpointing,
    /// Batches between checkpoints of a naturally checkpointing stream.
    pub(crate) checkpoint_every: u64,
    /// Whether the stream checkpoints after its last row.
    pub(crate) final_checkpoint: bool,
    pub(crate) push: PushKind,
    pub(crate) declares_schema: bool,
    /// Whether reads wait for more rows at their end until the engine stops them.
    pub(crate) idle: bool,
    idle_flag: AtomicBool,
    /// Where reads wait forever without emitting anything, ignoring stop requests.
    pub(crate) hang: Hang,
    /// Whether the stream can read again what it acknowledged.
    pub(crate) replayable: bool,
    /// How long the source takes to plan the stream's partitions.
    pub(crate) plan_wait: Duration,
    /// How many times the source was asked to plan the stream's partitions.
    pub(crate) plans: AtomicUsize,
    /// How the source plans the stream, where not as the script plans its streams.
    pub(crate) planning: Option<Planning>,
}

/// Where a scripted read waits forever.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Hang {
    Never,
    /// The read of this partition index hangs before its first row.
    Partition(usize),
    /// Every read hangs after its last row, before its final checkpoint.
    AtEnd,
}

impl ScriptStream {
    /// A stream of `partitions` partitions of `rows` rows each, pushed as Arrow in batches of
    /// `batch_rows`, checkpointing after every batch.
    pub(crate) fn new(name: &str, partitions: usize, rows: u64, batch_rows: u64) -> Self {
        Self {
            name: name.to_owned(),
            rows: (0..partitions).map(|_| AtomicU64::new(rows)).collect(),
            batch_rows,
            checkpointing: Checkpointing::Natural,
            checkpoint_every: 1,
            final_checkpoint: true,
            push: PushKind::Arrow,
            declares_schema: true,
            idle: false,
            idle_flag: AtomicBool::new(true),
            hang: Hang::Never,
            replayable: true,
            plan_wait: Duration::ZERO,
            plans: AtomicUsize::new(0),
            planning: None,
        }
    }

    /// Lets reads end at their last row again.
    pub(crate) fn idle_off(&self) {
        self.idle_flag.store(false, Ordering::SeqCst);
    }

    /// Adds `rows` rows to every partition.
    pub(crate) fn grow(&self, rows: u64) {
        for partition in &self.rows {
            partition.fetch_add(rows, Ordering::SeqCst);
        }
    }
}

/// How a scripted source plans partitions.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) enum Planning {
    /// A partition for each of a stream's partitions.
    #[default]
    Planned,
    /// Planning fails.
    Fails,
    /// The plan names its first partition twice.
    Twice,
    /// The plan names the phase after the stream's.
    Phased,
    /// The plan fails as transient, which a retry may mend.
    Transient,
}

/// Everything one scripted source does and observes.
#[derive(Default)]
pub(crate) struct Script {
    pub(crate) streams: Vec<ScriptStream>,
    /// Whether discovering the catalog fails.
    pub(crate) fail_discover: bool,
    /// How it plans partitions.
    pub(crate) planning: Planning,
    /// Whether acknowledging committed cursors fails.
    pub(crate) fail_ack: bool,
    /// Acknowledgements to refuse with a rate limit before accepting them.
    pub(crate) limited_acks: AtomicUsize,
    /// The wait a refused acknowledgement asks for; a minute where unset.
    pub(crate) limited_wait: Mutex<Option<Duration>>,
    /// How long each report of committed cursors takes before it is answered.
    pub(crate) ack_wait: Duration,
    pub(crate) faults: Mutex<Vec<Fault>>,
    batches: AtomicU64,
    /// Every acknowledged cursor: stream, partition and resume offset.
    pub(crate) acks: Mutex<Vec<(String, String, u64)>>,
    /// When each report of committed cursors was refused, on tokio's clock.
    pub(crate) refused_at: Mutex<Vec<tokio::time::Instant>>,
    /// When each report of committed cursors was accepted, on tokio's clock.
    pub(crate) told_at: Mutex<Vec<tokio::time::Instant>>,
    /// Whether any read was ever asked for a checkpoint.
    pub(crate) asked: AtomicBool,
    reading: AtomicUsize,
    /// Reads started.
    pub(crate) reads: AtomicUsize,
    /// Rows pushed, across reads.
    pub(crate) pushed: AtomicU64,
    /// Reads of a stream that cannot read again, from before where it acknowledged.
    pub(crate) early_reads: AtomicUsize,
    /// The most partitions ever read at once.
    pub(crate) peak_reading: AtomicUsize,
}

static SCRIPTS: LazyLock<Mutex<BTreeMap<String, Arc<Script>>>> = LazyLock::new(Mutex::default);

impl Script {
    /// A script of `streams`.
    pub(crate) fn new(streams: Vec<ScriptStream>) -> Self {
        Self {
            streams,
            ..Self::default()
        }
    }

    /// The script, each report of committed cursors taking `wait` before it is answered.
    pub(crate) fn answering_after(mut self, wait: Duration) -> Self {
        self.ack_wait = wait;
        self
    }

    /// Adds `fault`.
    pub(crate) fn fail(self, fault: Fault) -> Self {
        self.faults.lock().push(fault);
        self
    }

    /// How the source plans the stream at `index`: as the stream says, or as the script does.
    fn planning_of(&self, index: usize) -> Planning {
        self.streams[index].planning.unwrap_or(self.planning)
    }

    /// Registers the script as `name` and connects a source that follows it.
    pub(crate) async fn connect(self, name: &str) -> (Arc<Script>, Arc<dyn Source>) {
        let script = Arc::new(self);
        SCRIPTS.lock().insert(name.to_owned(), Arc::clone(&script));
        (Arc::clone(&script), reconnect(name).await)
    }
}

/// Connects another source following the script registered as `name`.
pub(crate) async fn reconnect(name: &str) -> Arc<dyn Source> {
    let source = source_factory::<ScriptSource>()
        .connect(json!({ "script": name }), ConnectContext::new())
        .await
        .expect("the script is registered");
    Arc::from(source)
}

#[derive(Debug, Deserialize, JsonSchema)]
struct ScriptConfig {
    script: String,
}

struct ScriptSource {
    script: Arc<Script>,
}

#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize)]
struct Offset {
    next: u64,
}

impl SourceConnector for ScriptSource {
    const ID: &'static str = "io.test.script";
    const VERSION: &'static str = "0.0.0";
    type Config = ScriptConfig;

    async fn connect(config: ScriptConfig, _context: &ConnectContext) -> Result<Self> {
        let script = SCRIPTS
            .lock()
            .get(&config.script)
            .cloned()
            .ok_or_else(|| ConnectorError::config("no such script"))?;
        Ok(Self { script })
    }

    async fn check(&self) -> Result<()> {
        Ok(())
    }

    async fn discover(&self) -> Result<rdlt_connector::Catalog> {
        if self.script.fail_discover {
            return Err(ConnectorError::new(
                ConnectorErrorKind::Transient,
                "discover failed",
            ));
        }
        self.streams()
            .catalog()
            .map_err(|_| ConnectorError::internal("the script names a stream twice"))
    }

    fn streams(&self) -> Streams<Self> {
        let streams = self.script.streams.iter().enumerate();
        streams.fold(Streams::new(), |streams, (index, stream)| {
            streams.with(Scripted {
                index,
                name: stream.name.clone(),
                checkpointing: stream.checkpointing,
                declares_schema: stream.declares_schema,
                replayable: stream.replayable,
            })
        })
    }
}

struct Scripted {
    index: usize,
    name: String,
    checkpointing: Checkpointing,
    declares_schema: bool,
    replayable: bool,
}

/// The schema every scripted stream declares: one non-null `id`.
pub(crate) fn schema() -> TableSchema {
    TableSchema::new(vec![Field::new("id", LogicalType::Int64, false)])
        .expect("one field is a valid schema")
}

impl ReadStream<ScriptSource> for Scripted {
    type Cursor = Offset;

    fn spec(&self) -> StreamSpec {
        let spec = StreamSpec::new(StreamName::new(&self.name).expect("valid stream name"))
            .with_read_modes([ReadMode::Full, ReadMode::Incremental])
            .with_checkpointing(self.checkpointing)
            .with_replayable(self.replayable);
        if self.declares_schema {
            spec.with_schema(schema())
        } else {
            spec
        }
    }

    async fn plan(&self, source: &ScriptSource, state: &StreamState) -> Result<PartitionPlan> {
        let planned = PartitionPlan::from(self.partitions(source, state).await?);
        Ok(match source.script.planning_of(self.index) {
            Planning::Phased => planned.phase(state.phase.map_or(0, |phase| phase + 1)),
            _ => planned,
        })
    }

    async fn partitions(
        &self,
        source: &ScriptSource,
        _state: &StreamState,
    ) -> Result<Vec<Partition>> {
        let stream = &source.script.streams[self.index];
        stream.plans.fetch_add(1, Ordering::SeqCst);
        let wait = stream.plan_wait;
        if !wait.is_zero() {
            tokio::time::sleep(wait).await;
        }
        let planning = source.script.planning_of(self.index);
        if planning == Planning::Fails {
            return Err(ConnectorError::data("planning failed"));
        }
        if planning == Planning::Transient {
            let kind = ConnectorErrorKind::Transient;
            return Err(ConnectorError::new(kind, "planning failed for now"));
        }
        let count = source.script.streams[self.index].rows.len();
        let named = (0..count).chain((planning == Planning::Twice).then_some(0));
        Ok(named
            .map(|index| Partition::new(PartitionId::parse(format!("p{index}")).expect("valid id")))
            .collect())
    }

    async fn read(
        &self,
        source: &ScriptSource,
        partition: &Partition,
        cursor: Offset,
        out: &mut Emitter<Offset>,
    ) -> Result<()> {
        let script = &source.script;
        script.reads.fetch_add(1, Ordering::SeqCst);
        let reading = script.reading.fetch_add(1, Ordering::SeqCst) + 1;
        script.peak_reading.fetch_max(reading, Ordering::SeqCst);
        let result = self.read_rows(script, partition, cursor, out).await;
        script.reading.fetch_sub(1, Ordering::SeqCst);
        result
    }

    async fn committed(
        &self,
        source: &ScriptSource,
        cursors: &[(PartitionId, Offset)],
    ) -> Result<()> {
        if !source.script.ack_wait.is_zero() {
            tokio::time::sleep(source.script.ack_wait).await;
        }
        let limited =
            source
                .script
                .limited_acks
                .try_update(Ordering::SeqCst, Ordering::SeqCst, |left| {
                    left.checked_sub(1)
                });
        if limited.is_ok() {
            source
                .script
                .refused_at
                .lock()
                .push(tokio::time::Instant::now());
            let wait = source
                .script
                .limited_wait
                .lock()
                .unwrap_or(Duration::from_secs(60));
            return Err(ConnectorError::rate_limited(
                "acknowledgements are limited",
                Some(wait),
            ));
        }
        if source.script.fail_ack {
            return Err(ConnectorError::data("acknowledging failed"));
        }
        let mut acks = source.script.acks.lock();
        for (partition, offset) in cursors {
            acks.push((self.name.clone(), partition.to_string(), offset.next));
        }
        source
            .script
            .told_at
            .lock()
            .push(tokio::time::Instant::now());
        Ok(())
    }
}

impl Scripted {
    async fn read_rows(
        &self,
        script: &Script,
        partition: &Partition,
        cursor: Offset,
        out: &mut Emitter<Offset>,
    ) -> Result<()> {
        let stream = &script.streams[self.index];
        let index: usize = partition.id().as_str()[1..]
            .parse()
            .expect("partition ids are p<n>");
        if stream.hang == Hang::Partition(index) {
            std::future::pending::<()>().await;
        }
        if !stream.replayable {
            self.forgotten(script, partition, cursor)?;
        }
        let mut next = cursor.next;
        let mut batches = 0;
        loop {
            let rows = stream.rows[index].load(Ordering::SeqCst);
            if next >= rows {
                if stream.idle && stream.idle_flag.load(Ordering::SeqCst) {
                    tokio::time::sleep(Duration::from_millis(100)).await;
                    self.checkpoint_if_asked(script, stream, next, out).await?;
                    out.behind(0, Headroom::default()).await?;
                    continue;
                }
                break;
            }
            let batch = script.batches.fetch_add(1, Ordering::SeqCst) + 1;
            let fault = {
                let mut faults = script.faults.lock();
                let position = faults.iter().position(|fault| fault.batch == batch);
                position.map(|position| faults.remove(position))
            };
            if let Some(fault) = fault {
                let error = match fault.retry_after {
                    Some(after) => ConnectorError::rate_limited("scripted rate limit", Some(after)),
                    None => ConnectorError::new(fault.kind, "scripted failure"),
                };
                return Err(error);
            }
            let end = (next + stream.batch_rows).min(rows);
            push(stream.push, index, next..end, out).await?;
            script.pushed.fetch_add(end - next, Ordering::SeqCst);
            next = end;
            batches += 1;
            match self.checkpointing {
                Checkpointing::Natural if batches % stream.checkpoint_every == 0 => {
                    out.checkpoint(&Offset { next }).await?;
                }
                Checkpointing::Natural => {}
                Checkpointing::OnDemand => {
                    self.checkpoint_if_asked(script, stream, next, out).await?;
                }
            }
        }
        if stream.hang == Hang::AtEnd {
            std::future::pending::<()>().await;
        }
        if stream.final_checkpoint {
            out.checkpoint(&Offset { next }).await?;
        }
        Ok(())
    }

    /// Refuses a read of a stream that cannot read again from before where it acknowledged:
    /// those rows are gone, until the read moves past them.
    fn forgotten(&self, script: &Script, partition: &Partition, cursor: Offset) -> Result<()> {
        let id = partition.id().to_string();
        let acknowledged = script
            .acks
            .lock()
            .iter()
            .filter(|(name, acked, _)| *name == self.name && *acked == id)
            .map(|(_, _, next)| *next)
            .max();
        if acknowledged.is_some_and(|acknowledged| cursor.next < acknowledged) {
            script.early_reads.fetch_add(1, Ordering::SeqCst);
            return Err(ConnectorError::new(
                ConnectorErrorKind::Transient,
                "the rows before the acknowledged position are gone",
            ));
        }
        Ok(())
    }

    async fn checkpoint_if_asked(
        &self,
        script: &Script,
        stream: &ScriptStream,
        next: u64,
        out: &mut Emitter<Offset>,
    ) -> Result<()> {
        if out.checkpoint_due() {
            script.asked.store(true, Ordering::SeqCst);
            if stream.checkpointing == Checkpointing::OnDemand {
                out.checkpoint(&Offset { next }).await?;
            }
        }
        Ok(())
    }
}

/// The id of row `offset` of `partition`.
pub(crate) fn id(partition: usize, offset: u64) -> i64 {
    i64::try_from(partition * 1_000_000).unwrap_or(i64::MAX)
        + i64::try_from(offset).unwrap_or(i64::MAX)
}

async fn push(
    kind: PushKind,
    partition: usize,
    offsets: std::ops::Range<u64>,
    out: &mut Emitter<Offset>,
) -> Result<()> {
    let ids: Vec<i64> = offsets.map(|offset| id(partition, offset)).collect();
    match kind {
        PushKind::Arrow => {
            let batch = RecordBatch::try_from_iter([("id", Arc::new(Int64Array::from(ids)) as _)]);
            out.batch(batch.expect("one column makes a batch")).await
        }
        PushKind::Json => {
            let rows: Vec<_> = ids.iter().map(|id| json!({ "id": id })).collect();
            out.rows(&rows).await
        }
        PushKind::WrongType => {
            let text = StringArray::from_iter_values(ids.iter().map(ToString::to_string));
            let batch = RecordBatch::try_from_iter([("id", Arc::new(text) as _)]);
            out.batch(batch.expect("one column makes a batch")).await
        }
        PushKind::Nulls => {
            let nulls = Int64Array::from(vec![None::<i64>; ids.len()]);
            let batch = RecordBatch::try_from_iter([("id", Arc::new(nulls) as _)]);
            out.batch(batch.expect("one column makes a batch")).await
        }
    }
}
