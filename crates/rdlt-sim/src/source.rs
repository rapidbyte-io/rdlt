//! The simulated source: serves the world's workload, with faults.

mod forgets;
mod plans;
mod push;
mod serving;
#[cfg(test)]
mod tests;

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use rdlt_connector::{
    Checkpointing, ConnectContext, ConnectorError, Cursor, Emitter, Field, Headroom, LogicalType,
    Partition, PartitionId, PartitionPlan, ReadMode, ReadStream, Result, SourceConnector,
    StreamName, StreamSpec, StreamState, Streams, TableSchema,
};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use plans::PlannedRead;
pub(crate) use plans::{Findings, Plans};
pub(crate) use push::json_push;
use push::{batch, json_rows};
use serving::{Marks, Serving, at, ended};

use crate::oracle::aside;
use crate::owners::Live;
use crate::workload::{Excluded, Row, SimStream};
use crate::world::{FaultPoint, World};

/// Configuration of [`SimSource`]: the world to serve, and the secrets it was told.
#[derive(Debug, Deserialize, JsonSchema)]
pub struct SimSourceConfig {
    /// The world's registered name.
    pub world: String,
    /// The secrets its host resolved; a host that resolves nothing tells none.
    ///
    /// Left out of the schema: every handshake carries the schema over the simulated network,
    /// and bytes added there change what a seed's network faults do.
    #[schemars(skip)]
    pub told: Option<crate::world::Told>,
}

/// Serves every stream of a world's workload.
#[derive(Debug)]
pub struct SimSource {
    world: Arc<World>,
    /// What this connection's plans named and its reads did.
    plans: Arc<Plans>,
}

/// Where a simulated partition resumes.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SimCursor {
    /// The offset of the next row to read.
    pub next: u64,
    /// What the cursor carries beside its offset, so cursors press on the engine's budget.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub pad: String,
}

impl SourceConnector for SimSource {
    const ID: &'static str = "io.rapidbyte.sim";
    const VERSION: &'static str = "0.0.0";
    type Config = SimSourceConfig;

    async fn connect(config: SimSourceConfig, _context: &ConnectContext) -> Result<Self> {
        let world = World::named(&config.world)
            .ok_or_else(|| ConnectorError::config(format!("no world named {}", config.world)))?;
        world.heard.hear(config.told.as_ref());
        let plans = world.connected();
        Ok(Self { world, plans })
    }

    async fn check(&self) -> Result<()> {
        Ok(())
    }

    fn streams(&self) -> Streams<Self> {
        let streams = self.world.workload.streams.iter().enumerate();
        streams.fold(Streams::new(), |streams, (index, stream)| {
            streams.with(SimStreamReader {
                index,
                checkpointing: stream.checkpointing,
                schema: schema(stream),
                key: (stream.keys > 0 && !stream.plan_key).then(|| stream.key_columns()),
                replayable: stream.replayable,
            })
        })
    }
}

/// The schema a simulated stream declares: its base columns, the key of a merge stream, the
/// drift columns it declares, and the columns its plan excludes.
///
/// Other drift columns are left out, so they are schema changes the pipeline's policy handles.
#[expect(
    clippy::missing_panics_doc,
    reason = "distinct column names always make a schema"
)]
pub fn schema(stream: &SimStream) -> TableSchema {
    let column = |name| Field::new(name, LogicalType::Int64, false);
    let mut columns = vec![
        column("id"),
        column("partition"),
        column("offset"),
        column("value"),
    ];
    if stream.keys > 0 {
        columns.push(column("key"));
    }
    if stream.keys > 0 && stream.composite {
        columns.push(Field::new("tag", LogicalType::Utf8, false));
    }
    for drift in &stream.drift {
        if let Some(declared) = &drift.declared {
            columns.push(Field::new(drift.name.as_str(), declared.clone(), true));
        }
    }
    if stream.fat > 0 {
        columns.push(Field::new(crate::fat::COLUMN, LogicalType::Json, true));
    }
    for Excluded { name, shape } in &stream.excluded.columns {
        columns.push(Field::new(name.as_str(), shape.logical.clone(), true));
    }
    TableSchema::new(columns).expect("the simulated schema has distinct names")
}

struct SimStreamReader {
    index: usize,
    checkpointing: Checkpointing,
    schema: TableSchema,
    /// The primary key the catalog names.
    key: Option<Vec<&'static str>>,
    replayable: bool,
}

impl SimStreamReader {
    fn stream<'a>(&self, source: &'a SimSource) -> &'a SimStream {
        &source.world.workload.streams[self.index]
    }
}

impl ReadStream<SimSource> for SimStreamReader {
    type Cursor = SimCursor;

    fn spec(&self) -> StreamSpec {
        let name = format!("s{}", self.index);
        let spec =
            StreamSpec::new(StreamName::new(name).expect("simulated stream names are valid"))
                .with_schema(self.schema.clone())
                .with_read_modes([ReadMode::Full, ReadMode::Incremental])
                .with_checkpointing(self.checkpointing)
                .with_replayable(self.replayable);
        match &self.key {
            Some(key) => spec.with_primary_key(key.iter().copied()),
            None => spec,
        }
    }

    async fn partitions(&self, source: &SimSource, _state: &StreamState) -> Result<Vec<Partition>> {
        source.world.hang(FaultPoint::Partitions).await;
        if let Some(fault) = source.world.fault(FaultPoint::Partitions) {
            return Err(fault);
        }
        let stream = self.stream(source);
        let named = |index: &usize| source.world.named.names(self.index, *index);
        Ok((0..stream.partitions.len())
            .filter(named)
            .map(|index| {
                let id = PartitionId::parse(format!("p{index}")).expect("valid partition id");
                if stream.unbounded {
                    Partition::new(id).unbounded()
                } else {
                    Partition::new(id)
                }
            })
            .collect())
    }

    async fn plan(&self, source: &SimSource, state: &StreamState) -> Result<PartitionPlan> {
        let partitions = self.partitions(source, state).await?;
        let named = partitions
            .iter()
            .map(partition_index)
            .collect::<Result<BTreeSet<usize>>>()?;
        source.plans.answered(self.index, named);
        let world = &source.world;
        let stream = self.stream(source);
        if !(world.workload.features.churn && stream.follows) {
            return Ok(PartitionPlan::new(partitions));
        }
        // As a log's listing says where each partition ends: a plan in the phase state records
        // resumes each partition from where it was committed, never from here.
        let starts = partitions
            .iter()
            .map(|partition| {
                let index = partition_index(partition)?;
                let rows = stream.rows(index, world.phase()).len();
                let newest = SimCursor {
                    next: world.available(self.index, index, rows) as u64,
                    pad: String::new(),
                };
                let version = <Self as ReadStream<SimSource>>::CURSOR_VERSION;
                let cursor = Cursor::encode(version, &newest).expect("a simulated cursor encodes");
                Ok((partition.id().clone(), cursor))
            })
            .collect::<Result<Vec<_>>>()?;
        let plan = PartitionPlan::new(partitions);
        Ok(starts
            .into_iter()
            .fold(plan, |plan, (id, cursor)| plan.start(id, cursor)))
    }

    async fn read(
        &self,
        source: &SimSource,
        partition: &Partition,
        cursor: SimCursor,
        out: &mut Emitter<SimCursor>,
    ) -> Result<()> {
        let world = &source.world;
        // Counted among its world's reads until it ends or is dropped.
        let _read = Live::of(&[&world.owners.reads]);
        let stream = self.stream(source);
        let index = partition_index(partition)?;
        // Counted among its connection's reads of the partition, which its plans hold it to.
        let reading = source.plans.read(self.index, index);
        if !stream.replayable {
            let key = (stream.name.clone(), partition.id().to_string());
            forgets::admit(world, &key, cursor.next)?;
        }
        let given = out.resumes().then_some(&cursor);
        world.reports.started(&stream.name, partition.id(), given);
        let rows = stream.rows(index, world.phase());
        let marks = Marks::of(stream, world, self.index, partition);
        let mut next = usize::try_from(cursor.next).unwrap_or(usize::MAX);
        let started = next;
        let mut batches = 0;
        loop {
            let arrived = world.available(self.index, index, rows.len());
            let available = stream.servable(index, world.phase(), arrived);
            let serving = Serving {
                reading: &reading,
                available,
                marks,
            };
            self.serve(source, out, rows, &mut next, serving, &mut batches)
                .await?;
            // A read that follows a partition that never ends waits for its next rows.
            if !(out.follows() && partition.is_unbounded()) {
                break;
            }
            if marks.at(next, rows.len()) {
                self.checkpoint(source, out, &reading, next).await?;
            }
            // As a log does, it says how far behind its newest rows it is; and it asks for the
            // stream to be planned again, which changes nothing unless its world named other
            // partitions since.
            out.behind(arrived.saturating_sub(next) as u64, Headroom::default())
                .await?;
            out.replan().await?;
            if !self
                .arrival(source, out, (&reading, marks), rows.len(), next)
                .await?
            {
                ended(world, self.index, &reading, started..next);
                return Ok(());
            }
        }
        // A read that sent nothing says nothing of where it is, at every other position: its
        // host then reports the cursor it read from, which the source never sent.
        let silent = next == started && (index + started).is_multiple_of(2);
        if marks.last && !silent {
            self.checkpoint(source, out, &reading, next).await?;
        }
        ended(world, self.index, &reading, started..next);
        Ok(())
    }

    async fn committed(
        &self,
        source: &SimSource,
        cursors: &[(PartitionId, SimCursor)],
    ) -> Result<()> {
        let heard = committed(self.stream(source), &source.world, cursors);
        // Heard, and then its answer may never come.
        source.world.hang(FaultPoint::Acknowledge).await;
        heard
    }
}

impl SimStreamReader {
    /// Sends the checkpoint at row `next` of the partition `reading` reads, which the source
    /// remembers it sent and its connection that the engine took.
    async fn checkpoint(
        &self,
        source: &SimSource,
        out: &mut Emitter<SimCursor>,
        reading: &PlannedRead<'_>,
        next: usize,
    ) -> Result<()> {
        let cursor = at(&source.world, next);
        let id =
            PartitionId::parse(format!("p{}", reading.partition())).expect("valid partition id");
        let stream = self.stream(source);
        source.world.reports.note(&stream.name, &id, &cursor);
        if !stream.replayable {
            forgets::sent(
                &source.world,
                (stream.name.clone(), id.to_string()),
                cursor.next,
            );
        }
        let encoded = aside(|| serde_json::to_vec(&cursor).map_or(0, |bytes| bytes.len()));
        source.world.pushes.cursor(encoded);
        out.checkpoint(&cursor).await?;
        reading.took(cursor.next);
        Ok(())
    }

    /// Serves `rows` from `next` up to what `serving` says, counting `batches`.
    async fn serve(
        &self,
        source: &SimSource,
        out: &mut Emitter<SimCursor>,
        rows: &[Row],
        next: &mut usize,
        serving: Serving<'_>,
        batches: &mut u64,
    ) -> Result<()> {
        let available = serving.available;
        let world = &source.world;
        let stream = self.stream(source);
        let held = rows.len();
        while *next < available {
            world.latency().await;
            if let Some(fault) = world.fault(FaultPoint::Read) {
                return Err(fault);
            }
            let end = (*next + usize::try_from(stream.batch_rows).unwrap_or(1)).min(available);
            let rows = &rows[*next..end];
            if stream.json && stream.fat == 0 && *batches % 4 == 2 {
                // As a source holding its rows as JSON values pushes them.
                let (objects, _held) = aside(|| {
                    let objects = json_rows(stream, rows);
                    let lines = objects.iter().map(|object| object.get().len() + 1).sum();
                    let held = world.pushes.hold(lines);
                    (objects, held)
                });
                out.rows(&objects).await?;
            } else if stream.json {
                let spaces = world.pressure().spaces;
                let (push, _held) = aside(|| {
                    let push = json_push(stream, rows, *batches % 2 == 1, spaces);
                    let held = world.pushes.hold(push.len());
                    (push, held)
                });
                out.json(push).await?;
            } else {
                let ballast = world.pressure().ballast;
                let (batch, _held) = aside(|| {
                    let batch = batch(stream, rows, ballast);
                    let held = world.pushes.hold(batch.get_array_memory_size());
                    (batch, held)
                });
                out.batch(batch).await?;
            }
            serving.reading.pushed();
            *next = end;
            *batches += 1;
            let due = match stream.checkpointing {
                Checkpointing::OnDemand => out.checkpoint_due(),
                Checkpointing::Natural => (*batches).is_multiple_of(stream.checkpoint_every),
            };
            if due && serving.marks.at(end, held) {
                self.checkpoint(source, out, serving.reading, *next).await?;
            }
        }
        Ok(())
    }

    /// Waits until more of the `rows` rows of the partition `reading` reads than `next` have
    /// arrived: false once the read is asked to stop instead.
    ///
    /// It wakes now and then to answer a barrier, as a source waiting for data does, where its
    /// `marks` let it checkpoint.
    async fn arrival(
        &self,
        source: &SimSource,
        out: &mut Emitter<SimCursor>,
        (reading, marks): (&PlannedRead<'_>, Marks),
        rows: usize,
        next: usize,
    ) -> Result<bool> {
        let world = &source.world;
        loop {
            let arrived = world.arrived.notified();
            tokio::pin!(arrived);
            arrived.as_mut().enable();
            let count = world.available(self.index, reading.partition(), rows);
            let stream = self.stream(source);
            if stream.servable(reading.partition(), world.phase(), count) > next {
                return Ok(true);
            }
            tokio::select! {
                biased;
                () = out.stopped() => return Ok(false),
                () = &mut arrived => {}
                () = tokio::time::sleep(WAKE) => {
                    if marks.at(next, rows) && out.checkpoint_due() {
                        self.checkpoint(source, out, reading, next).await?;
                    }
                }
            }
        }
    }
}

/// How long a read waiting for rows sleeps before it looks for a barrier to answer.
const WAKE: Duration = Duration::from_millis(50);

/// Hears `stream`'s `cursors` are committed, in `world`.
fn committed(
    stream: &SimStream,
    world: &World,
    cursors: &[(PartitionId, SimCursor)],
) -> Result<()> {
    let name = StreamName::new(&stream.name).expect("valid stream name");
    for (partition, cursor) in cursors {
        // A position it was not sent goes unheard, and the rest apply.
        if !world
            .reports
            .hear(&stream.name, partition, cursor, cursor.next)?
        {
            continue;
        }
        if !stream.replayable {
            // It forgets the rows before what it hears; the oracle checks they landed once the
            // phase is over.
            let key = (stream.name.clone(), partition.to_string());
            let mut acknowledged = world.acknowledged.lock();
            let furthest = acknowledged.entry(key).or_default();
            *furthest = (*furthest).max(cursor.next);
        }
        // Told late, it may hear of a commit after a newer one restarted or reset the partition.
        let committed = world.store.lock().landed(&name, partition);
        if committed.is_none_or(|committed| cursor.next > committed) {
            world.violation(format!(
                "stream {name} partition {partition}: acknowledged offset {} beyond the \
                 furthest committed {committed:?}",
                cursor.next
            ));
        }
    }
    match world.fault(FaultPoint::Acknowledge) {
        Some(fault) => Err(fault),
        None => Ok(()),
    }
}

fn partition_index(partition: &Partition) -> Result<usize> {
    partition
        .id()
        .as_str()
        .strip_prefix('p')
        .and_then(|index| index.parse().ok())
        .ok_or_else(|| ConnectorError::data(format!("no partition {}", partition.id())))
}
