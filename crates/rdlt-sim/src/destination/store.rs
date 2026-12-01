//! The destination's store: tables every pipeline shares, each pipeline's epoch, state and
//! staging, and how a commit publishes into them.

use std::collections::BTreeMap;
use std::hash::{DefaultHasher, Hash, Hasher};
use std::sync::Arc;

use arrow_array::RecordBatch;
use rdlt_connector::merge::{Merged, failed, merge_children_sparse, merge_sparse};
use rdlt_connector::{
    CommitMeta, ConnectorError, Epoch, Fence, GenerationId, MergeKey, PartitionId, PipelineId,
    ReadMode, Receipt, Result, SegmentId, StateChange, StateEntry, StateKey, StateRecord,
    StreamName, TablePath, TableRef,
};

use super::read::{names, next_offset};
use super::running::Running;
use super::{Stored, cells, columns, merged};
use crate::reached::{Reach, Reached};
use crate::world::World;

/// The destination's contents, kept in its world: tables every pipeline shares, and each
/// pipeline's own epoch, state and staging.
#[derive(Debug, Default)]
pub(crate) struct Store {
    pub(super) pipelines: BTreeMap<PipelineId, PipelineStore>,
    /// Staged rows, by the pipeline whose session staged them and their segment.
    pub(super) staged: BTreeMap<(PipelineId, SegmentId), Vec<Staged>>,
    pub(super) names: BTreeMap<TablePath, String>,
    pub(super) tables: BTreeMap<String, Table>,
    /// The furthest any commit moved each partition, by stream and partition, kept once a later
    /// commit deletes its cursor: a source may be told a commit landed after the next moved its
    /// stream on.
    landed: BTreeMap<(StreamName, PartitionId), u64>,
    /// Tries of commits answered transiently whose transactions still run.
    pub(super) running: Vec<Running>,
    /// The rows every commit so far published, by the stream whose table, or child table, took
    /// them.
    pub(super) rows_published: BTreeMap<String, u64>,
}

/// What the destination keeps for one pipeline.
#[derive(Debug, Default)]
pub(super) struct PipelineStore {
    pub(super) epoch: Epoch,
    /// The receipt of the pipeline's last commit that landed.
    pub(super) landed: Option<Receipt>,
    pub(super) state: BTreeMap<String, StateRecord>,
    /// The generations of full reads completed, by stream and the phase they completed in, each
    /// with the epoch of the session whose commit completed it.
    ///
    /// A run that read a stream twice would complete the same generation twice, and count once.
    pub(super) completions: BTreeMap<(String, usize), BTreeMap<GenerationId, Epoch>>,
}

#[derive(Debug)]
pub(super) struct Staged {
    pub(super) table: String,
    pub(super) generation: Option<GenerationId>,
    pub(super) merge: Option<MergeKey>,
    pub(super) rows: Vec<Stored>,
}

#[derive(Debug, Default)]
pub(super) struct Table {
    /// The pipeline the table belongs to: the first to refer to it.
    pub(super) owner: Option<PipelineId>,
    pub(super) columns: columns::Columns,
    pub(super) published: Vec<Stored>,
    pub(super) generations: BTreeMap<GenerationId, Vec<Stored>>,
    /// A change stream's tombstones: the rows its merges removed outright, which no change
    /// sequenced before their removal brings back.
    pub(super) tombstones: Vec<RecordBatch>,
}

/// The rows a commit published, by table.
pub(super) type Rows = Vec<(String, Vec<Stored>)>;

/// A merge table's rows once a commit merges into it, and its tombstones.
struct Plan {
    table: String,
    published: Vec<Stored>,
    tombstones: Vec<RecordBatch>,
}

/// A digest of everything a destination holds: its tables' columns and rows, each pipeline's
/// state and last commit that landed, and how far commits moved each partition.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Digest(u64);

impl crate::seed::Recorded for Digest {
    fn recorded(&self) -> serde_json::Map<String, serde_json::Value> {
        serde_json::Map::from_iter([("digest".to_owned(), serde_json::json!(self.0))])
    }
}

impl Store {
    /// A digest of everything the store holds.
    pub(crate) fn digest(&self) -> Digest {
        let mut hasher = DefaultHasher::new();
        self.hash_tables(&mut hasher);
        for (pipeline, store) in &self.pipelines {
            pipeline.to_string().hash(&mut hasher);
            format!("{:?}", store.state).hash(&mut hasher);
            format!("{:?}", store.landed).hash(&mut hasher);
        }
        format!("{:?}", self.landed).hash(&mut hasher);
        Digest(hasher.finish())
    }

    /// A digest of the tables alone: their columns and published rows.
    pub(crate) fn tables_digest(&self) -> Digest {
        let mut hasher = DefaultHasher::new();
        self.hash_tables(&mut hasher);
        Digest(hasher.finish())
    }

    fn hash_tables(&self, hasher: &mut DefaultHasher) {
        for (name, table) in &self.tables {
            name.hash(hasher);
            format!("{:?}", table.columns).hash(hasher);
            for row in &table.published {
                format!("{:?}", row.cells).hash(hasher);
            }
        }
    }

    /// Whether the table of `stream` exists.
    pub(crate) fn has_table(&self, stream: &str) -> bool {
        TablePath::new([stream])
            .ok()
            .and_then(|path| self.names.get(&path))
            .is_some_and(|name| self.tables.contains_key(name))
    }

    /// The table `table` refers to, claimed for `pipeline`'s session at `epoch` where no pipeline
    /// owns it yet, its name recorded for its path; another pipeline's table is refused as
    /// `table_owned`, and a claim by a session a newer one fenced as fenced, since a drop may
    /// have released the table from it.
    pub(super) fn claim(
        &mut self,
        pipeline: &PipelineId,
        epoch: Epoch,
        table: &TableRef,
    ) -> Result<&mut Table> {
        let unclaimed = self
            .tables
            .get(&*table.name)
            .is_none_or(|table| table.owner.is_none());
        if unclaimed && self.epoch(pipeline) != epoch {
            return Err(ConnectorError::fenced(format!(
                "pipeline {pipeline} has a session newer than epoch {epoch}"
            )));
        }
        let entry = self.tables.entry(table.name.to_string()).or_default();
        let owner = entry.owner.get_or_insert_with(|| pipeline.clone());
        if owner != pipeline {
            return Err(ConnectorError::table_owned(&table.name, owner.as_str()));
        }
        self.names
            .insert(table.path.clone(), table.name.to_string());
        Ok(entry)
    }

    /// The rows published to the table of `stream`.
    pub(crate) fn published(&self, stream: &str) -> Vec<Stored> {
        TablePath::new([stream])
            .ok()
            .and_then(|path| self.names.get(&path))
            .and_then(|name| self.tables.get(name))
            .map(|table| table.published.clone())
            .unwrap_or_default()
    }

    /// Every pipeline's state records.
    pub(crate) fn states(&self) -> impl Iterator<Item = &BTreeMap<String, StateRecord>> {
        self.pipelines.values().map(|store| &store.state)
    }

    /// The furthest any pipeline's commit moved `partition` of `stream`, where one did.
    pub(crate) fn landed(&self, stream: &StreamName, partition: &PartitionId) -> Option<u64> {
        self.landed
            .get(&(stream.clone(), partition.clone()))
            .copied()
    }

    /// Where `pipeline`'s state holds each partition, by the names of its stream and its own.
    pub(super) fn positions(&self, pipeline: &PipelineId) -> BTreeMap<(String, String), u64> {
        let Some(store) = self.pipelines.get(pipeline) else {
            return BTreeMap::new();
        };
        store
            .state
            .keys()
            .filter_map(|key| match StateKey::parse(key) {
                Ok(StateKey::Partition(stream, partition)) => {
                    let next = next_offset(&store.state, &stream, &partition)?;
                    Some(((stream.to_string(), partition.to_string()), next))
                }
                _ => None,
            })
            .collect()
    }

    /// The epoch of `pipeline`'s newest session.
    pub(super) fn epoch(&self, pipeline: &PipelineId) -> Epoch {
        self.pipelines
            .get(pipeline)
            .map_or_else(Epoch::default, |store| store.epoch)
    }

    /// `pipeline`'s fence row: its epoch and the receipt of its last commit that landed.
    pub(super) fn fence(&self, pipeline: &PipelineId) -> Fence {
        Fence {
            epoch: self.epoch(pipeline),
            landed: self
                .pipelines
                .get(pipeline)
                .and_then(|store| store.landed.clone()),
        }
    }

    /// Publishes the segments of `meta` that `pipeline` staged and swaps in the generations it
    /// finishes; returns the rows published, by table, and the paths the commit reached.
    ///
    /// Every merge table's merge is planned before any table changes, through the SDK's Arrow
    /// merge: a merge it refuses fails the commit whole, with every table and what was staged
    /// as it was.
    pub(super) fn publish(
        &mut self,
        pipeline: &PipelineId,
        meta: &CommitMeta,
    ) -> Result<(Rows, Reached)> {
        let (plans, reached) = self.plan(pipeline, meta)?;
        let mut published = Vec::new();
        // What the session staged in a segment the load abandoned is never published.
        self.staged.retain(|(staged, segment), _| {
            staged != pipeline || !meta.abandoned.contains(*segment)
        });
        for segment in meta.segments.iter() {
            let staged = self.staged.remove(&(pipeline.clone(), segment));
            for staged in staged.unwrap_or_default() {
                if let Some(stream) = self.stream_of(&staged.table) {
                    let rows = u64::try_from(staged.rows.len()).unwrap_or(u64::MAX);
                    *self.rows_published.entry(stream).or_default() += rows;
                }
                published.push((staged.table.clone(), staged.rows.clone()));
                if staged.merge.is_some() {
                    continue;
                }
                let table = self.tables.entry(staged.table).or_default();
                match staged.generation {
                    Some(generation) => table
                        .generations
                        .entry(generation)
                        .or_default()
                        .extend(staged.rows),
                    None => table.published.extend(staged.rows),
                }
            }
        }
        for plan in plans {
            let table = self.tables.entry(plan.table).or_default();
            table.published = plan.published;
            table.tombstones = plan.tombstones;
        }
        self.finish(meta);
        Ok((published, reached))
    }

    /// The stream whose table, or child table, is named `physical`.
    fn stream_of(&self, physical: &str) -> Option<String> {
        let (path, _) = self.names.iter().find(|(_, named)| *named == physical)?;
        path.segments().next().map(ToOwned::to_owned)
    }

    /// The merges of `meta`'s segments that `pipeline` staged into their merge tables, and of
    /// the child tables whose roots they publish; changes nothing.
    fn plan(&self, pipeline: &PipelineId, meta: &CommitMeta) -> Result<(Vec<Plan>, Reached)> {
        let mut merging: BTreeMap<&str, (&MergeKey, Vec<&Stored>)> = BTreeMap::new();
        for segment in meta.segments.iter() {
            let staged = self.staged.get(&(pipeline.clone(), segment));
            for staged in staged.into_iter().flatten() {
                if let Some(key) = &staged.merge {
                    let (_, rows) = merging.entry(&staged.table).or_insert((key, Vec::new()));
                    rows.extend(&staged.rows);
                }
            }
        }
        for child in &meta.child_tables {
            merging
                .entry(child.table.as_ref())
                .or_insert((&child.merge, Vec::new()));
        }
        let mut plans = Vec::new();
        let mut reached = Reached::default();
        for (&name, (key, incoming)) in &merging {
            let table = self.tables.get(name);
            // A child table no row has reached holds no children to replace.
            if table.is_none() && incoming.is_empty() {
                reached.add(Reach::EmptyChild);
                continue;
            }
            let columns = table.map(|table| table.columns.clone()).unwrap_or_default();
            let schema = merged::schema(&columns);
            let mut sources = merged::Sources::default();
            let published = sources.read(table.into_iter().flat_map(|table| &table.published));
            let incoming = sources.read(incoming.iter().copied());
            let merged = match &key.root {
                None => {
                    let buried = table.map_or(&[][..], |table| table.tombstones.as_slice());
                    merge_sparse(&schema, &published, buried, &incoming, key)
                        .map_err(|error| failed("merging rows", error))?
                }
                Some(root) => {
                    let roots: Vec<RecordBatch> = merging
                        .get(root.table.as_ref())
                        .into_iter()
                        .flat_map(|(_, rows)| rows.iter().map(|row| row.row.clone()))
                        .collect();
                    let rows =
                        merge_children_sparse(&schema, &published, &incoming, key, root, &roots)
                            .map_err(|error| failed("merging child rows", error))?;
                    Merged {
                        rows,
                        tombstones: Vec::new(),
                    }
                }
            };
            plans.push(Plan {
                table: name.to_owned(),
                published: sources.restored(&merged.rows, &columns, &mut reached)?,
                tombstones: merged.tombstones,
            });
        }
        Ok((plans, reached))
    }

    /// Swaps in the generations `meta` finishes, each table's rows replaced whole, and drops the
    /// tables it drops.
    fn finish(&mut self, meta: &CommitMeta) {
        for (path, generation) in &meta.finish_generations {
            let Some(name) = self.names.get(path).cloned() else {
                continue;
            };
            let table = self.tables.entry(name).or_default();
            table.published = table.generations.remove(generation).unwrap_or_default();
            table.generations.clear();
            table.tombstones = Vec::new();
        }
        for dropped in &meta.drop_tables {
            self.tables.remove(&**dropped);
            self.names.retain(|_, name| **name != **dropped);
        }
    }

    /// The identifiers of the tables `pipeline` owns.
    pub(super) fn owned_by(&self, pipeline: &PipelineId) -> Vec<Arc<str>> {
        let owns = |table: &Table| table.owner.as_ref() == Some(pipeline);
        let owned = self.tables.iter().filter(|(_, table)| owns(table));
        owned.map(|(name, _)| Arc::from(name.as_str())).collect()
    }

    /// Refuses `meta` where a table whose generation it swaps in, or which it drops, belongs to a
    /// pipeline other than `pipeline`.
    pub(super) fn owned(&self, pipeline: &PipelineId, meta: &CommitMeta) -> Result<()> {
        let swapped = meta
            .finish_generations
            .iter()
            .filter_map(|(path, _)| self.names.get(path).map(String::as_str));
        let dropped = meta.drop_tables.iter().map(|dropped| &**dropped);
        for name in swapped.chain(dropped) {
            if let Some(owner) = self.tables.get(name).and_then(|table| table.owner.as_ref())
                && owner != pipeline
            {
                return Err(ConnectorError::table_owned(name, owner.as_str()));
            }
        }
        Ok(())
    }

    /// Applies the state changes of `meta` to `pipeline`'s state, checking that no partition's
    /// cursor moves backwards and counting completed full reads.
    pub(super) fn apply(&mut self, world: &World, pipeline: &PipelineId, meta: &CommitMeta) {
        let store = self.pipelines.entry(pipeline.clone()).or_default();
        for change in &meta.state_delta {
            match change {
                StateChange::Put(record) => {
                    match StateEntry::from_record(record) {
                        Ok(StateEntry::Partition {
                            stream, partition, ..
                        }) => {
                            let before = next_offset(&store.state, &stream, &partition);
                            store.state.insert(record.key.clone(), record.clone());
                            let after = next_offset(&store.state, &stream, &partition);
                            if before.is_some_and(|before| after < Some(before)) {
                                world.violation(format!(
                                    "stream {stream} partition {partition}: cursor moved back \
                                     from {before:?} to {after:?}"
                                ));
                            }
                            if let Some(after) = after {
                                let furthest = self.landed.entry((stream, partition)).or_default();
                                *furthest = (*furthest).max(after);
                            }
                            continue;
                        }
                        Ok(StateEntry::Completed {
                            stream,
                            generations,
                        }) => {
                            // The read that just completed is the newest in the list.
                            let key = (stream.to_string(), world.phase());
                            let newest = generations.last().copied();
                            if let Some(newest) = newest {
                                let completed = store.completions.entry(key).or_default();
                                completed.entry(newest).or_insert(meta.key.epoch);
                            }
                        }
                        Ok(_) => {}
                        Err(error) => world.violation(format!("unreadable state record: {error}")),
                    }
                    store.state.insert(record.key.clone(), record.clone());
                }
                StateChange::Delete(key) => {
                    store.state.remove(key);
                }
            }
        }
    }

    /// Checks that every row just published to a stream's table lies before its partition's
    /// cursor `pipeline` committed, and, for an incremental stream, not below where `held` says
    /// the destination held the partition before the commit.
    pub(super) fn check_cursors(
        &self,
        world: &World,
        pipeline: &PipelineId,
        published: &[(String, Vec<Stored>)],
        held: &BTreeMap<(String, String), u64>,
    ) {
        let Some(store) = self.pipelines.get(pipeline) else {
            return;
        };
        // A change stream's rows carry positions of their own, which its oracle checks.
        if !world.changes.streams.is_empty() {
            return;
        }
        for (table, rows) in published {
            let Some((path, _)) = self.names.iter().find(|(_, name)| *name == table) else {
                continue;
            };
            // A child table's rows carry no position; the oracle checks them against their rows.
            if path.segments().count() > 1 {
                continue;
            }
            let Some(stream) = path
                .segments()
                .next()
                .and_then(|name| StreamName::new(name).ok())
            else {
                continue;
            };
            let Some((_, names)) = names(&store.state, path) else {
                world.violation(format!("stream {stream}: rows published without names"));
                continue;
            };
            // Rows of an incremental stream land once, so none lands below where its partition was
            // held, unless a reset racing the runs moved the position back.
            let judged = incremental(world, &stream) && !world.reset.lock().contains(stream.name());
            let offset = offset_column(world, &stream);
            for row in rows {
                let number = |column: &str| cells::number(row, &names, column);
                let (Some(partition), Some(offset)) = (number("partition"), number(offset)) else {
                    world.violation(format!("stream {stream}: a row lacks its position"));
                    continue;
                };
                let partition =
                    PartitionId::parse(format!("p{partition}")).expect("valid partition id");
                let next = next_offset(&store.state, &stream, &partition);
                if next.is_none_or(|next| offset >= next) {
                    world.violation(format!(
                        "stream {stream} partition {partition}: row {offset} published past the \
                         committed cursor {next:?}"
                    ));
                }
                let key = (stream.to_string(), partition.to_string());
                if let Some(held) = held.get(&key).filter(|held| judged && offset < **held) {
                    world.violation(format!(
                        "stream {stream} partition {partition}: row {offset} published below the \
                         position {held} the destination held"
                    ));
                }
            }
        }
    }
}

/// The column `world`'s stream `stream` lands its rows' offsets in, as its transforms name it.
fn offset_column(world: &World, stream: &StreamName) -> &'static str {
    let streams = &world.workload.streams;
    let found = streams.iter().find(|found| found.name == stream.name());
    found.map_or("offset", |found| found.reshaping.offset())
}

/// Whether `world`'s stream `stream` is read incrementally in the phase its source serves: as
/// its workload draws it, or as an operator reads it part way.
fn incremental(world: &World, stream: &StreamName) -> bool {
    let streams = &world.workload.streams;
    let found = streams.iter().find(|found| found.name == stream.name());
    found.is_some_and(|found| found.reads[world.phase()] == ReadMode::Incremental)
        || world.read_part_way(stream.name())
}
