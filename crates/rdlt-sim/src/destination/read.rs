//! What the oracle reads from the store: published tables, committed cursors, completed full
//! reads and the streams a pipeline's state records.

use std::collections::BTreeMap;

use rdlt_connector::{
    Epoch, NameMap, PartitionId, PartitionState, PipelineId, StateEntry, StateKey, StateRecord,
    StreamName, TablePath,
};

use super::Stored;
use crate::source::SimCursor;
use crate::world::World;

/// What a table holds: its rows, and the name map naming its columns.
#[derive(Debug)]
pub(crate) struct Published {
    /// The table's identifier.
    pub(crate) physical: String,
    /// Each source column's identifiers, and its variants'.
    pub(crate) names: NameMap,
    /// Its rows.
    pub(crate) rows: Vec<Stored>,
}

/// What the table at `path` holds, if the destination has it.
pub(crate) fn published_table(world: &World, path: &TablePath) -> Option<Published> {
    let store = world.store.lock();
    let (physical, names) = store
        .pipelines
        .values()
        .find_map(|pipeline| names(&pipeline.state, path))?;
    let rows = store.tables.get(physical.as_str())?.published.clone();
    Some(Published {
        physical,
        names,
        rows,
    })
}

/// The paths of every table the destination holds for `stream`: its own and its child tables.
pub(crate) fn table_paths(world: &World, stream: &str) -> Vec<Vec<String>> {
    let store = world.store.lock();
    store
        .names
        .keys()
        .map(|path| {
            path.segments()
                .map(ToOwned::to_owned)
                .collect::<Vec<String>>()
        })
        .filter(|segments| segments.first().map(String::as_str) == Some(stream))
        .collect()
}

/// The identifier and name map state records for the table at `path`.
pub(super) fn names(
    state: &BTreeMap<String, StateRecord>,
    path: &TablePath,
) -> Option<(String, NameMap)> {
    let record = state.get(&StateKey::Names(path.clone()).encode())?;
    match StateEntry::from_record(record).ok()? {
        StateEntry::Names {
            physical, names, ..
        } => Some((physical.to_string(), names)),
        _ => None,
    }
}

/// Whether any pipeline's state records a full read of `stream` in progress.
pub(crate) fn reads_in_progress_of(world: &World, stream: &StreamName) -> bool {
    let key = StateKey::Generation(stream.clone()).encode();
    let store = world.store.lock();
    store
        .pipelines
        .values()
        .any(|pipeline| pipeline.state.contains_key(&key))
}

/// Whether any pipeline's state records a full read in progress.
pub(crate) fn reads_in_progress(world: &World) -> bool {
    let store = world.store.lock();
    store.pipelines.values().any(|pipeline| {
        pipeline
            .state
            .keys()
            .any(|key| matches!(StateKey::parse(key), Ok(StateKey::Generation(_))))
    })
}

/// Distinct full reads of `stream` completed in `phase`.
pub fn completions(world: &World, stream: &str, phase: usize) -> usize {
    let store = world.store.lock();
    let key = (stream.to_owned(), phase);
    store
        .pipelines
        .values()
        .filter_map(|pipeline| pipeline.completions.get(&key))
        .map(BTreeMap::len)
        .sum()
}

/// Distinct full reads of `stream` completed in `phase` by the commits of sessions no newer than
/// `epoch`.
pub(crate) fn completions_through(
    world: &World,
    stream: &str,
    phase: usize,
    epoch: Epoch,
) -> usize {
    let store = world.store.lock();
    let key = (stream.to_owned(), phase);
    store
        .pipelines
        .values()
        .filter_map(|pipeline| pipeline.completions.get(&key))
        .map(|completed| completed.values().filter(|at| **at <= epoch).count())
        .sum()
}

/// The epoch of `pipeline`'s newest session.
pub(crate) fn newest_epoch(world: &World, pipeline: &PipelineId) -> Epoch {
    world.store.lock().epoch(pipeline)
}

/// Records that `pipeline` completed a full read of `stream` in `phase`, under `generation`, as a
/// commit completing it records.
#[cfg(test)]
pub(crate) fn complete(
    world: &World,
    pipeline: &PipelineId,
    (stream, phase): (&str, usize),
    generation: rdlt_connector::GenerationId,
) {
    complete_by(
        world,
        pipeline,
        (stream, phase),
        (generation, Epoch::default()),
    );
}

/// Records that `pipeline`'s session of `epoch` completed a full read of `stream` in `phase`,
/// under `generation`, as a commit completing it records.
#[cfg(test)]
pub(crate) fn complete_by(
    world: &World,
    pipeline: &PipelineId,
    (stream, phase): (&str, usize),
    (generation, epoch): (rdlt_connector::GenerationId, Epoch),
) {
    let mut store = world.store.lock();
    let pipeline = store.pipelines.entry(pipeline.clone()).or_default();
    let completed = pipeline.completions.entry((stream.to_owned(), phase));
    completed.or_default().insert(generation, epoch);
}

/// The receipt of `pipeline`'s last commit that landed, where one has.
#[cfg(test)]
pub(crate) fn landed(world: &World, pipeline: &PipelineId) -> Option<rdlt_connector::Receipt> {
    world.store.lock().fence(pipeline).landed
}

/// The rows every commit so far published, by the stream whose table, or child table, took them.
pub(crate) fn published_rows(world: &World) -> BTreeMap<String, u64> {
    world.store.lock().rows_published.clone()
}

/// The committed resume offset of a partition: `u64::MAX` once it is done.
pub(crate) fn committed_next(
    world: &World,
    stream: &StreamName,
    partition: &PartitionId,
) -> Option<u64> {
    let store = world.store.lock();
    store
        .pipelines
        .values()
        .find_map(|pipeline| next_offset(&pipeline.state, stream, partition))
}

/// Whether `pipeline`'s state records anything of `stream`: where its reads stand, or its last
/// reset.
pub(crate) fn records(world: &World, pipeline: &PipelineId, stream: &StreamName) -> bool {
    let store = world.store.lock();
    let Some(stored) = store.pipelines.get(pipeline) else {
        return false;
    };
    stored.state.keys().any(|key| match StateKey::parse(key) {
        Ok(
            StateKey::Phase(named)
            | StateKey::Partition(named, _)
            | StateKey::Generation(named)
            | StateKey::Completed(named)
            | StateKey::Reset(named),
        ) => named == *stream,
        _ => false,
    })
}

pub(super) fn next_offset(
    state: &BTreeMap<String, StateRecord>,
    stream: &StreamName,
    partition: &PartitionId,
) -> Option<u64> {
    let key = StateKey::Partition(stream.clone(), partition.clone()).encode();
    let entry = StateEntry::from_record(state.get(&key)?).ok()?;
    match entry {
        StateEntry::Partition {
            state: PartitionState::Cursor(cursor),
            ..
        } => cursor.decode::<SimCursor>(1).ok().map(|cursor| cursor.next),
        StateEntry::Partition {
            state: PartitionState::Done,
            ..
        } => Some(u64::MAX),
        _ => None,
    }
}
