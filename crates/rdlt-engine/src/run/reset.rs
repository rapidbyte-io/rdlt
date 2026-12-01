//! Resetting streams: one commit that clears what a pipeline recorded of them.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use rdlt_connector::{
    CommitKey, CommitMeta, Destination, DestinationSession, Epoch, OpenContext, OpenedSession,
    PipelineId, PipelineState, SegmentSet, Source, StateChange, StateEntry, StateKey, StateRecord,
    StreamName, TablePath,
};

use super::Engine;
use crate::error::{Error, Side, codes};
use crate::naming::{Naming, recorded};

/// What a reset clears of each stream.
#[non_exhaustive]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ResetScope {
    /// Where the stream's reads stand: its phase, its partitions' positions, its full read in
    /// progress and its completed reads; the next run reads the stream from its beginning into
    /// the tables it has, and a replace stream fills a new generation.
    Positions,
    /// Its positions and its tables: each table of the stream, its child tables too, is dropped
    /// with its generations and tombstones and released to any pipeline, and the next run
    /// creates them anew.
    Tables,
}

/// What a reset of a whole pipeline did.
#[non_exhaustive]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResetAllReport {
    /// The identifiers of the tables dropped.
    pub dropped: Vec<Arc<str>>,
    /// The state records deleted.
    pub deleted: usize,
    /// The epoch of the reset's session: no session older than it commits anything more.
    pub epoch: Epoch,
}

/// What a reset did.
#[non_exhaustive]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResetReport {
    /// The streams reset.
    pub streams: Vec<StreamName>,
    /// The tables dropped.
    pub dropped: Vec<TablePath>,
    /// The epoch of the reset's session: no session older than it commits anything more, and a
    /// full read of the streams begun before it ends.
    pub epoch: Epoch,
}

impl Engine {
    /// Resets `streams` of `pipeline`, read from `source`, in `destination` as `scope` says, in
    /// one commit.
    ///
    /// Opening the destination fences every session of the pipeline opened before, so a run
    /// still loading fails its next commit and, retried, reads the streams from their beginning;
    /// the commit deletes each stream's full read in progress, so a full read such a run began
    /// before it ends rather than resuming. A stream the pipeline recorded nothing of is refused as
    /// `stream_not_found`, and one whose source cannot read again as `reset_unreplayable`; one
    /// reset before is not, so a reset retried is harmless.
    ///
    /// A reset of no streams, of a stream the source cannot read again, or of tables the
    /// destination cannot drop is refused before the destination is opened, fencing nothing. A
    /// stream the pipeline recorded nothing of is known only once it is: that refusal has fenced
    /// the pipeline's older sessions, as any reset does.
    ///
    /// A connector that panics fails the reset as an internal error, as it fails an attempt.
    pub async fn reset(
        &self,
        pipeline: &PipelineId,
        streams: &[StreamName],
        scope: ResetScope,
        source: Arc<dyn Source>,
        destination: Arc<dyn Destination>,
    ) -> Result<ResetReport, Error> {
        let resetting =
            |source, destination| self.resetting(pipeline, streams, scope, source, destination);
        self.guarded("reset", source, destination, resetting).await
    }

    /// Resets as [`Engine::reset`] says, a connector's panic unwinding out of it.
    async fn resetting(
        &self,
        pipeline: &PipelineId,
        streams: &[StreamName],
        scope: ResetScope,
        source: Arc<dyn Source>,
        destination: Arc<dyn Destination>,
    ) -> Result<ResetReport, Error> {
        if streams.is_empty() {
            return Err(Error::config("a reset names no streams").with_code(codes::NO_STREAMS));
        }
        if scope == ResetScope::Tables && !destination.capabilities().drop_tables {
            return Err(Error::config(
                "the destination cannot drop tables, so a stream's tables cannot be reset",
            )
            .with_code(codes::DROP_UNSUPPORTED));
        }
        readable_again(source.as_ref(), streams).await?;
        let naming = Naming::checked(&destination.capabilities().identifiers)?;
        let context = OpenContext {
            pipeline: pipeline.clone(),
        };
        let OpenedSession {
            mut session,
            epoch,
            landed,
            state,
            ..
        } = destination.open(&context).await.map_err(|error| {
            Error::connector(Side::Destination, "opening the destination", error)
        })?;
        let reset = cleared(&state, &naming, streams, scope);
        let after = landed.map(|landed| landed.key);
        let committed = match reset {
            Ok(cleared) => self.commit(&mut *session, (epoch, after), cleared).await,
            Err(error) => Err(error),
        };
        closed(session, committed.map(|cleared| cleared.paths))
            .await
            .map(|dropped| ResetReport {
                streams: streams.to_vec(),
                dropped,
                epoch,
            })
    }

    /// Resets the whole of `pipeline` in `destination`, whose state no run reads, in one commit:
    /// deletes every record of its state, whatever the record holds, and drops every table the
    /// destination names as the pipeline's.
    ///
    /// It is how a pipeline whose state no run reads, as state of another format, starts again:
    /// the next run loads every stream from its beginning into new tables. Opening the destination
    /// fences every session of the pipeline opened before, as [`Engine::reset`] does. A stream
    /// whose source cannot read again is reset too, and its next read starts from its beginning,
    /// which such a source may refuse until its own position is reset outside rdlt. A table the
    /// destination names under a prefix it keeps for its own tables is left as it is.
    ///
    /// # Errors
    ///
    /// `drop_unsupported`, before the destination opens, where the destination drops no tables;
    /// `reset_readable`, once it opened, which has fenced the pipeline's older sessions, where a
    /// run reads the pipeline's state, whose streams are reset by name instead, so a stream whose
    /// source cannot read again keeps its tables;
    /// the destination's error opening, committing or closing; and a receipt of another commit,
    /// or one counting rows, as a run refuses either. A connector that panics fails the reset as
    /// an internal error.
    pub async fn reset_all(
        &self,
        pipeline: &PipelineId,
        destination: Arc<dyn Destination>,
    ) -> Result<ResetAllReport, Error> {
        let resetting = |destination| self.resetting_all(pipeline, destination);
        self.guarded_destination("reset", destination, resetting)
            .await
    }

    /// Resets as [`Engine::reset_all`] says, a connector's panic unwinding out of it.
    async fn resetting_all(
        &self,
        pipeline: &PipelineId,
        destination: Arc<dyn Destination>,
    ) -> Result<ResetAllReport, Error> {
        if !destination.capabilities().drop_tables {
            return Err(Error::config(
                "the destination cannot drop tables, so a pipeline cannot be reset whole",
            )
            .with_code(codes::DROP_UNSUPPORTED));
        }
        let naming = Naming::checked(&destination.capabilities().identifiers)?;
        let context = OpenContext {
            pipeline: pipeline.clone(),
        };
        let OpenedSession {
            mut session,
            epoch,
            landed,
            state,
            owned,
        } = destination.open(&context).await.map_err(|error| {
            Error::connector(Side::Destination, "opening the destination", error)
        })?;
        // State no run reads either does not decode or records a name the destination's rules do
        // not give, both of which a run refuses; the rest a run reads.
        let read = PipelineState::from_records(&state)
            .is_ok_and(|decoded| recorded::check(&naming, &decoded).is_ok());
        if read {
            return closed(session, Err(readable())).await;
        }
        let cleared = everything(&state, &naming, owned);
        let deleted = cleared.state_delta.len();
        let after = landed.map(|landed| landed.key);
        let committed = self.commit(&mut *session, (epoch, after), cleared).await;
        closed(session, committed.map(|cleared| cleared.names))
            .await
            .map(|dropped| ResetAllReport {
                dropped,
                deleted,
                epoch,
            })
    }

    /// Commits `cleared` in `session`, opened at `epoch`, as its first commit expecting `after`
    /// landed; the tables it dropped.
    async fn commit(
        &self,
        session: &mut dyn DestinationSession,
        (epoch, after): (Epoch, Option<CommitKey>),
        cleared: Cleared,
    ) -> Result<Dropped, Error> {
        let Cleared {
            state_delta,
            drop_tables,
        } = cleared;
        let dropped = Dropped {
            paths: drop_tables
                .iter()
                .filter_map(|(path, _)| path.clone())
                .collect(),
            names: drop_tables
                .iter()
                .map(|(_, name)| Arc::clone(name))
                .collect(),
        };
        let drop_tables = drop_tables.into_iter().map(|(_, name)| name).collect();
        let meta = CommitMeta {
            key: CommitKey { epoch, seq: 1 },
            after,
            segments: SegmentSet::new(),
            abandoned: SegmentSet::new(),
            state_delta,
            finish_generations: Vec::new(),
            child_tables: Vec::new(),
            drop_tables,
        };
        let receipt = session
            .commit(&meta)
            .await
            .map_err(|error| Error::connector(Side::Destination, "committing the reset", error))?;
        crate::table::answered(&meta, receipt, &BTreeMap::new())?;
        Ok(dropped)
    }
}

/// The tables a reset's commit dropped: the paths of those the pipeline's state recorded, and the
/// identifiers of all.
struct Dropped {
    paths: Vec<TablePath>,
    names: Vec<Arc<str>>,
}

/// `committed` once `session`, the reset's, is closed: its failure first, then the close's.
async fn closed<T>(
    session: Box<dyn DestinationSession>,
    committed: Result<T, Error>,
) -> Result<T, Error> {
    let closed = session
        .close()
        .await
        .map_err(|error| Error::connector(Side::Destination, "closing the reset's session", error));
    let committed = committed?;
    closed?;
    Ok(committed)
}

/// Refuses `streams` whose source cannot read again what it acknowledged, as
/// `reset_unreplayable`: read from its beginning, it would wait for rows it no longer holds.
///
/// A stream the source no longer serves is not refused: no session older than the reset
/// commits after it, so the reset keeps its word however the stream was read.
async fn readable_again(source: &dyn Source, streams: &[StreamName]) -> Result<(), Error> {
    let catalog = source.discover().await.map_err(|error| {
        Error::connector(Side::Source, "discovering the source's streams", error)
    })?;
    let unreplayable = streams.iter().find(|stream| {
        catalog
            .get(stream)
            .is_some_and(|spec| !spec.is_replayable())
    });
    match unreplayable {
        Some(stream) => Err(Error::config(format!(
            "stream {stream}: its source cannot read again what it acknowledged, so it cannot \
             be read from its beginning"
        ))
        .with_code(codes::RESET_UNREPLAYABLE)
        .with_stream(stream)),
        None => Ok(()),
    }
}

/// The refusal of a reset of a whole pipeline whose state a run reads, made once the reset's open
/// fenced the pipeline's older sessions.
fn readable() -> Error {
    Error::config(
        "a run reads the pipeline's state: reset its streams by name, with their tables \
         (`rdlt state reset <document> <streams> --tables`); a reset of the whole pipeline \
         clears state no run reads. The refused reset has fenced the pipeline's older sessions, \
         so a run in progress fails its next commit",
    )
    .with_code(codes::RESET_READABLE)
}

/// What a reset commit changes: its state changes, and the tables it drops, each by the path the
/// pipeline's state records, where it does, and its identifier.
struct Cleared {
    state_delta: Vec<StateChange>,
    drop_tables: Vec<(Option<TablePath>, Arc<str>)>,
}

/// What resetting the whole pipeline whose state is `records` changes, where the destination
/// names `owned` its tables: every record deleted, by its key alone, whatever the record holds,
/// and every table dropped that `naming` admits as a table's, each once.
fn everything(records: &[StateRecord], naming: &Naming, owned: Vec<Arc<str>>) -> Cleared {
    let keys: BTreeSet<&str> = records.iter().map(|record| record.key.as_str()).collect();
    let names: BTreeSet<Arc<str>> = owned
        .into_iter()
        .filter(|name| naming.admits_table(name))
        .collect();
    Cleared {
        state_delta: keys
            .into_iter()
            .map(|key| StateChange::Delete(key.to_owned()))
            .collect(),
        drop_tables: names.into_iter().map(|name| (None, name)).collect(),
    }
}

/// What resetting `streams` as `scope` says changes of `records`.
///
/// A reset is how a pipeline recovers, so recorded names do not hold it back: what it resets is
/// forgotten whatever its names, and a table is dropped only under a name `naming` admits as a
/// table's, never one under a prefix the destination keeps for its own tables.
fn cleared(
    records: &[StateRecord],
    naming: &Naming,
    streams: &[StreamName],
    scope: ResetScope,
) -> Result<Cleared, Error> {
    let state =
        PipelineState::from_records(records).map_err(|error| crate::attempt::unreadable(&error))?;
    let mut cleared = Cleared {
        state_delta: Vec::new(),
        drop_tables: Vec::new(),
    };
    // A table recorded under another table's identifier too is forgotten, never dropped: the
    // drop would reach the other table.
    let shared = crate::table::shared(&state);
    for stream in streams {
        recorded(&state, stream)?;
        let family = family(&state, stream);
        cleared.state_delta.extend(positions(&state, stream));
        if scope == ResetScope::Tables {
            for path in family {
                let table = &state.tables[&path];
                let owned = table
                    .physical
                    .as_ref()
                    .filter(|name| naming.admits_table(name) && !shared.contains(name.as_ref()));
                if let Some(name) = owned {
                    cleared
                        .drop_tables
                        .push((Some(path.clone()), Arc::clone(name)));
                }
                for key in [
                    StateKey::Schema(path.clone()),
                    StateKey::Names(path.clone()),
                    StateKey::Sequences(path),
                ] {
                    cleared.state_delta.push(StateChange::Delete(key.encode()));
                }
            }
        }
        let marker = StateEntry::Reset {
            stream: stream.clone(),
        };
        cleared
            .state_delta
            .push(StateChange::Put(marker.to_record()));
    }
    Ok(cleared)
}

/// Checks `state` records `stream` under its own name, and no other stream displayed as it is:
/// a stream's tables are named by its displayed name, so a reset of one stream must not reach
/// another's.
///
/// # Errors
///
/// `stream_not_found` for a stream state records nothing of; `stream_ambiguous` for one another
/// recorded stream displays as.
fn recorded(state: &PipelineState, stream: &StreamName) -> Result<(), Error> {
    let mut known = state.streams.keys().chain(&state.resets);
    if !known.clone().any(|known| known == stream) {
        return Err(Error::config(format!(
            "stream {stream}: the pipeline recorded nothing of it"
        ))
        .with_code(codes::STREAM_NOT_FOUND)
        .with_stream(stream));
    }
    let displayed = stream.to_string();
    if known.any(|known| known != stream && known.to_string() == displayed) {
        return Err(Error::config(format!(
            "stream {stream}: another stream the pipeline recorded is displayed as it is, and \
             their tables cannot be told apart"
        ))
        .with_code(codes::STREAM_AMBIGUOUS)
        .with_stream(stream));
    }
    Ok(())
}

/// The changes deleting where `stream`'s reads stand in `state`.
fn positions(state: &PipelineState, stream: &StreamName) -> Vec<StateChange> {
    let partitions = state
        .streams
        .get(stream)
        .into_iter()
        .flat_map(|recorded| recorded.partitions.keys())
        .map(|partition| StateKey::Partition(stream.clone(), partition.clone()));
    [
        StateKey::Phase(stream.clone()),
        StateKey::Generation(stream.clone()),
        StateKey::Completed(stream.clone()),
    ]
    .into_iter()
    .chain(partitions)
    .map(|key| StateChange::Delete(key.encode()))
    .collect()
}

/// The paths of `stream`'s tables `state` records: its own, and its child tables', whose paths
/// begin with its own.
fn family(state: &PipelineState, stream: &StreamName) -> Vec<TablePath> {
    let root = stream.to_string();
    state
        .tables
        .keys()
        .filter(|path| path.segments().next() == Some(root.as_str()))
        .cloned()
        .collect()
}

#[cfg(test)]
mod tests;
