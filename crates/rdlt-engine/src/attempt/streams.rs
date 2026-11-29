//! Planning an attempt's streams: checking them against the catalog and the destination,
//! preparing their tables, and choosing the partitions to read.

mod checked;
mod prepare;
mod reads;
mod unprepared;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use rdlt_connector::{
    Capabilities, Catalog, Checkpointing, ColumnKey, ColumnPath, GenerationId, PipelineState,
    ReadMode, SchemaVersion, StreamSpec, TablePath, TableRef,
};

#[cfg(test)]
pub(super) use self::checked::merge_key;
pub(crate) use self::checked::{Checked, checked};
use self::prepare::{Preparing, prepare, resolve};
use self::reads::{Partitioned, Read, Sourced, read, sourced};
use self::unprepared::{keying, path, refusal};
use super::sequences::Keying;
use super::{Planned, RunContext, together, within_partition_limit};
use crate::compute::Pool;
use crate::coordinator::{FullRead, Phases, StreamRun, Template};
use crate::error::Error;
use crate::limits::PLANS_AT_ONCE;
use crate::naming::Naming;
use crate::partition::ChangeMode;
use crate::plan::{DeleteMode, RetentionLoss, StreamPlan, WriteMode};
use crate::table::{ChangeLayout, LineageColumns, MetaNames, Model, Resolver, Settings, Tables};
use crate::transform::stage::Stage;

/// What planning an attempt's streams needs besides the stream itself.
pub(super) struct Planning<'a> {
    pub(super) context: &'a RunContext,
    pub(super) catalog: &'a Catalog,
    pub(super) state: &'a PipelineState,
    pub(super) naming: Naming,
    pub(super) capabilities: Arc<Capabilities>,
}

impl<'a> Planning<'a> {
    /// Plans `plans`' streams: each checked in plan order against the catalog and the
    /// destination, what its transforms make of its declared schema planned on the compute pool,
    /// then their partitions planned by the source all together, [`PLANS_AT_ONCE`] at most at
    /// once, then, in plan order, each one's table added and the changes preparing it makes
    /// resolved, none applied, and once every stream's are, each one's table prepared and its
    /// partitions taken.
    ///
    /// A failure no retry mends that is known before any table is prepared changes no table. A
    /// stream the checks refuse fails the run before the source plans any. Once every plan has
    /// arrived, and before any table is prepared, so does, in this order: the partitions the
    /// streams read at once past the limit, counted as the plans arrive so that a plan that would
    /// start past it is not made; the first read in plan order refused as configured, or whose plan
    /// failed with an error no retry mends, which is any its source answers but a transient or
    /// rate-limited one, and the engine's refusal of it; the first load in plan order its table's
    /// record refuses; and the first stream in plan order whose table, or a change preparing it
    /// makes, is refused: a key column the naming refuses, a declared schema its policy or the
    /// destination's capabilities refuse, a child table or a column past its limit. A plan the
    /// source fails transiently or rate-limited, or whose wait the engine ends, each of which a
    /// retry may mend, is returned in plan order once the tables of the streams before it, and its
    /// own, are prepared, as the retry prepares the same tables. What the destination answers as a
    /// table is prepared, a refusal of a widening it declares among it, comes once the tables
    /// before it are. Each stream's read is chosen in plan order before any plan starts, as a new
    /// full read draws its generation.
    pub(super) async fn streams(
        &mut self,
        plans: &[StreamPlan],
        tables: &Tables,
    ) -> Result<Vec<Planned>, Error> {
        let pool = Pool::new(
            Arc::clone(&self.context.env),
            Arc::clone(&self.context.tally),
        );
        let mut accepted = Vec::with_capacity(plans.len());
        for plan in plans {
            let (capabilities, pipeline) = (&self.capabilities, &self.context.plan);
            accepted.push(checked(capabilities, pipeline, plan, self.catalog, &pool).await?);
        }
        let reads: Vec<Read> = plans
            .iter()
            .map(|plan| read(self.context, plan, self.state))
            .collect();
        let (context, reading) = (self.context, AtomicUsize::new(0));
        let sourcing = plans
            .iter()
            .zip(reads)
            .map(|(plan, read)| sourced(context, plan, read, &reading))
            .collect();
        let mut sourced = together::in_order(sourcing, PLANS_AT_ONCE).await;
        within_partition_limit(reading.load(Ordering::SeqCst))?;
        if let Some(refused) = refusal(&mut sourced) {
            return Err(refused);
        }
        let keyings: Vec<Option<(TablePath, Keying)>> = plans
            .iter()
            .zip(&accepted)
            .map(|(plan, checked)| keying(plan, checked, tables))
            .collect::<Result<_, _>>()?;
        let mut resolved = Vec::with_capacity(plans.len());
        let streams = plans.iter().zip(accepted).zip(sourced).zip(keyings);
        for (((plan, checked), sourced), keying) in streams {
            let stream = self.added(plan, (checked, keying), tables, sourced).await?;
            resolved.push(stream);
        }
        let mut planned = Vec::with_capacity(plans.len());
        for (plan, stream) in plans.iter().zip(resolved) {
            planned.push(self.prepared(plan, stream, tables).await?);
        }
        Ok(planned)
    }

    /// Adds the table of `plan`, as `checked` accepted it, to load as `keying` says, and resolves
    /// the changes preparing it makes, applying none, beside the partitions `sourced` planned.
    ///
    /// The table keeps its committed identifier and names; a new one gets a free identifier. A
    /// declared schema, without the columns the stream excludes, is resolved like a batch, the
    /// table's creation or its changes under the stream's policy among what [`prepare`] then
    /// applies before anything is read.
    async fn added(
        &self,
        plan: &StreamPlan,
        (checked, keying): (Checked<'a>, Option<(TablePath, Keying)>),
        tables: &Tables,
        sourced: Sourced,
    ) -> Result<Resolved, Error> {
        let Checked {
            spec,
            shape,
            key,
            stage,
            declared,
        } = checked;
        let Sourced { full, partitioned } = sourced;
        let generation = match (plan.write_mode(), full.cycle()) {
            (WriteMode::Replace, Some(cycle)) => Some(cycle.generation),
            _ => None,
        };
        let (resolver, table, model) =
            self.table(plan, spec, &key, generation, tables, shape.is_some())?;
        let index = tables.add_normalized(resolver, &table, model, shape.clone())?;
        let preparing = resolve(tables, index, declared.as_ref(), shape.as_ref()).await?;
        Ok(Resolved {
            index,
            preparing,
            full,
            partitioned,
            on_demand: spec.checkpointing() == Checkpointing::OnDemand,
            stage,
            keying,
        })
    }

    /// Prepares the table of `plan`'s stream, `resolved`, and takes the partitions its source
    /// planned.
    async fn prepared(
        &self,
        plan: &StreamPlan,
        resolved: Resolved,
        tables: &Tables,
    ) -> Result<Planned, Error> {
        let Resolved {
            index,
            preparing,
            full,
            partitioned,
            on_demand,
            stage,
            keying,
        } = resolved;
        prepare(tables, &preparing).await?;
        let partitioned = partitioned?;
        let partial_updates = self.capabilities.partial_updates;
        let follow = self.context.plan.until().follows();
        let mut planned = planned(
            plan,
            index,
            (on_demand, partial_updates, follow),
            full,
            partitioned,
            stage,
        );
        planned.stream.sequences = keying;
        Ok(planned)
    }

    /// The stream's table as committed, or with a free identifier when new, and the resolver of
    /// its batches; a merge stream's key columns are named up front, so writers learn the key.
    fn table(
        &self,
        plan: &StreamPlan,
        spec: &StreamSpec,
        key: &[ColumnPath],
        generation: Option<GenerationId>,
        tables: &Tables,
        normalized: bool,
    ) -> Result<(Resolver, TableRef, Model), Error> {
        let name = plan.name();
        let path = path(plan)?;
        let mut model = Model::from_state(tables.recorded_table(&path), name, &path)?;
        let physical = tables.name(&path, &self.naming)?;
        let lineage = if normalized {
            LineageColumns::Root
        } else {
            LineageColumns::None
        };
        let meta = MetaNames::assign_changes(&self.naming, !key.is_empty(), lineage, layout(plan));
        let meta = if plan.keeps_history() {
            meta.with_history(&self.naming, change_time(spec))
        } else {
            meta
        };
        let keys: BTreeSet<ColumnKey> = key.iter().cloned().map(ColumnKey::Source).collect();
        self.naming
            .assign_columns(&mut model.names, &keys)
            .map_err(|error| error.with_stream(name))?;
        let table = TableRef {
            path,
            name: physical,
            version: SchemaVersion(model.version),
            generation,
            merge: None,
        };
        let resolver = Resolver {
            stream: name.clone(),
            settings: Settings {
                pipeline: *self.context.plan.schema_settings(),
                stream: plan.clone(),
                key: key.to_vec(),
                owner: None,
            },
            capabilities: Arc::clone(&self.capabilities),
            naming: self.naming.clone(),
            meta,
            root: None,
            columns: self.context.config.limits().schema_columns,
            unwidened: BTreeSet::new(),
        };
        Ok((resolver, table, model))
    }
}

/// A stream whose table is added and the changes preparing it makes resolved, none applied, and
/// what its load needs once they are.
struct Resolved {
    index: usize,
    preparing: Preparing,
    full: FullRead,
    partitioned: Result<Partitioned, Error>,
    on_demand: bool,
    stage: Option<Arc<Stage>>,
    keying: Option<(TablePath, Keying)>,
}

/// `plan`'s stream, its table at `index`, ready to load `partitioned` through `stage`,
/// checkpointing on demand, changing unchanged columns and following its source as
/// `(on_demand, partial_updates, follow)` say, doing what `full` says with a full read.
///
/// A change stream reads in phases, and an incremental stream of a following run tracks its
/// partitions as one does, so it is planned again as it reads.
fn planned(
    plan: &StreamPlan,
    index: usize,
    (on_demand, partial_updates, follow): (bool, bool, bool),
    full: FullRead,
    partitioned: Partitioned,
    stage: Option<Arc<Stage>>,
) -> Planned {
    let cdc = plan.read_mode() == ReadMode::Cdc;
    let reset_retention = plan.retention_loss() == RetentionLoss::Reset;
    let exclude = plan.exclusion();
    // A history table's hashes need whole rows, which an update leaving columns unchanged lacks.
    let changes = cdc.then(|| ChangeMode {
        merge: plan.keyed(),
        deletes: plan.delete_mode(),
        truncates: plan.truncate_mode(),
        partial_updates: partial_updates && !plan.keeps_history(),
    });
    // Only change streams read in phases.
    let tracked = cdc || (follow && plan.read_mode() == ReadMode::Incremental);
    let phases = tracked.then(|| Phases {
        phase: partitioned.phase,
        reading: BTreeMap::new(),
        committed: partitioned.committed,
        begun: partitioned.begun,
        settled: false,
        template: Template {
            table: index,
            read: plan.read_mode(),
            on_demand,
            changes,
            reset_retention,
            exclude: exclude.clone(),
            stage: stage.clone(),
        },
    });
    Planned {
        stream: StreamRun {
            name: plan.name().clone(),
            write: plan.write_mode(),
            table: index,
            full,
            remaining: partitioned.partitions.len(),
            stopped: false,
            phases,
            sequences: None,
            named: partitioned.named,
        },
        read: plan.read_mode(),
        on_demand,
        changes,
        follow: follow && tracked,
        reset_retention,
        exclude,
        stage,
        partitions: partitioned.partitions,
    }
}

/// How a change stream's table holds its changes: merged by key for a merge or history stream,
/// as a log otherwise; `None` for a stream not read as changes.
fn layout(plan: &StreamPlan) -> Option<ChangeLayout> {
    match (plan.read_mode(), plan.write_mode()) {
        (ReadMode::Cdc, WriteMode::Merge | WriteMode::History) => Some(ChangeLayout::Merge {
            soft: plan.delete_mode() == DeleteMode::Soft,
        }),
        (ReadMode::Cdc, _) => Some(ChangeLayout::Log),
        _ => None,
    }
}

/// The column a history stream's versions begin at, its source's change time: a top-level
/// column, as the stream's check makes it.
fn change_time(spec: &StreamSpec) -> Option<Arc<str>> {
    spec.change_time()
        .and_then(|column| column.segments().next())
        .map(Arc::from)
}
