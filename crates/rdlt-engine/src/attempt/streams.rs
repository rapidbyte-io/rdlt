//! Planning an attempt's streams: checking them against the catalog and the destination,
//! preparing their tables, and choosing the partitions to read.

mod prepare;
mod reads;
mod unprepared;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use rdlt_connector::{
    Capabilities, Catalog, Checkpointing, ColumnKey, ColumnPath, GenerationId, PipelineState,
    ReadMode, SchemaVersion, StreamName, StreamSpec, TablePath, TableRef, TableSchema,
};

use self::prepare::prepare;
use self::reads::{Partitioned, Read, Sourced, read, sourced};
use self::unprepared::{keying, path, refusal};
use super::check::{check_excluded, check_stream, check_transformed};
use super::sequences::Keying;
use super::{Planned, RunContext, together, within_partition_limit};
use crate::compute::Pool;
use crate::coordinator::{FullRead, Phases, StreamRun, Template};
use crate::error::{Error, codes};
use crate::limits::PLANS_AT_ONCE;
use crate::naming::Naming;
use crate::normalize::Shape;
use crate::partition::ChangeMode;
use crate::plan::{DeleteMode, PipelinePlan, RetentionLoss, StreamPlan, WriteMode};
use crate::policy::Nested;
use crate::table::{ChangeLayout, LineageColumns, MetaNames, Model, Resolver, Settings, Tables};
use crate::transform::stage::{Stage, refused};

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
    /// once, then, in plan order, each one's table prepared and its partitions taken.
    ///
    /// A failure no retry mends that is known before any table is prepared changes no table. A
    /// stream the checks refuse fails the run before the source plans any. Once every plan has
    /// arrived, and before any table is prepared, so does, in this order: the partitions the
    /// streams read at once past the limit, counted as the plans arrive so that a plan that would
    /// start past it is not made; the first read in plan order refused as configured, or whose plan
    /// failed with an error no retry mends, which is any its source answers but a transient or
    /// rate-limited one, and the engine's refusal of it; the first load in plan order its table's
    /// record refuses. A plan the source fails transiently, or whose wait the engine ends, is
    /// returned in plan order once the tables of the streams before it, and its own, are prepared,
    /// as the retry prepares the same tables. A refusal met as a stream's table is prepared, as of
    /// a declared schema its policy refuses, comes once the tables of the streams before it are
    /// prepared. Each stream's read is chosen in plan order before any plan starts, as a new full
    /// read draws its generation.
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
        let mut planned = Vec::with_capacity(plans.len());
        let streams = plans.iter().zip(accepted).zip(sourced).zip(keyings);
        for (((plan, checked), sourced), keying) in streams {
            let stream = self
                .stream(plan, (checked, keying), tables, sourced)
                .await?;
            planned.push(stream);
        }
        Ok(planned)
    }

    /// Prepares the table of `plan`, as `checked` accepted it, to load as `keying` says, and
    /// takes the partitions `sourced` planned.
    ///
    /// The table keeps its committed identifier and names; a new one gets a free identifier. A
    /// declared schema, without the columns the stream excludes, is resolved like a batch, so it
    /// creates the table or changes it under the stream's policy before anything is read.
    async fn stream(
        &mut self,
        plan: &StreamPlan,
        (checked, keying): (Checked<'a>, Option<(TablePath, Keying)>),
        tables: &Tables,
        sourced: Sourced,
    ) -> Result<Planned, Error> {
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
        prepare(tables, index, declared.as_ref(), shape.as_ref()).await?;
        let partitioned = partitioned?;
        let on_demand = spec.checkpointing() == Checkpointing::OnDemand;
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

/// A stream the checks accept: its catalog entry, how it normalizes, the columns it merges by, its
/// stage, and its declared schema as the stage makes it.
pub(crate) struct Checked<'a> {
    spec: &'a StreamSpec,
    shape: Option<Shape>,
    key: Vec<ColumnPath>,
    stage: Option<Arc<Stage>>,
    declared: Option<TableSchema>,
}

/// Checks `plan`'s settings, in a run of `pipeline`, against the catalog and the destination's
/// `capabilities`, none of which a stream's table work changes, and builds its stage and declared
/// schema, what the stage makes of the schema planned on `pool`: a transform may take seconds to
/// plan, which no task of the runtime waits through.
pub(crate) async fn checked<'a>(
    capabilities: &Capabilities,
    pipeline: &PipelinePlan,
    plan: &StreamPlan,
    catalog: &'a Catalog,
    pool: &Pool,
) -> Result<Checked<'a>, Error> {
    let spec = check_stream(capabilities, plan, catalog)?;
    check_excluded(plan, spec)?;
    let max_depth = normalized_depth(pipeline, plan);
    unnormalizable(plan, max_depth.is_some())?;
    let key = merge_key(plan, spec)?;
    check_transformed(plan, spec, &key)?;
    let primary = spec.primary_key().into_iter().flatten();
    let keys: Vec<ColumnPath> = primary.chain(&key).cloned().collect();
    let stage = Stage::new(plan, &keys, &key, spec.change_time()).map(Arc::new);
    let declared = spec
        .schema()
        .map(|declared| kept(declared, plan))
        .transpose()?;
    let declared = match (declared, &stage) {
        (Some(declared), Some(stage)) => {
            let (name, stage) = (plan.name().clone(), Arc::clone(stage));
            let staging = move || staged(&declared, &name, &stage);
            let made = pool.run_all([staging]).await.pop();
            Some(made.ok_or_else(|| Error::internal("the pool returned no schema"))??)
        }
        (declared, _) => declared,
    };
    let shape = max_depth.map(|max_depth| shape(plan, max_depth, &key));
    Ok(Checked {
        spec,
        shape,
        key,
        stage,
        declared,
    })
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

/// Refuses `plan`'s stream where it is `normalized` but cannot normalize yet: a change stream, or
/// a history stream, whose child rows would need versions of their own.
fn unnormalizable(plan: &StreamPlan, normalized: bool) -> Result<(), Error> {
    if !normalized || (plan.read_mode() != ReadMode::Cdc && !plan.keeps_history()) {
        return Ok(());
    }
    let (code, what) = if plan.keeps_history() {
        (codes::HISTORY_NORMALIZE_UNSUPPORTED, "a history stream")
    } else {
        (codes::NORMALIZE_CHANGES_UNSUPPORTED, "a change stream")
    };
    let name = plan.name();
    Err(
        Error::config(format!("stream {name}: {what} cannot normalize yet"))
            .with_code(code)
            .with_stream(name),
    )
}

/// The depth `plan`'s stream normalizes to, if its settings or the pipeline's say it does.
fn normalized_depth(pipeline: &PipelinePlan, plan: &StreamPlan) -> Option<u8> {
    let pipeline = pipeline.schema_settings();
    let nested = plan
        .schema_settings()
        .nested_setting()
        .or_else(|| pipeline.nested_setting());
    match nested {
        Some(Nested::Normalize { max_depth }) => Some(max_depth),
        _ => None,
    }
}

/// How `plan`'s stream normalizes to `max_depth`: its root rows identified by `key`, the columns
/// it merges by, where it merges, and every other row by its position.
fn shape(plan: &StreamPlan, max_depth: u8, key: &[ColumnPath]) -> Shape {
    let whole = plan
        .columns()
        .filter(|(_, settings)| {
            matches!(
                settings.nested_setting(),
                Some(Nested::Native | Nested::Json)
            )
        })
        .map(|(column, _)| column)
        .chain(plan.hinted_columns())
        .filter_map(|column| column.segments().next().map(Arc::from))
        .collect();
    let key = key
        .iter()
        .filter_map(|column| column.segments().next().map(Arc::from))
        .collect();
    Shape {
        max_depth,
        whole,
        key,
    }
}

/// `declared`, a stream's declared schema, without the columns `plan` excludes.
fn kept(declared: &TableSchema, plan: &StreamPlan) -> Result<TableSchema, Error> {
    let name = plan.name();
    let exclusion = plan.exclusion();
    let fields = declared.fields().iter();
    let kept = fields.filter(|field| !exclusion.contains(field.name()));
    TableSchema::new(kept.cloned().collect()).map_err(|error| {
        Error::internal(format!(
            "stream {name}: its declared schema without the columns it excludes: {error}"
        ))
        .with_stream(name)
    })
}

/// `kept`, the declared schema of stream `name` without the columns it excludes, through its
/// `stage`'s include and transforms.
fn staged(kept: &TableSchema, name: &StreamName, stage: &Stage) -> Result<TableSchema, Error> {
    let chain = stage
        .declared(&Arc::new(kept.to_arrow()))
        .map_err(|refusal| refused(name, refusal))?;
    TableSchema::from_arrow(chain.data_output()).map_err(|error| {
        Error::config(format!(
            "stream {name}: what its transforms make of its declared schema has no table \
             schema: {error}"
        ))
        .with_code(codes::TRANSFORM_SCHEMA)
        .with_stream(name)
    })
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

/// The columns a merge or history stream matches rows by: the plan's key, or else the stream's
/// primary key; none for other streams.
pub(super) fn merge_key(plan: &StreamPlan, spec: &StreamSpec) -> Result<Vec<ColumnPath>, Error> {
    if !plan.keyed() {
        return Ok(Vec::new());
    }
    let name = plan.name();
    let key = plan
        .merge_key()
        .or_else(|| spec.primary_key())
        .ok_or_else(|| {
            Error::config(format!(
                "stream {name}: merging needs a key, and neither the plan nor the source's \
                 catalog names one"
            ))
            .with_code(codes::MERGE_KEY_MISSING)
            .with_stream(name)
        })?;
    // A plan's key names a column, as the plan checks; a catalog's may name none.
    if key.is_empty() {
        return Err(Error::config(format!(
            "stream {name}: merging needs a key, and the source's catalog names a key of no column"
        ))
        .with_code(codes::MERGE_KEY_MISSING)
        .with_stream(name));
    }
    if key.iter().any(|column| column.segments().count() > 1) {
        return Err(Error::config(format!(
            "stream {name}: the merge key names a nested column"
        ))
        .with_code(codes::PLAN_COLUMN_NESTED)
        .with_stream(name));
    }
    Ok(key.to_vec())
}
