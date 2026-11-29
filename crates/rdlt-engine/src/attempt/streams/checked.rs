//! What a stream must be to load, checked against the catalog and the destination before any
//! plan is made: its settings, how it normalizes, the key it merges by, and its stage and declared
//! schema.

use std::sync::Arc;

use rdlt_connector::{
    Capabilities, Catalog, ColumnPath, ReadMode, StreamName, StreamSpec, TableSchema,
};

use super::super::check::{check_excluded, check_stream, check_transformed};
use crate::compute::Pool;
use crate::error::{Error, codes};
use crate::normalize::Shape;
use crate::plan::{PipelinePlan, StreamPlan};
use crate::policy::Nested;
use crate::transform::stage::{Stage, refused};

/// A stream the checks accept: its catalog entry, how it normalizes, the columns it merges by, its
/// stage, and its declared schema as the stage makes it.
pub(crate) struct Checked<'a> {
    pub(super) spec: &'a StreamSpec,
    pub(super) shape: Option<Shape>,
    pub(super) key: Vec<ColumnPath>,
    pub(super) stage: Option<Arc<Stage>>,
    pub(super) declared: Option<TableSchema>,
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

/// The columns a merge or history stream matches rows by: the plan's key, or else the stream's
/// primary key; none for other streams.
pub(in crate::attempt) fn merge_key(
    plan: &StreamPlan,
    spec: &StreamSpec,
) -> Result<Vec<ColumnPath>, Error> {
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
