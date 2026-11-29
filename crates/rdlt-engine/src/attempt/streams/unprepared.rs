//! What fails a run before any of its streams' tables is prepared, beside the checks and the
//! partition limit: a read whose plan failed for good, and a load its table's record refuses.

use rdlt_connector::TablePath;

use super::Checked;
use super::reads::Sourced;
use crate::attempt::{Keying, sequences};
use crate::error::{Error, codes};
use crate::plan::{StreamPlan, WriteMode};
use crate::table::{LineageColumns, Tables};

/// Takes from `sourced` the first read in plan order that no retry mends, where one is: refused
/// as configured, or planned with an error its source answered or the engine refused it with.
pub(super) fn refusal(sourced: &mut Vec<Sourced>) -> Option<Error> {
    let refused = |sourced: &Sourced| sourced.partitioned.as_ref().is_err_and(refuses);
    let index = sourced.iter().position(refused)?;
    sourced.swap_remove(index).partitioned.err()
}

/// Whether `error`, which a stream's read failed with before it began, is one no retry mends, so
/// no table need be prepared for the retry.
fn refuses(error: &Error) -> bool {
    !error.is_retryable()
}

/// How `plan`'s table, as `checked` accepted it, sequences and matches its rows, by its path,
/// where state records otherwise: the attempt's first commit records it.
///
/// # Errors
///
/// As [`sequences::to_record`] refuses the load, before any table changes; and a merge that does
/// not normalize into a table below which state records child tables is
/// `table_identity_mismatch`, a Config error: it would replace their roots by key and leave
/// their rows behind. A history load is refused there before, `table_history_mismatch`, as a
/// history table holds no children.
pub(super) fn keying(
    plan: &StreamPlan,
    checked: &Checked<'_>,
    tables: &Tables,
) -> Result<Option<(TablePath, Keying)>, Error> {
    let path = path(plan)?;
    let lineage = if checked.shape.is_some() {
        LineageColumns::Root
    } else {
        LineageColumns::None
    };
    let recorded = tables.recorded_table(&path);
    let change_time = checked.spec.change_time();
    let keying = sequences::to_record(plan, recorded, &checked.key, change_time, lineage)?;
    let merged = plan.write_mode() == WriteMode::Merge;
    if merged && lineage == LineageColumns::None && tables.records_children(&path) {
        let name = plan.name();
        return Err(Error::config(format!(
            "stream {name}: its table's rows have child tables, which a merge that does not \
             normalize would leave behind the roots it replaces; normalize the stream, or reset \
             its tables to merge into them"
        ))
        .with_code(codes::TABLE_IDENTITY_MISMATCH)
        .with_stream(name));
    }
    Ok(keying.map(|keying| (path, keying)))
}

/// The path of `plan`'s stream's table: the stream's name.
pub(super) fn path(plan: &StreamPlan) -> Result<TablePath, Error> {
    let name = plan.name();
    TablePath::new([name.to_string()])
        .map_err(|error| Error::internal(format!("stream {name} has no valid table path: {error}")))
}
