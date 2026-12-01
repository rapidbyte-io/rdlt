//! The clauses for tables that change: replace generations, schema changes and merges.

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{ArrayRef, BinaryArray, Int32Array, Int64Array, RecordBatch, StringArray};
use arrow_schema::DataType;

use super::sequences::sequence;
use super::{Bench, commit, expect_rows, meta};
use crate::OpenedSession;
use crate::change::SEQ_COLUMN;
use crate::commit::CommitMeta;
use crate::destination::{
    Destination, DestinationSession, DestinationWriter, MergeKey, TableChange, TableRef,
};
use crate::error::{ConnectorErrorKind, SCHEMA_CONFLICT};
use crate::id::{GenerationId, SegmentId};
use crate::schema::TableSchema;
use crate::testing::reason::Listed;
use crate::testing::{Violation, bounded, bounded_call};
use crate::types::{Field, LogicalType, TypeKind};

impl Bench<'_> {
    /// Another table of this clause, called `suffix` after the clause's own.
    pub(super) fn other_table(&self, suffix: &str) -> TableRef {
        self.table_called(&format!("{}_{suffix}", self.name()))
    }

    /// Stages a generation of the clause's table and one of a second table, commits part of it,
    /// and finishes it from a newer session, as the engine's next attempt goes on with the
    /// generation it found recorded and writes again what was staged and not committed: rows
    /// stay hidden until the commit that finishes both generations replaces both tables' rows
    /// with them.
    pub(super) async fn generations_swap_in_atomically(&self) -> Result<(), Violation> {
        let base = self.table();
        let generation = TableRef {
            generation: Some(GENERATION),
            ..base.clone()
        };
        let other = self.other_table("generation");
        let other_generation = TableRef {
            generation: Some(GENERATION),
            ..other.clone()
        };
        let mut opened = self.staged(self.destination, &[1]).await?;
        let mut writer = bounded_call("table writer", opened.session.writer(&generation)).await?;
        write(&mut writer, 2, self.rows(2)).await?;
        write(&mut writer, 3, self.rows(3)).await?;
        self.writer_of(&mut opened.session, &other).await?;
        let mut other_writer = self
            .writer_of(&mut opened.session, &other_generation)
            .await?;
        write(&mut other_writer, 2, self.rows(2)).await?;
        commit(&mut opened, meta(&[1, 2], Vec::new())).await?;
        expect_rows(&self.published_rows().await?, &[1])?;
        expect_rows(&self.rows_of(&other).await?, &[])?;
        drop((writer, other_writer));
        bounded_call("close", opened.session.close()).await?;
        // As the engine's next attempt prepares every stream it reads before it reads it.
        let mut resumed = self.open(self.peer).await?;
        let mut writer = self.writer_of(&mut resumed.session, &generation).await?;
        self.writer_of(&mut resumed.session, &other_generation)
            .await?;
        write(&mut writer, 3, self.rows(3)).await?;
        let finish = CommitMeta {
            finish_generations: vec![
                (base.path.clone(), GENERATION),
                (other.path.clone(), GENERATION),
            ],
            ..meta(&[3], Vec::new())
        };
        commit(&mut resumed, finish).await?;
        expect_rows(&self.published_rows().await?, &[2, 3])?;
        expect_rows(&self.rows_of(&other).await?, &[2])
    }

    /// Adds a column and widens one, each applied twice, with rows committed before and after,
    /// and widens a column of each pair of kinds the destination widens in place.
    pub(super) async fn schema_changes_apply(&self) -> Result<(), Violation> {
        let changes = self.destination.capabilities().schema_changes.clone();
        let mut opened = self.staged(self.destination, &[1]).await?;
        commit(&mut opened, meta(&[1], Vec::new())).await?;
        if changes.add_column {
            self.add_column(&mut opened).await?;
        }
        if changes.widens(TypeKind::Int32, TypeKind::Int64) {
            self.widen_column(&mut opened).await?;
        }
        self.widenings_keep_every_value(&mut opened).await
    }

    /// Adds a column to the clause's table and commits rows that fill it.
    async fn add_column(&self, opened: &mut OpenedSession) -> Result<(), Violation> {
        let table = self.table();
        let column = |name| self.names.column(name);
        let extra = column("extra");
        let add = TableChange::AddColumn {
            table: table.clone(),
            field: Field::new(Arc::clone(&extra), LogicalType::Int64, true),
        };
        apply_twice(&mut opened.session, &add).await?;
        let mut writer = bounded_call("table writer", opened.session.writer(&table)).await?;
        write(&mut writer, 2, with_extra(&self.rows(2), &extra)).await?;
        commit(opened, meta(&[2], Vec::new())).await?;
        let values = self.values(&table, &extra).await?;
        if values.iter().flatten().count() != 3 || values.len() != 6 {
            return Err(Violation::from(format_args!(
                "after adding a column, published {}",
                Listed(&values)
            )));
        }
        let create = TableChange::Create {
            table: table.clone(),
            schema: TableSchema::new(vec![
                Field::new(column("id"), LogicalType::Int64, false),
                Field::new(column("name"), LogicalType::Utf8, true),
                Field::new(Arc::clone(&extra), LogicalType::Int64, true),
            ])
            .expect("the certification schema is valid"),
        };
        bounded_call("apply_schema again", opened.session.apply_schema(&create)).await?;
        let conflicting = TableChange::AddColumn {
            table,
            field: Field::new(extra, LogicalType::Utf8, true),
        };
        match bounded("apply_schema", opened.session.apply_schema(&conflicting)).await? {
            Err(error)
                if error.kind() == ConnectorErrorKind::Data
                    && error.code() == Some(SCHEMA_CONFLICT) =>
            {
                Ok(())
            }
            Err(error) => Err(format!(
                "a conflicting change failed with {:?} {:?}, not Data schema_conflict: {error}",
                error.kind(),
                error.code()
            )
            .into()),
            Ok(()) => Err("adding a column of another type over an existing one succeeded".into()),
        }
    }

    /// Widens an Int32 column of another table to Int64 between two writes, and commits them.
    async fn widen_column(&self, opened: &mut OpenedSession) -> Result<(), Violation> {
        let table = self.other_table("widen");
        let small = self.names.column("small");
        let create = TableChange::Create {
            table: table.clone(),
            schema: TableSchema::new(vec![Field::new(
                Arc::clone(&small),
                LogicalType::Int32,
                true,
            )])
            .expect("the certification schema is valid"),
        };
        bounded_call("apply_schema", opened.session.apply_schema(&create)).await?;
        let mut writer = bounded_call("table writer", opened.session.writer(&table)).await?;
        let batch = |values: ArrayRef| {
            RecordBatch::try_from_iter([(&*small, values)])
                .expect("the certification batch is valid")
        };
        write(&mut writer, 3, batch(Arc::new(Int32Array::from(vec![7])))).await?;
        let widen = TableChange::Widen {
            table: table.clone(),
            column: Arc::clone(&small),
            from: LogicalType::Int32,
            to: LogicalType::Int64,
        };
        apply_twice(&mut opened.session, &widen).await?;
        let narrower = TableChange::Widen {
            table: table.clone(),
            column: Arc::clone(&small),
            from: LogicalType::Int16,
            to: LogicalType::Int32,
        };
        for held in [&create, &narrower] {
            bounded_call(
                "apply_schema of a type the column holds",
                opened.session.apply_schema(held),
            )
            .await?;
        }
        let wide = batch(Arc::new(Int64Array::from(vec![1_i64 << 40])));
        write(&mut writer, 4, wide).await?;
        write(&mut writer, 4, batch(Arc::new(Int32Array::from(vec![3])))).await?;
        commit(opened, meta(&[3, 4], Vec::new())).await?;
        let mut values = self.values(&table, &small).await?;
        values.sort_unstable();
        if values == [Some(3), Some(7), Some(1 << 40)] {
            Ok(())
        } else {
            Err(Violation::from(format_args!(
                "after widening a column, published {}",
                Listed(&values)
            )))
        }
    }

    /// Commits keyed rows twice: the second commit replaces the first's row of a shared key, and
    /// of two rows of one key within a commit the greater sequence wins.
    pub(super) async fn merges_keep_the_newest_row(&self) -> Result<(), Violation> {
        let (table, create) = self.merged(self.table());
        let mut opened = self.open(self.destination).await?;
        bounded_call("apply_schema", opened.session.apply_schema(&create)).await?;
        let mut writer = bounded_call("table writer", opened.session.writer(&table)).await?;
        write(&mut writer, 1, self.keyed(&[(1, "a", 1), (2, "b", 2)])).await?;
        write(&mut writer, 2, self.keyed(&[(2, "late", 9), (3, "c", 3)])).await?;
        // Key 2's newest row comes first, and key 3's last: neither the first nor the last row
        // of a key is its newest, and only its sequence says which is.
        write(
            &mut writer,
            3,
            self.keyed(&[(2, "early", 4), (3, "newer", 8)]),
        )
        .await?;
        commit(&mut opened, meta(&[1], Vec::new())).await?;
        commit(&mut opened, meta(&[2, 3], Vec::new())).await?;
        let published = self.rows_of(&table).await?;
        let expected = [
            (1, Some("a".to_owned())),
            (2, Some("late".to_owned())),
            (3, Some("newer".to_owned())),
        ];
        if published == expected {
            Ok(())
        } else {
            Err(Violation::from(format_args!(
                "the merge table holds {}, expected {expected:?}",
                Listed(&published)
            )))
        }
    }

    /// The published values of the Int64 or Int32 `column` of `table`, null where a batch lacks it.
    async fn values(&self, table: &TableRef, column: &str) -> Result<Vec<Option<i64>>, Violation> {
        let published = self.read(table).await?;
        let mut values = Vec::with_capacity(published.rows());
        for batch in published.batches() {
            match batch.optional(column, &DataType::Int64)? {
                Some(array) => values.extend(array.as_primitive::<Int64Type>().iter()),
                None => values.extend(std::iter::repeat_n(None, batch.rows())),
            }
        }
        Ok(values)
    }

    /// `table` merging by `id`, the greatest sequence winning, and its creation with an `id`, a
    /// `name` and the sequence.
    pub(super) fn merged(&self, table: TableRef) -> (TableRef, TableChange) {
        let column = |name| self.names.column(name);
        let table = TableRef {
            merge: Some(MergeKey {
                columns: vec![column("id")],
                seq: column(SEQ_COLUMN),
                root: None,
                changes: None,
                history: None,
            }),
            ..table
        };
        let create = TableChange::Create {
            table: table.clone(),
            schema: TableSchema::new(vec![
                Field::new(column("id"), LogicalType::Int64, false),
                Field::new(column("name"), LogicalType::Utf8, true),
                Field::new(column(SEQ_COLUMN), LogicalType::Binary, false),
            ])
            .expect("the certification schema is valid"),
        };
        (table, create)
    }

    /// Merge rows of `(id, name, sequence)`.
    pub(super) fn keyed(&self, rows: &[(i64, &str, u8)]) -> RecordBatch {
        let ids: Arc<Int64Array> = Arc::new(rows.iter().map(|row| row.0).collect());
        let names: Arc<StringArray> = Arc::new(rows.iter().map(|row| Some(row.1)).collect());
        let seqs = BinaryArray::from_iter_values(rows.iter().map(|row| sequence(row.2)));
        let column = |name| self.names.column(name);
        RecordBatch::try_from_iter([
            (column("id"), ids as _),
            (column("name"), names as _),
            (column(SEQ_COLUMN), Arc::new(seqs) as _),
        ])
        .expect("the certification batch is valid")
    }
}

/// Why the clause `id` does not apply to `destination`, if it does not: what it declares leaves
/// the engine nothing of the clause to rely on.
pub(super) fn inapplicable(destination: &dyn Destination, id: &str) -> Option<&'static str> {
    let capabilities = destination.capabilities();
    match id {
        "D-REPLACE" if !capabilities.write_modes.replace => Some("the destination cannot replace"),
        "D-MERGE" | "D-CHILDREN" if !capabilities.write_modes.merge => {
            Some("the destination cannot merge")
        }
        "D-SCHEMA"
            if !capabilities.schema_changes.add_column
                && capabilities.schema_changes.widenings.is_empty() =>
        {
            Some("the destination declares no schema change the clause checks")
        }
        "D-DELETE" | "D-PARTIAL" | "D-TRUNCATE" if !capabilities.merge_changes => {
            Some("the destination merges no change stream")
        }
        "D-DELETE" | "D-TRUNCATE"
            if !capabilities.delete_modes.hard && !capabilities.delete_modes.soft =>
        {
            Some("the destination removes no rows a change stream deletes")
        }
        "D-PARTIAL" if !capabilities.partial_updates => {
            Some("the destination keeps no column an update leaves unchanged")
        }
        "D-HIST" if !capabilities.write_modes.history => Some("the destination keeps no history"),
        "D-DROP" | "D-CLEAR" if !capabilities.drop_tables => {
            Some("the destination drops no tables")
        }
        "D-WRITERS" if capabilities.max_parallel_writers.get() < 2 => {
            Some("the destination runs one writer at a time")
        }
        _ => None,
    }
}

/// Why the clause `id` cannot be observed of `destination`, though it applies, if it cannot.
///
/// The engine names tables and columns in a destination of any identifier length, so short
/// identifiers do not make the names clause inapplicable: its names do not fit them.
pub(super) fn unobserved(destination: &dyn Destination, id: &str) -> Option<&'static str> {
    let longest = destination.capabilities().identifiers.max_len.get();
    (id == "D-NAMES" && longest < super::names::SHORTEST)
        .then_some("the destination's identifiers are shorter than the clause's names")
}

/// The generation the replace clause fills: beyond the signed range, as the engine's often are,
/// so a destination that narrows ids is caught.
pub(super) const GENERATION: GenerationId = GenerationId(18_000_000_000_000_000_000);

async fn write(
    writer: &mut Box<dyn DestinationWriter>,
    segment: u64,
    batch: RecordBatch,
) -> Result<(), Violation> {
    bounded_call("write", writer.write(SegmentId(segment), batch)).await?;
    bounded_call("flush", writer.flush()).await?;
    Ok(())
}

async fn apply_twice(
    session: &mut Box<dyn DestinationSession>,
    change: &TableChange,
) -> Result<(), Violation> {
    bounded_call("apply_schema", session.apply_schema(change)).await?;
    bounded_call("apply_schema again", session.apply_schema(change)).await
}

/// `batch` with an Int64 column `extra` holding 1, 2, 3...
fn with_extra(batch: &RecordBatch, extra: &str) -> RecordBatch {
    let values: Int64Array = (1..).take(batch.num_rows()).collect();
    let schema = batch.schema();
    let mut columns: Vec<(&str, ArrayRef)> = schema
        .fields()
        .iter()
        .map(|field| field.name().as_str())
        .zip(batch.columns().iter().cloned())
        .collect();
    columns.push((extra, Arc::new(values)));
    RecordBatch::try_from_iter(columns).expect("the certification batch is valid")
}
