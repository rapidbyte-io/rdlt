//! `D-COMMIT`'s receipts: each counts the rows staged in its commit's segments, every table's, in
//! every write mode, whatever the commit made of them.

use super::evolving::GENERATION;
use super::{Bench, commit, meta};
use crate::destination::TableRef;
use crate::id::SegmentId;
use crate::testing::{Violation, bounded_call};

impl Bench<'_> {
    /// The receipts of commits staging two tables in one segment, a generation the commit does
    /// not finish, a merge's roots and their children, and a change stream's changes, each as
    /// the destination takes them, count every row staged.
    pub(super) async fn receipts_count_what_was_staged(&self) -> Result<(), Violation> {
        self.tables_are_counted().await?;
        let capabilities = self.destination.capabilities();
        if capabilities.write_modes.replace {
            self.generations_are_counted().await?;
        }
        if capabilities.write_modes.merge {
            // The second segment holds root 3 twice and a child of its losing row, which the
            // child table never publishes.
            let (_, [first, second]) = self.merged_family().await?;
            counted(
                "a merge's commit of roots and their children",
                first.rows,
                11,
            )?;
            let what = "a merge's commit of a root twice and a child of its losing row";
            counted(what, second.rows, 6)?;
        }
        if capabilities.merge_changes {
            self.changes_are_counted().await?;
        }
        Ok(())
    }

    /// A commit of one segment holding three rows for each of two tables counts six.
    async fn tables_are_counted(&self) -> Result<(), Violation> {
        let tables = [self.other_table("first"), self.other_table("second")];
        let mut opened = self.open(self.destination).await?;
        let mut writers = Vec::with_capacity(tables.len());
        for table in &tables {
            let mut writer = self.writer_of(&mut opened.session, table).await?;
            bounded_call("write", writer.write(SegmentId(1), self.rows(1))).await?;
            bounded_call("flush", writer.flush()).await?;
            writers.push(writer);
        }
        let receipt = commit(&mut opened, meta(&[1], Vec::new())).await?;
        drop(writers);
        bounded_call("close", opened.session.close()).await?;
        counted(
            "a commit of a segment holding two tables' rows",
            receipt.rows,
            6,
        )
    }

    /// A commit of three rows staged into a generation it does not finish counts three.
    async fn generations_are_counted(&self) -> Result<(), Violation> {
        let generation = TableRef {
            generation: Some(GENERATION),
            ..self.other_table("unfinished")
        };
        let mut opened = self.open(self.destination).await?;
        let mut writer = self.writer_of(&mut opened.session, &generation).await?;
        bounded_call("write", writer.write(SegmentId(1), self.rows(1))).await?;
        bounded_call("flush", writer.flush()).await?;
        let receipt = commit(&mut opened, meta(&[1], Vec::new())).await?;
        drop(writer);
        bounded_call("close", opened.session.close()).await?;
        counted(
            "a commit into a generation it does not finish",
            receipt.rows,
            3,
        )
    }
}

/// A violation unless a receipt of `what` counts `staged` rows, as many as were staged.
pub(super) fn counted(what: &str, rows: u64, staged: usize) -> Result<(), Violation> {
    if u64::try_from(staged).is_ok_and(|staged| staged == rows) {
        return Ok(());
    }
    Err(format!("the receipt of {what} counts {rows} rows, expected the {staged} staged").into())
}
