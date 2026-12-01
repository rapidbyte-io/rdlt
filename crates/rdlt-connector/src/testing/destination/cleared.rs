//! `D-CLEAR`: an open names the tables its pipeline owns, and a commit dropping them and deleting
//! every state record clears the pipeline, records no reader of rdlt reads among them.

use bytes::Bytes;

use super::{Bench, commit, expect_rows, meta};
use crate::commit::CommitMeta;
use crate::state::{StateChange, StateRecord};
use crate::testing::Violation;

impl Bench<'_> {
    /// A pipeline that loaded its table and holds a record of another format is opened: the open
    /// names its table and not another pipeline's, and the commit that drops every table it names
    /// and deletes every record it answers leaves the pipeline no table and no record.
    pub(super) async fn clears_leave_nothing(&self) -> Result<(), Violation> {
        let mut loading = self.staged(self.destination, &[1]).await?;
        let foreign = StateRecord {
            key: "certify_other_format".to_owned(),
            value: Bytes::from_static(b"{\"v\":0}"),
        };
        commit(&mut loading, meta(&[1], vec![StateChange::Put(foreign)])).await?;
        let theirs = self.other_table("theirs");
        let mut other = self.other().await?;
        self.writer_of(&mut other.session, &theirs).await?;
        let mut clearing = self.open(self.destination).await?;
        let name = self.table().name;
        if !clearing.owned.contains(&name) {
            return Err(format!("an open names not table {name}, which its pipeline owns").into());
        }
        if clearing.owned.contains(&theirs.name) {
            let theirs = &theirs.name;
            return Err(format!("an open names table {theirs}, another pipeline's").into());
        }
        let deleted = clearing.state.iter().map(|record| record.key.clone());
        let cleared = CommitMeta {
            drop_tables: clearing.owned.clone(),
            ..meta(&[], deleted.map(StateChange::Delete).collect())
        };
        commit(&mut clearing, cleared).await?;
        let after = self.open(self.destination).await?;
        if !after.owned.is_empty() || !after.state.is_empty() {
            let (tables, records) = (after.owned.len(), after.state.len());
            return Err(format!(
                "the pipeline still owns {tables} tables and holds {records} records once a \
                 commit dropped every table and deleted every record it had"
            )
            .into());
        }
        if self.probe.reads() {
            expect_rows(&self.published_rows().await?, &[])?;
        }
        Ok(())
    }
}
