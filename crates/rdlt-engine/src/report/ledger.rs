//! A run's attempts as it makes them, each folded into its report as it ends, so a run that
//! retries for ever stays bounded.

#[cfg(test)]
mod tests;

use rdlt_connector::{PipelineId, Receipt};

use super::{AttemptRecord, Pending, Report, counted};
use crate::error::Error;

/// A run's report so far, and a failed attempt's commit whose answer was lost.
#[derive(Debug)]
pub(crate) struct Ledger {
    report: Report,
    /// A failed attempt's commit in flight, credited to it as a later attempt's open finds its
    /// key landed.
    unresolved: Option<Pending>,
}

/// What a commit credited once a later attempt found it landed published.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Credit {
    pub(crate) rows: u64,
    pub(crate) bytes: u64,
}

impl Ledger {
    /// The ledger of a run of `pipeline` that has made no attempt.
    pub(crate) fn new(pipeline: PipelineId) -> Self {
        Self {
            report: Report::new(pipeline),
            unresolved: None,
        }
    }

    /// Notes that an attempt opened the destination to find `landed` the last commit that
    /// landed: what it credited.
    ///
    /// A failed attempt's commit in flight is credited, to the attempt whose epoch its key names,
    /// where `landed` is that commit and counts the rows its seals counted; where it is another,
    /// the commit never landed or a later one landed on it, and goes uncredited. Until an attempt
    /// opens, the commit stays in flight.
    ///
    /// # Errors
    ///
    /// `receipt_rows_mismatch` where `landed` is the commit and counts other rows, as
    /// [`counted`](super::counted) refuses it; `receipt_overflow` where the commit takes the run's
    /// totals past what they hold.
    pub(crate) fn opened(&mut self, landed: Option<&Receipt>) -> Result<Option<Credit>, Error> {
        let Some(pending) = self.unresolved.take() else {
            return Ok(None);
        };
        let Some(commit) = landed.and_then(|landed| pending.landed(landed)) else {
            return Ok(None);
        };
        counted(commit.receipt.key, commit.receipt.rows, &commit.streams)?;
        let credit = Credit {
            rows: commit.receipt.rows,
            bytes: commit.receipt.bytes,
        };
        self.report.credit(commit)?;
        Ok(Some(credit))
    }

    /// Records `attempt`, which `failed` or not: whether a commit of it moved the load on, a
    /// commit that left every partition where it stood and published nothing being no progress.
    ///
    /// A failed attempt's commit in flight waits for a later attempt's open to find whether it
    /// landed.
    ///
    /// # Errors
    ///
    /// `receipt_overflow` where the attempt's receipts take the run's totals past what they
    /// hold.
    pub(crate) fn record(
        &mut self,
        mut attempt: AttemptRecord,
        failed: bool,
    ) -> Result<bool, Error> {
        let log = &mut attempt.log;
        if failed && let Some(pending) = log.pending.take() {
            self.unresolved = Some(pending);
        }
        let progressed = log.progressed;
        self.report.absorb(attempt)?;
        Ok(progressed)
    }

    /// The run's report so far, of the attempts that ended.
    pub(crate) fn report(&self) -> &Report {
        &self.report
    }

    /// The run's report of the attempts that ended, the ledger given up.
    pub(crate) fn into_report(self) -> Report {
        self.report
    }
}
