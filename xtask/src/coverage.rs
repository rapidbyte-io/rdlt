//! `cargo xtask coverage-gate`: prints llvm-cov's line and branch coverage, and fails when either
//! is below its threshold.

#[cfg(test)]
mod tests;

use std::fmt::Write as _;
use std::fs;
use std::path::Path;
use std::process::ExitCode;

use anyhow::Context as _;
use serde::Deserialize;

#[derive(Debug, Deserialize)]
struct Export {
    data: Vec<ExportData>,
}

#[derive(Debug, Deserialize)]
struct ExportData {
    totals: Totals,
}

#[derive(Debug, Deserialize)]
struct Totals {
    lines: Summary,
    branches: Summary,
}

#[derive(Clone, Copy, Debug, Deserialize)]
struct Summary {
    count: u64,
    covered: u64,
}

impl Summary {
    /// Percentage covered; a metric with nothing to cover counts as fully covered.
    fn percent(self) -> f64 {
        if self.count == 0 {
            return 100.0;
        }
        #[expect(clippy::cast_precision_loss, reason = "counts are far below 2^52")]
        let percent = self.covered as f64 * 100.0 / self.count as f64;
        percent
    }
}

/// A metric's coverage and the percentage it must reach.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Measured {
    pub(crate) metric: &'static str,
    pub(crate) actual: f64,
    pub(crate) required: f64,
}

impl Measured {
    /// Whether the metric falls below the percentage it must reach.
    pub(crate) fn short(&self) -> bool {
        self.actual < self.required
    }
}

/// Each metric of an llvm-cov JSON export, lines and branches, with `min_lines` and
/// `min_branches`, the percentages each must reach.
pub(crate) fn measured(
    json: &str,
    min_lines: f64,
    min_branches: f64,
) -> anyhow::Result<Vec<Measured>> {
    let export: Export = serde_json::from_str(json).context("parsing the llvm-cov JSON export")?;
    let totals = &export
        .data
        .first()
        .context("the llvm-cov export has no data")?
        .totals;
    Ok([
        ("lines", totals.lines, min_lines),
        ("branches", totals.branches, min_branches),
    ]
    .into_iter()
    .map(|(metric, summary, required)| Measured {
        metric,
        actual: summary.percent(),
        required,
    })
    .collect())
}

/// What the gate prints of `measured`: every metric's total, whether it passes or not, and an
/// error line for each that falls short.
pub(crate) fn summary(measured: &[Measured]) -> String {
    let mut summary = String::new();
    for Measured {
        metric,
        actual,
        required,
    } in measured
    {
        writeln!(
            summary,
            "{metric} coverage {actual:.2}%, at least {required:.2}%"
        )
        .expect("writing to a string");
    }
    for short in measured.iter().filter(|measured| measured.short()) {
        writeln!(
            summary,
            "error: {} coverage {:.2}% is below {:.2}%",
            short.metric, short.actual, short.required
        )
        .expect("writing to a string");
    }
    summary
}

/// Reads the export at `path`, prints every metric's total and each shortfall, and fails when
/// there is one.
#[expect(clippy::print_stdout, reason = "the totals are the command's output")]
pub(crate) fn run(path: &Path, min_lines: f64, min_branches: f64) -> anyhow::Result<ExitCode> {
    let json = fs::read_to_string(path).with_context(|| format!("reading {}", path.display()))?;
    let measured = measured(&json, min_lines, min_branches)?;
    print!("{}", summary(&measured));
    Ok(if measured.iter().any(Measured::short) {
        ExitCode::FAILURE
    } else {
        ExitCode::SUCCESS
    })
}
