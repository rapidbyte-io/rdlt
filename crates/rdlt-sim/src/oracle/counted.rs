//! What runs' reports count against what the destination published: where the reports are
//! complete, the rows each stream committed are those its tables took, and a report's rows, which
//! its receipts give, are its streams'.

#[cfg(test)]
mod tests;

use std::collections::BTreeMap;

use rdlt_engine::Report;

use crate::destination::published_rows;
use crate::seed::Seed;
use crate::world::World;

/// Checks that `reports`, of every run since the destination had published `before` and complete,
/// count for each stream of `world` the rows its tables took since, and in each report the rows of
/// its streams.
///
/// # Panics
///
/// Panics, naming the seed and `phase`, where a count differs.
pub(super) fn check_counted(
    world: &World,
    before: &BTreeMap<String, u64>,
    reports: &[Report],
    (phase, seed): (usize, Seed),
) {
    let streams: Vec<&str> = world
        .workload
        .streams
        .iter()
        .map(|stream| stream.name.as_str())
        .collect();
    let now = published_rows(world);
    if let Some(miscounted) = miscounted(&streams, (before, &now), reports) {
        panic!("seed {seed}: phase {phase}: {miscounted}");
    }
}

/// What `reports` count otherwise than the destination published of `streams` between the
/// tallies `before` and `now`, or than the rows of a report's streams; none where they agree.
fn miscounted(
    streams: &[&str],
    (before, now): (&BTreeMap<String, u64>, &BTreeMap<String, u64>),
    reports: &[Report],
) -> Option<String> {
    for stream in streams {
        let took = |published: &BTreeMap<String, u64>| published.get(*stream).copied().unwrap_or(0);
        let published = took(now) - took(before);
        let counted: u64 = reports
            .iter()
            .filter_map(|report| report.streams.get(*stream))
            .map(|counts| counts.rows)
            .sum();
        if counted != published {
            return Some(format!(
                "the reports count {counted} rows committed of stream {stream}, whose tables took \
                 {published}"
            ));
        }
    }
    reports.iter().find_map(|report| {
        let streams: u64 = report.streams.values().map(|counts| counts.rows).sum();
        (report.rows != streams).then(|| {
            format!(
                "a report's receipts count {} rows, its streams {streams}",
                report.rows
            )
        })
    })
}
