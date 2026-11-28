use std::collections::BTreeMap;
use std::time::Duration;

use rdlt_connector::PipelineId;
use rdlt_engine::{Counters, Report, RunStatus, StreamReport};

use super::miscounted;

/// A report whose receipts count `rows`, and whose streams count `streams`' rows.
fn report(rows: u64, streams: &[(&str, u64)]) -> Report {
    Report {
        pipeline: PipelineId::parse("sim").unwrap(),
        status: RunStatus::Succeeded,
        attempts: Vec::new(),
        attempted: 1,
        elapsed: Duration::ZERO,
        rows,
        bytes: 0,
        commits: 1,
        peak_memory: 0,
        counters: Counters::default(),
        streams: streams
            .iter()
            .map(|(stream, rows)| {
                let counts = StreamReport {
                    rows: *rows,
                    ..StreamReport::default()
                };
                ((*stream).to_owned(), counts)
            })
            .collect(),
    }
}

#[test]
fn reports_count_what_each_stream_s_tables_took_and_a_report_its_streams() {
    let streams = ["s0", "s1"];
    let before = BTreeMap::from([("s0".to_owned(), 4)]);
    let now = BTreeMap::from([("s0".to_owned(), 14), ("s1".to_owned(), 6)]);
    let agreeing = [report(12, &[("s0", 6), ("s1", 6)]), report(4, &[("s0", 4)])];
    assert_eq!(miscounted(&streams, (&before, &now), &agreeing), None);
    // Every report's receipts agree with what the run's events told, as both are the receipts'.
    for miscounting in [
        // A stream's rows counted twice.
        vec![
            report(12, &[("s0", 12), ("s1", 6)]),
            report(4, &[("s0", 4)]),
        ],
        // A landed commit credited to the other stream.
        vec![report(12, &[("s1", 12)]), report(4, &[("s0", 4)])],
        // Receipts counting more than the streams.
        vec![report(16, &[("s0", 6), ("s1", 6)]), report(4, &[("s0", 4)])],
    ] {
        assert!(
            miscounted(&streams, (&before, &now), &miscounting).is_some(),
            "{miscounting:?}"
        );
    }
}
