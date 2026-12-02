use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, UNIX_EPOCH};

use rdlt_connector::{CommitKey, Epoch, Headroom, PartitionId, PipelineId, Receipt, StreamName};

use super::{
    AttemptLog, AttemptRecord, ColumnDiscards, CommitRecord, Committed, DiscardReason, Discards,
    FilteredRows, Forgotten, Report, RunStatus, ShredCounts, StreamReport,
};
use crate::error::{Error, ErrorKind, codes};
use crate::limits::{REPORTED_ATTEMPTS, REPORTED_FORGOTTEN, REPORTED_LISTED};

fn commit(epoch: Epoch, rows: u64, streams: &[(&str, u64, u64)]) -> CommitRecord {
    CommitRecord {
        receipt: Receipt {
            key: CommitKey { epoch, seq: 1 },
            committed_at: UNIX_EPOCH,
            rows,
            bytes: rows * 10,
        },
        streams: streams
            .iter()
            .map(|(name, rows, swapped)| {
                let report = StreamReport {
                    rows: *rows,
                    bytes: rows * 10,
                    commits: 1,
                    generations_swapped: *swapped,
                    discarded_rows: 1,
                    discarded_values: 2,
                    discards: Discards::default(),
                    deletes_ignored: 0,
                    truncates_ignored: 0,
                    behind: None,
                    headroom: Headroom::default(),
                    retention_resets: 0,
                    forgotten: Forgotten::default(),
                    shred: ShredCounts {
                        parsed: 2,
                        rebuilt: 1,
                        ..ShredCounts::default()
                    },
                    filtered: FilteredRows {
                        dropped: 3,
                        deleted: 1,
                    },
                };
                (StreamName::new(name).unwrap(), report)
            })
            .collect::<BTreeMap<_, _>>(),
    }
}

/// An attempt of the session opened at `epoch`.
fn attempt(epoch: Epoch, commits: Vec<CommitRecord>, error: Option<&Error>) -> AttemptRecord {
    AttemptRecord {
        started_at: UNIX_EPOCH,
        ended_at: UNIX_EPOCH + Duration::from_secs(1),
        log: AttemptLog {
            committed: commits
                .into_iter()
                .fold(Committed::default(), |mut committed, commit| {
                    committed.add(commit).unwrap();
                    committed
                }),
            opened: Some(epoch),
            ..AttemptLog::default()
        },
        error: error.map(Error::report),
    }
}

#[test]
fn a_report_folds_every_attempt_from_receipts() {
    let first = Epoch(1);
    let second = Epoch(2);
    let failure = Error::new(ErrorKind::Source, "reading");
    let attempts = vec![
        attempt(
            first,
            vec![commit(first, 5, &[("a", 5, 0)])],
            Some(&failure),
        ),
        attempt(
            second,
            vec![
                commit(second, 7, &[("a", 3, 0), ("b", 4, 1)]),
                commit(second, 2, &[("b", 2, 0)]),
            ],
            None,
        ),
    ];
    let pipeline = PipelineId::parse("p").unwrap();
    let report = Report::fold(
        pipeline.clone(),
        RunStatus::Succeeded,
        attempts,
        Duration::from_secs(9),
        42,
    );
    assert_eq!(report.pipeline, pipeline);
    assert_eq!(report.status, RunStatus::Succeeded);
    assert_eq!((report.rows, report.bytes, report.commits), (14, 140, 3));
    assert_eq!(report.elapsed, Duration::from_secs(9));
    assert_eq!(report.peak_memory, 42);
    assert_eq!(report.attempts.len(), 2);
    assert_eq!(
        (report.attempts[0].rows, report.attempts[0].commits),
        (5, 1)
    );
    assert_eq!(
        report.attempts[0].error.as_ref().map(|error| error.kind),
        Some(ErrorKind::Source)
    );
    assert_eq!(
        (
            report.attempts[1].rows,
            report.attempts[1].bytes,
            report.attempts[1].commits
        ),
        (9, 90, 2)
    );
    assert_eq!(report.attempts[1].error, None);
    let a = &report.streams["a"];
    assert_eq!(
        (a.rows, a.bytes, a.commits, a.generations_swapped),
        (8, 80, 2, 0)
    );
    // Each commit's shredding is summed: two parses and a rebuild a commit.
    assert_eq!((a.shred.parsed, a.shred.rebuilt, a.shred.exact), (4, 2, 0));
    assert_eq!((a.filtered.dropped, a.filtered.deleted), (6, 2));
    let b = &report.streams["b"];
    assert_eq!((b.rows, b.commits, b.generations_swapped), (6, 2, 1));
}

#[test]
fn a_report_lists_the_latest_attempts_and_counts_every_one() {
    let attempts: Vec<AttemptRecord> = (0..REPORTED_ATTEMPTS as u64 + 5)
        .map(|epoch| {
            let epoch = Epoch(epoch);
            attempt(epoch, vec![commit(epoch, 2, &[("orders", 2, 16)])], None)
        })
        .collect();
    let first_listed = attempts[5].log.opened;
    let pipeline = PipelineId::parse("orders").unwrap();
    let report = Report::fold(pipeline, RunStatus::Stopped, attempts, Duration::ZERO, 0);
    assert_eq!(report.attempts.len(), REPORTED_ATTEMPTS);
    assert_eq!(report.attempts[0].epoch, first_listed);
    assert_eq!(report.attempted, REPORTED_ATTEMPTS as u64 + 5);
    // What each attempt committed still counts, listed or not.
    assert_eq!(report.commits, REPORTED_ATTEMPTS as u64 + 5);
    assert_eq!(report.rows, 2 * (REPORTED_ATTEMPTS as u64 + 5));
}

#[test]
fn a_commit_credited_to_a_folded_attempt_counts_toward_it_and_the_run() {
    let pipeline = PipelineId::parse("orders").unwrap();
    let failed = Epoch(1);
    let mut report = Report::new(pipeline);
    report.absorb(attempt(failed, vec![], None)).unwrap();
    report
        .credit(commit(failed, 3, &[("orders", 3, 24)]))
        .unwrap();
    assert_eq!((report.commits, report.rows, report.bytes), (1, 3, 30));
    assert_eq!(report.streams["orders"].rows, 3);
    let listed = &report.attempts[0];
    assert_eq!((listed.commits, listed.rows, listed.bytes), (1, 3, 30));
}

#[test]
fn a_report_totals_each_stream_s_resets_and_keeps_its_latest_known_lag_and_headroom() {
    let pipeline = PipelineId::parse("orders").unwrap();
    let mut report = Report::new(pipeline);
    let orders = || StreamName::new("orders").unwrap();
    let headroom = |bytes| Headroom {
        bytes: Some(bytes),
        time: None,
    };
    let signalled = |epoch, behind: Option<u64>, resets: u64| {
        let mut signalled = attempt(Epoch(epoch), vec![], None);
        let lag = behind.map(|behind| (orders(), (behind, headroom(behind * 2))));
        signalled.log.behind.extend(lag);
        signalled.log.retention_resets.insert(orders(), resets);
        signalled
    };
    let said = |report: &Report| {
        let stream = &report.streams["orders"];
        (stream.behind, stream.headroom)
    };
    report.absorb(signalled(1, Some(100), 1)).unwrap();
    // An attempt whose reads never said how far behind they were leaves the last it knew.
    report.absorb(signalled(2, None, 2)).unwrap();
    assert_eq!(said(&report), (Some(100), headroom(200)));
    assert_eq!(report.streams["orders"].retention_resets, 3);
    report.absorb(signalled(3, Some(7), 0)).unwrap();
    assert_eq!(said(&report), (Some(7), headroom(14)));
    assert_eq!(report.streams["orders"].retention_resets, 3);
}

/// Partitions `p{from}` up to `p{to}`, `to` left out.
fn partitions(from: usize, to: usize) -> Vec<PartitionId> {
    (from..to)
        .map(|index| PartitionId::parse(format!("p{index}")).unwrap())
        .collect()
}

#[test]
fn an_attempt_names_the_latest_partitions_it_forgot_and_counts_the_rest() {
    let mut forgotten = Forgotten::default();
    forgotten.note(partitions(0, REPORTED_FORGOTTEN));
    assert_eq!(forgotten.partitions, partitions(0, REPORTED_FORGOTTEN));
    assert_eq!(forgotten.unlisted, 0);
    forgotten.note(partitions(REPORTED_FORGOTTEN, REPORTED_FORGOTTEN + 3));
    assert_eq!(forgotten.partitions, partitions(3, REPORTED_FORGOTTEN + 3));
    assert_eq!(forgotten.unlisted, 3);
}

#[test]
fn a_report_names_the_latest_partitions_its_attempts_forgot_and_counts_the_rest() {
    let mut report = Report::new(PipelineId::parse("orders").unwrap());
    let forgot = |epoch, partitions: Vec<PartitionId>| {
        let mut forgot = attempt(Epoch(epoch), vec![], None);
        let orders = StreamName::new("orders").unwrap();
        forgot
            .log
            .forgotten
            .entry(orders)
            .or_default()
            .note(partitions);
        forgot
    };
    let most = REPORTED_FORGOTTEN;
    report.absorb(forgot(1, partitions(0, most - 1))).unwrap();
    report
        .absorb(forgot(2, partitions(most - 1, most)))
        .unwrap();
    let listed = |report: &Report| report.streams["orders"].forgotten.clone();
    assert_eq!(listed(&report).partitions, partitions(0, most));
    assert_eq!(listed(&report).unlisted, 0);
    // A later attempt forgot more than the report names: it counts what it left out.
    report
        .absorb(forgot(3, partitions(most, 3 * most)))
        .unwrap();
    assert_eq!(listed(&report).partitions, partitions(2 * most, 3 * most));
    assert_eq!(listed(&report).unlisted, u64::try_from(2 * most).unwrap());
    report
        .absorb(forgot(4, partitions(3 * most, 3 * most + 1)))
        .unwrap();
    assert_eq!(
        listed(&report).partitions,
        partitions(2 * most + 1, 3 * most + 1)
    );
    assert_eq!(
        listed(&report).unlisted,
        u64::try_from(2 * most + 1).unwrap()
    );
}

/// A commit of the session opened at `epoch` whose receipt counts `rows` and `bytes`.
fn counted(epoch: Epoch, rows: u64, bytes: u64) -> CommitRecord {
    CommitRecord {
        receipt: Receipt {
            rows,
            bytes,
            ..commit(epoch, 0, &[]).receipt
        },
        streams: BTreeMap::new(),
    }
}

fn overflowed(result: Result<(), Error>) {
    let error = result.unwrap_err();
    assert_eq!(
        (error.kind(), error.code(), error.is_retryable()),
        (ErrorKind::Destination, Some(codes::RECEIPT_OVERFLOW), false)
    );
}

#[test]
fn receipts_counting_past_a_total_are_refused_and_change_nothing() {
    let epoch = Epoch(1);
    for (rows, bytes) in [(u64::MAX, 0), (0, u64::MAX)] {
        let mut committed = Committed::default();
        committed.add(counted(epoch, rows, bytes)).unwrap();
        overflowed(committed.add(counted(epoch, 1, 1)));
        assert_eq!(
            (committed.commits, committed.rows, committed.bytes),
            (1, rows, bytes)
        );
        let mut report = Report::new(PipelineId::parse("orders").unwrap());
        report
            .absorb(attempt(epoch, vec![counted(epoch, rows, bytes)], None))
            .unwrap();
        overflowed(report.absorb(attempt(epoch, vec![counted(epoch, 1, 1)], None)));
        overflowed(report.credit(counted(epoch, 1, 1)));
        assert_eq!(
            (report.attempted, report.commits, report.rows, report.bytes),
            (1, 1, rows, bytes)
        );
        let listed = &report.attempts[0];
        assert_eq!((listed.rows, listed.bytes), (rows, bytes));
    }
}

#[test]
fn a_receipt_counting_other_rows_than_were_sealed_names_the_stream_of_a_commit_of_one_alone() {
    let orders = StreamName::new("orders").unwrap();
    for (streams, named) in [
        (&[][..], None),
        (&[("orders", 3, 0)][..], Some(&orders)),
        (&[("orders", 3, 0), ("users", 4, 0)][..], None),
    ] {
        let sealed = commit(Epoch(1), 9, streams);
        let error =
            super::counted(sealed.receipt.key, sealed.receipt.rows, &sealed.streams).unwrap_err();
        assert_eq!(
            (error.kind(), error.code(), error.is_retryable()),
            (
                ErrorKind::Destination,
                Some(codes::RECEIPT_ROWS_MISMATCH),
                false
            ),
            "{error}"
        );
        assert_eq!(error.stream(), named, "{error}");
    }
}

#[test]
fn discards_name_their_first_columns_and_count_the_rows_and_values_of_the_rest() {
    let table: Arc<str> = Arc::from("orders");
    let column = |index: usize| Arc::<str>::from(format!("c{index:03}"));
    let mut segment = ColumnDiscards::default();
    assert!(segment.is_empty());
    for index in 0..REPORTED_LISTED + 2 {
        segment.add(
            (&table, &column(index)),
            DiscardReason::SchemaChange,
            (1, 2),
        );
    }
    assert!(!segment.is_empty());
    // A column already named counts on, however many are named.
    segment.add((&table, &column(0)), DiscardReason::SchemaChange, (0, 5));
    let reported = segment.reported();
    assert_eq!(reported.listed.len(), REPORTED_LISTED);
    assert_eq!((reported.listed[0].rows, reported.listed[0].values), (1, 7));
    assert_eq!((reported.unlisted_rows, reported.unlisted_values), (2, 4));
    // A run's report adds each commit's, naming columns while there is room.
    let mut run = Discards::default();
    run.absorb(&reported);
    run.absorb(&reported);
    assert_eq!(run.listed.len(), REPORTED_LISTED);
    assert_eq!(run.listed[0].values, 14);
    assert_eq!((run.unlisted_rows, run.unlisted_values), (4, 8));
    // A column first met once the run names as many as it may is counted, not named.
    let mut late = ColumnDiscards::default();
    let column: Arc<str> = Arc::from("late");
    late.add((&table, &column), DiscardReason::OutOfRange, (3, 4));
    run.absorb(&late.reported());
    assert_eq!(run.listed.len(), REPORTED_LISTED);
    assert_eq!((run.unlisted_rows, run.unlisted_values), (7, 12));
}
