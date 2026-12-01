use std::collections::BTreeMap;

use rdlt_connector::{CommitKey, Epoch, PipelineId, Receipt, StreamName};

use super::{Credit, Ledger};
use crate::error::{ErrorKind, codes};
use crate::report::{AttemptLog, AttemptRecord, Pending, StreamReport};

/// The key of commit `seq` of the session opened at `epoch`.
fn key(epoch: u64, seq: u64) -> CommitKey {
    CommitKey {
        epoch: Epoch(epoch),
        seq,
    }
}

/// The receipt of the commit keyed `key`, of `rows` rows, as the destination keeps it.
fn landed(key: CommitKey, rows: u64) -> Receipt {
    Receipt {
        key,
        committed_at: std::time::UNIX_EPOCH,
        rows,
        bytes: rows * 10,
    }
}

/// An attempt that opened at `epoch`, or opened nothing, and which failed with the commit keyed
/// `pending` in flight.
fn attempt(opened: Option<u64>, pending: Option<CommitKey>) -> AttemptRecord {
    let streams = BTreeMap::from([(
        StreamName::new("orders").unwrap(),
        StreamReport {
            rows: 3,
            commits: 1,
            ..StreamReport::default()
        },
    )]);
    AttemptRecord {
        started_at: std::time::UNIX_EPOCH,
        ended_at: std::time::UNIX_EPOCH,
        log: AttemptLog {
            opened: opened.map(Epoch),
            pending: pending.map(|key| Pending {
                key,
                streams: streams.clone(),
            }),
            ..AttemptLog::default()
        },
        error: None,
    }
}

#[test]
fn a_lost_answer_is_credited_as_the_next_open_finds_its_key_landed() {
    let mut ledger = Ledger::new(PipelineId::parse("orders").unwrap());
    ledger
        .record(attempt(Some(2), Some(key(2, 1))), true)
        .unwrap();
    // The destination counted the rows the commit staged, as its seals did, and the bytes it
    // wrote; the report takes its count.
    let found = landed(key(2, 1), 3);
    let credited = ledger.opened(Some(&found)).unwrap();
    assert_eq!(credited, Some(Credit { rows: 3, bytes: 30 }));
    // Credited as the attempt that found it opens, before that attempt ends.
    let report = ledger.report();
    assert_eq!((report.commits, report.rows, report.bytes), (1, 3, 30));
    assert_eq!(report.streams["orders"].rows, 3);
    assert_eq!(
        (report.attempts[0].epoch, report.attempts[0].commits),
        (Some(Epoch(2)), 1),
        "credited to the attempt whose epoch its key names"
    );
    ledger.record(attempt(Some(3), None), false).unwrap();
    let report = ledger.report();
    assert_eq!((report.attempted, report.commits, report.rows), (2, 1, 3));
    assert_eq!(ledger.opened(Some(&found)).unwrap(), None, "credited once");
}

#[test]
fn a_commit_in_flight_whose_key_did_not_land_is_never_credited() {
    for found in [None, Some(landed(key(2, 0), 9)), Some(landed(key(1, 7), 9))] {
        let mut ledger = Ledger::new(PipelineId::parse("orders").unwrap());
        ledger
            .record(attempt(Some(2), Some(key(2, 1))), true)
            .unwrap();
        assert_eq!(ledger.opened(found.as_ref()).unwrap(), None, "{found:?}");
        ledger.record(attempt(Some(3), None), false).unwrap();
        // A later open that finds it is too late: a commit landed on it, or it never did.
        let later = landed(key(2, 1), 4);
        assert_eq!(ledger.opened(Some(&later)).unwrap(), None, "{found:?}");
        let report = ledger.report();
        assert_eq!((report.commits, report.rows), (0, 0), "{found:?}");
    }
}

#[test]
fn a_commit_in_flight_waits_past_an_attempt_that_opened_nothing() {
    let mut ledger = Ledger::new(PipelineId::parse("orders").unwrap());
    ledger
        .record(attempt(Some(2), Some(key(2, 1))), true)
        .unwrap();
    ledger.record(attempt(None, None), true).unwrap();
    let credited = ledger.opened(Some(&landed(key(2, 1), 3))).unwrap();
    assert_eq!(credited, Some(Credit { rows: 3, bytes: 30 }));
    ledger.record(attempt(Some(3), None), false).unwrap();
    let report = ledger.report();
    assert_eq!((report.attempted, report.commits, report.rows), (3, 1, 3));
}

#[test]
fn a_lost_answer_whose_receipt_counts_other_rows_than_its_seals_is_refused_and_not_credited() {
    let mut ledger = Ledger::new(PipelineId::parse("orders").unwrap());
    ledger
        .record(attempt(Some(2), Some(key(2, 1))), true)
        .unwrap();
    // The commit may have landed without its rows: the attempt that finds it reads nothing past.
    let error = ledger.opened(Some(&landed(key(2, 1), 0))).unwrap_err();
    assert_eq!(error.code(), Some(codes::RECEIPT_ROWS_MISMATCH), "{error}");
    assert_eq!(
        (error.kind(), error.is_retryable()),
        (ErrorKind::Destination, false)
    );
    assert_eq!(error.stream(), Some(&StreamName::new("orders").unwrap()));
    let report = ledger.report();
    assert_eq!((report.commits, report.rows), (0, 0));
}
