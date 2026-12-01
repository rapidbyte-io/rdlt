mod acks;
mod changes;
mod floods;
mod history;
mod read_back;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, LazyLock};
use std::time::UNIX_EPOCH;

use arrow_array::RecordBatch;
use arrow_array::cast::AsArray;
use arrow_schema::DataType;
use bytes::Bytes;
use parking_lot::Mutex;
use schemars::JsonSchema;
use serde::Deserialize;
use serde_json::json;

use super::{
    BARRIER_SLACK, Clause, ClauseResult, DESTINATION_CLAUSES, Observed, Outcome, Probe, Report,
    SOURCE_CLAUSES, Unprobed, Verdict, Wired, certify_destination,
    certify_destination_factory_observed, certify_source, certify_source_factory_observed,
};
use crate::capabilities::{
    Capabilities, IdentifierCase, IdentifierChars, IdentifierRules, SchemaChanges,
};
use crate::catalog::{Catalog, Checkpointing, StreamSpec};
use crate::change::ChangeOp;
use crate::commit::{CommitMeta, Receipt};
use crate::cursor::Cursor;
use crate::destination::{
    Deletion, DestinationConnector, MergeKey, OpenContext, Opened, RootKey, Session, TableChange,
    TableRef, TableWriter, WriteStats,
};
use crate::emitter::Emitter;
use crate::error::{COLUMN_MISSING, COMMIT_STALE, ConnectorError, ConnectorErrorKind, Result};
use crate::id::{
    Epoch, GenerationId, PartitionId, PipelineId, SchemaVersion, SegmentId, StreamName, TablePath,
};
use crate::landed::{Answer, Fence, answer};
use crate::sink::Push;
use crate::source::{
    Partition, PartitionPlan, ReadStream, SourceConnector, Streams, acknowledging_source_factory,
};
use crate::spec::{BoxFuture, ConnectContext};
use crate::state::{StateChange, StateRecord, StreamState};
use crate::types::{Field, LogicalType};

fn failed(report: &Report) -> Vec<&'static str> {
    report.failures().map(|result| result.clause.id).collect()
}

/// A source that is correct unless a flag breaks one behavior.
#[derive(Deserialize, JsonSchema)]
#[serde(default)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "each flag breaks one behavior"
)]
struct PagesConfig {
    pages: u32,
    ignore_cursor: bool,
    /// A read from a cursor starts a page before it and ends a page short: as many rows as it
    /// owes, not the ones.
    shifted: bool,
    ignore_barriers: bool,
    /// Its reads send no checkpoint at all.
    uncheckpointed: bool,
    /// Its reads checkpoint once, after their last page, whatever is pending, as a stream that
    /// checkpoints only where it would anyway does.
    checkpoint_at_end: bool,
    /// Its reads send a checkpoint of where they start before their first page, as a stream
    /// that starts from a position of its own does.
    opening_checkpoint: bool,
    /// A read from this page's cursor or a later one is shifted as `shifted` shifts every read;
    /// 0 shifts none.
    shifted_from: u32,
    natural: bool,
    unstable_discover: bool,
    empty_catalog: bool,
    repeat_partitions: bool,
    fail_on_stop: bool,
    refuse_connect: bool,
    /// Fails its check, though it reads.
    refuse_check: bool,
    /// Fails every read, though it checks.
    refuse_reads: bool,
    /// Its reads wait for data that never comes, as a quiet stream's do.
    idle: bool,
    /// The call that never returns: `connect`, `check`, `discover` or `plan`.
    hang: String,
    /// How a plan from a state naming a partition breaks: `renamed` names the partition anew, so
    /// it is read again from its start; `forgotten` names none, so the rest is never read.
    replanned: String,
    /// The phase its plans name, as a stream read in phases does; 0 names none.
    phase: u16,
    /// The page its phase starts at, which its plans name; a read from before it is refused, as
    /// a change stream's is from before the position its snapshot captured.
    start: u32,
    /// A read from the start pushes two pages a push, and any other one a push, as a source
    /// pushes what each poll returned; it checkpoints after each push.
    regroup: bool,
}

impl Default for PagesConfig {
    fn default() -> Self {
        Self {
            pages: 4,
            ignore_cursor: false,
            shifted: false,
            ignore_barriers: false,
            uncheckpointed: false,
            checkpoint_at_end: false,
            opening_checkpoint: false,
            shifted_from: 0,
            natural: false,
            unstable_discover: false,
            empty_catalog: false,
            repeat_partitions: false,
            fail_on_stop: false,
            refuse_connect: false,
            refuse_check: false,
            refuse_reads: false,
            idle: false,
            hang: String::new(),
            replanned: String::new(),
            phase: 0,
            start: 0,
            regroup: false,
        }
    }
}

struct Pages {
    config: PagesConfig,
    discovered: AtomicBool,
}

impl PagesConfig {
    /// Never returns when this configuration hangs in `call`.
    async fn hang_in(&self, call: &str) {
        if self.hang == call {
            std::future::pending::<()>().await;
        }
    }
}

impl SourceConnector for Pages {
    const ID: &'static str = "io.test.pages";
    const VERSION: &'static str = "0.0.1";
    type Config = PagesConfig;

    async fn connect(config: PagesConfig, _context: &ConnectContext) -> Result<Self> {
        config.hang_in("connect").await;
        if config.refuse_connect {
            return Err(ConnectorError::config("refused")
                .with_source(std::io::Error::other("the vault is sealed")));
        }
        Ok(Self {
            config,
            discovered: AtomicBool::new(false),
        })
    }

    async fn check(&self) -> Result<()> {
        self.config.hang_in("check").await;
        if self.config.refuse_check {
            return Err(ConnectorError::config("refused"));
        }
        Ok(())
    }

    fn streams(&self) -> Streams<Self> {
        if self.config.empty_catalog {
            Streams::new()
        } else {
            Streams::new().with(Page {
                natural: self.config.natural,
            })
        }
    }

    async fn discover(&self) -> Result<Catalog> {
        self.config.hang_in("discover").await;
        let mut streams: Vec<StreamSpec> =
            self.streams().catalog().map(Vec::from).unwrap_or_default();
        if self.config.unstable_discover && self.discovered.swap(true, Ordering::SeqCst) {
            streams.push(StreamSpec::new(StreamName::new("late").unwrap()));
        }
        Ok(Catalog::new(streams).unwrap())
    }
}

struct Page {
    natural: bool,
}

impl ReadStream<Pages> for Page {
    type Cursor = u32;

    fn spec(&self) -> StreamSpec {
        let checkpointing = if self.natural {
            Checkpointing::Natural
        } else {
            Checkpointing::OnDemand
        };
        StreamSpec::new(StreamName::new("pages").unwrap()).with_checkpointing(checkpointing)
    }

    async fn partitions(&self, source: &Pages, state: &StreamState) -> Result<Vec<Partition>> {
        source.config.hang_in("plan").await;
        if !state.partitions.is_empty() {
            match source.config.replanned.as_str() {
                "renamed" => return Ok(vec![Partition::new(PartitionId::parse("again").unwrap())]),
                "forgotten" => return Ok(Vec::new()),
                _ => {}
            }
        }
        let copies = if source.config.repeat_partitions {
            2
        } else {
            1
        };
        // Bounded, so `S-PARTITION` checks it.
        Ok(vec![Partition::new(PartitionId::whole()); copies])
    }

    async fn plan(&self, source: &Pages, state: &StreamState) -> Result<PartitionPlan> {
        let mut plan = PartitionPlan::from(self.partitions(source, state).await?);
        if source.config.start > 0 {
            let start = Cursor::encode(Self::CURSOR_VERSION, &source.config.start)?;
            for partition in &plan.partitions {
                plan.starts.insert(partition.id().clone(), start.clone());
            }
        }
        Ok(match source.config.phase {
            0 => plan,
            phase => plan.phase(phase),
        })
    }

    async fn read(
        &self,
        source: &Pages,
        _partition: &Partition,
        cursor: u32,
        out: &mut Emitter<u32>,
    ) -> Result<()> {
        if source.config.refuse_reads {
            return Err(ConnectorError::new(
                ConnectorErrorKind::Transient,
                "the pages are gone",
            ));
        }
        if source.config.idle {
            std::future::pending::<()>().await;
        }
        if cursor < source.config.start {
            return Err(ConnectorError::data("the phase starts later"));
        }
        let late = source.config.shifted_from > 0 && cursor >= source.config.shifted_from;
        let shifted = source.config.shifted || late;
        let (start, end) = match (source.config.ignore_cursor, shifted) {
            (true, _) => (0, source.config.pages),
            (false, true) if cursor > 0 => (cursor - 1, source.config.pages - 1),
            (false, _) => (cursor, source.config.pages),
        };
        let width = if source.config.regroup && cursor == 0 {
            2
        } else {
            1
        };
        let pages: Vec<u32> = (start..end).collect();
        if source.config.opening_checkpoint {
            out.checkpoint(&start).await?;
        }
        for pushed in pages.chunks(width) {
            let rows: Vec<serde_json::Value> =
                pushed.iter().map(|page| json!({ "page": page })).collect();
            let sent = out.rows(&rows).await;
            if source.config.fail_on_stop && sent.is_err() {
                return Err(ConnectorError::data("gave up"));
            }
            sent?;
            let answers = !source.config.ignore_barriers || !out.checkpoint_due();
            let last = pushed.last() == pages.last();
            let due = !source.config.checkpoint_at_end || last;
            if answers && due && !source.config.uncheckpointed {
                out.checkpoint(&(pushed.last().unwrap() + 1)).await?;
            }
        }
        Ok(())
    }
}

#[test]
fn a_wired_certification_shows_the_limits_its_reads_are_cut_to() {
    let factory = acknowledging_source_factory::<Pages>();
    let wired = Wired {
        limits: rdlt_wire::Limits::default(),
        barriers: factory.as_ref(),
    };
    let shown = format!("{wired:?}");
    assert!(
        shown.starts_with("Wired { limits: Limits { frame_bytes: "),
        "{shown}"
    );
}

#[tokio::test]
async fn a_correct_source_passes_every_clause() {
    certify_source::<Pages>(json!({})).await.assert_passed();
}

#[tokio::test]
async fn a_source_with_no_data_is_incomplete_where_nothing_could_be_seen() {
    let empty = certify_source::<Pages>(json!({ "pages": 0 })).await;
    assert_eq!(empty.verdict(), Verdict::Incomplete, "{empty}");
    // A stream that never checkpoints leaves nothing to resume, or plan again, from; one that
    // never pushes, no barrier it had to answer.
    for clause in ["S-RESUME", "S-PARTITION", "S-BARRIER"] {
        assert!(
            matches!(empty.outcome(clause), Some(Outcome::Unobserved(_))),
            "{clause}: {empty}"
        );
    }
    let unobserved: Vec<_> = empty.unobserved().map(|result| result.clause.id).collect();
    assert_eq!(unobserved, ["S-RESUME", "S-PARTITION", "S-BARRIER"]);
}

#[tokio::test]
async fn a_source_whose_reads_push_once_and_answer_after_shows_nothing_of_its_barriers() {
    let report = certify_source::<Pages>(json!({ "pages": 1 })).await;
    assert!(
        matches!(report.outcome("S-BARRIER"), Some(Outcome::Unobserved(_))),
        "{report}"
    );
}

#[tokio::test]
async fn a_source_that_answers_a_barrier_only_as_its_read_starts_fails_s_barrier() {
    // It answers the barrier pending as it starts, and no other until its read ends.
    let config = json!({ "opening_checkpoint": true, "checkpoint_at_end": true, "pages": 64 });
    let report = certify_source::<Pages>(config).await;
    assert_eq!(failed(&report), ["S-BARRIER"], "{report}");
    // Barrier 2 is raised at the read's first push, so every page after it was sent with it
    // pending.
    let Some(Outcome::Failed(reason)) = report.outcome("S-BARRIER") else {
        panic!("{report}");
    };
    assert!(
        reason.contains("answered barrier 2 only after the last of the 63 pushes"),
        "{reason}"
    );
}

#[tokio::test]
async fn a_source_that_never_answers_a_barrier_raised_during_its_read_fails_s_barrier() {
    let config = json!({ "opening_checkpoint": true, "uncheckpointed": true, "pages": 64 });
    let report = certify_source::<Pages>(config).await;
    let Some(Outcome::Failed(reason)) = report.outcome("S-BARRIER") else {
        panic!("{report}");
    };
    assert!(
        reason.contains("never answered barrier 2 before the last of the 63 pushes"),
        "{reason}"
    );
}

#[tokio::test]
async fn a_read_as_long_as_the_reference_sources_fixtures_has_its_second_barrier_judged() {
    // The reference sources' fixtures, a checkpoint after each push but the last, end their reads
    // at event `2 * pushes - 1`, 8 past the first `S-BARRIER` judges: a read whose last push
    // comes as late, and that answers only as it starts, fails.
    let pushes = (BARRIER_SLACK + 11).div_ceil(2);
    let pages = 2 * pushes - 1;
    let config = json!({ "opening_checkpoint": true, "checkpoint_at_end": true, "pages": pages });
    let report = certify_source::<Pages>(config).await;
    assert_eq!(failed(&report), ["S-BARRIER"], "{report}");
}

#[tokio::test]
async fn a_source_whose_plans_name_their_phase_is_planned_again_within_it() {
    let report = certify_source::<Pages>(json!({ "phase": 2, "start": 1 })).await;
    report.assert_passed();
    assert_eq!(report.outcome("S-PARTITION"), Some(&Outcome::Passed));
}

#[test]
fn a_report_passes_only_when_every_clause_that_applies_was_seen_to_be_met() {
    let result = |outcome: &Outcome| ClauseResult {
        clause: Clause {
            id: "S-CHECK",
            statement: "a statement",
            unless: "",
        },
        outcome: outcome.clone(),
        note: None,
    };
    let (passed, failed) = (Outcome::Passed, Outcome::Failed("broken".into()));
    let inapplicable = Outcome::Inapplicable("not served".into());
    let unobserved = Outcome::Unobserved("not seen".into());
    let cases: [(&[&Outcome], Verdict); 9] = [
        (&[], Verdict::Incomplete),
        (&[&passed], Verdict::Passed),
        (&[&passed, &inapplicable], Verdict::Passed),
        // A report none of whose clauses applies certified nothing.
        (&[&inapplicable, &inapplicable], Verdict::Incomplete),
        (&[&passed, &unobserved], Verdict::Incomplete),
        (&[&unobserved], Verdict::Incomplete),
        (&[&passed, &failed], Verdict::Failed),
        (&[&unobserved, &failed, &inapplicable], Verdict::Failed),
        (&[&failed], Verdict::Failed),
    ];
    for (outcomes, verdict) in cases {
        let report = Report {
            connector: "test.verdict".to_owned(),
            results: outcomes.iter().copied().map(result).collect(),
        };
        assert_eq!(report.verdict(), verdict, "{report}");
        assert_eq!(report.passed(), verdict == Verdict::Passed, "{report}");
        let asserted = std::panic::catch_unwind(|| report.assert_passed());
        assert_eq!(asserted.is_ok(), verdict == Verdict::Passed, "{report}");
        // Whatever was not observed, nothing failed and something passed.
        let kept = verdict != Verdict::Failed && outcomes.contains(&&passed);
        let asserted = std::panic::catch_unwind(|| report.assert_none_failed());
        assert_eq!(asserted.is_ok(), kept, "{report}");
        assert_eq!(
            report.failures().count(),
            usize::from(outcomes.contains(&&failed))
        );
        let unseen = outcomes.iter().filter(|outcome| ***outcome == unobserved);
        assert_eq!(report.unobserved().count(), unseen.count());
    }
}

#[test]
fn a_report_ends_with_its_verdict_and_how_many_clauses_fared_each_way() {
    let result = |outcome: Outcome| ClauseResult {
        clause: Clause {
            id: "S-CHECK",
            statement: "a statement",
            unless: "",
        },
        outcome,
        note: None,
    };
    let mut results = vec![result(Outcome::Passed), result(Outcome::Passed)];
    results.extend((0..3).map(|_| result(Outcome::Unobserved("unseen".into()))));
    results.extend((0..4).map(|_| result(Outcome::Inapplicable("undeclared".into()))));
    let mut report = Report {
        connector: "test.summary".to_owned(),
        results,
    };
    assert_eq!(
        report.summary(),
        "incomplete: 2 passed, 0 failed, 3 not observed, 4 not applicable"
    );
    report
        .results
        .push(result(Outcome::Failed("broken".into())));
    assert_eq!(
        report.summary(),
        "failed: 2 passed, 1 failed, 3 not observed, 4 not applicable"
    );
    assert_eq!(
        report.to_string().lines().last(),
        Some(report.summary().as_str())
    );
    assert_eq!(
        [Verdict::Passed, Verdict::Incomplete, Verdict::Failed].map(Verdict::as_str),
        ["passed", "incomplete", "failed"]
    );
    assert_eq!(Verdict::Incomplete.to_string(), "incomplete");
}

#[tokio::test]
async fn the_barrier_clause_does_not_apply_to_natural_checkpointing() {
    let report = certify_source::<Pages>(json!({ "natural": true })).await;
    report.assert_passed();
    assert!(
        matches!(report.outcome("S-BARRIER"), Some(Outcome::Inapplicable(_))),
        "{report}"
    );
    assert_eq!(report.outcome("S-CHECK"), Some(&Outcome::Passed));
    assert_eq!(report.outcome("S-NONE"), None);
}

#[tokio::test]
async fn each_broken_source_behavior_fails_exactly_its_clause() {
    let cases: [(&str, &[&str]); 9] = [
        // A read from a cursor that starts over, or elsewhere, reads the wrong rows however it
        // is planned.
        ("ignore_cursor", &["S-RESUME", "S-PARTITION"]),
        ("shifted", &["S-RESUME", "S-PARTITION"]),
        ("ignore_barriers", &["S-BARRIER"]),
        // It answers the barrier, after its last push.
        ("checkpoint_at_end", &["S-BARRIER"]),
        ("unstable_discover", &["S-DISCOVER"]),
        ("empty_catalog", &["S-DISCOVER"]),
        ("repeat_partitions", &["S-PLAN"]),
        ("fail_on_stop", &["S-STOP"]),
        ("refuse_check", &["S-CHECK"]),
    ];
    for (flag, clauses) in cases {
        let report = certify_source::<Pages>(json!({ flag: true })).await;
        assert_eq!(failed(&report), clauses, "{flag}: {report}");
    }
}

#[tokio::test]
async fn a_resumed_read_is_held_to_its_rows_whatever_pushes_carry_them() {
    let regrouped = certify_source::<Pages>(json!({ "regroup": true })).await;
    regrouped.assert_passed();
    let shifted = certify_source::<Pages>(json!({ "regroup": true, "shifted": true })).await;
    assert_eq!(failed(&shifted), ["S-RESUME", "S-PARTITION"], "{shifted}");
    // The first row the resumed read sent differs: the reason shows it, and the row owed.
    let Some(Outcome::Failed(reason)) = shifted.outcome("S-RESUME") else {
        panic!("{shifted}");
    };
    let parted = concat!(
        r#"resumed from checkpoint 1, its row 1 after it is {"page":1}, "#,
        r#"and the first read's {"page":2}"#,
    );
    assert!(reason.contains(parted), "{reason}");
}

#[tokio::test]
async fn a_source_that_never_checkpoints_leaves_its_resumes_unobserved() {
    let config = json!({ "uncheckpointed": true, "natural": true });
    let report = certify_source::<Pages>(config).await;
    let outcome = report.outcome("S-RESUME");
    assert!(matches!(outcome, Some(Outcome::Unobserved(_))), "{report}");
    assert!(failed(&report).is_empty(), "{report}");
    assert_eq!(report.verdict(), Verdict::Incomplete, "{report}");
}

#[tokio::test]
async fn a_source_whose_late_cursors_resume_wrongly_fails_its_resume_clause() {
    for shifted_from in [6, 7, 9] {
        let config = json!({ "pages": 12, "shifted_from": shifted_from });
        let report = certify_source::<Pages>(config).await;
        assert_eq!(failed(&report), ["S-RESUME"], "{shifted_from}: {report}");
    }
}

#[test]
fn resumes_are_sampled_from_the_first_checkpoint_to_the_last() {
    assert!(super::source::resume::sampled(0).is_empty());
    for sent in 1..=5 {
        let every: Vec<usize> = (0..sent).collect();
        assert_eq!(super::source::resume::sampled(sent), every);
    }
    assert_eq!(super::source::resume::sampled(6), [0, 1, 2, 3, 5]);
    assert_eq!(super::source::resume::sampled(12), [0, 2, 5, 8, 11]);
    assert_eq!(
        super::source::resume::sampled(1_000_001),
        [0, 250_000, 500_000, 750_000, 1_000_000]
    );
}

#[tokio::test]
async fn a_source_planned_again_with_a_gap_or_an_overlap_fails_its_partition_clause() {
    for replanned in ["renamed", "forgotten"] {
        let report = certify_source::<Pages>(json!({ "replanned": replanned })).await;
        assert_eq!(failed(&report), ["S-PARTITION"], "{replanned}: {report}");
    }
}

#[tokio::test(start_paused = true)]
async fn the_clauses_a_certification_finished_before_it_was_cut_are_kept() {
    // Its reads wait for data: the first clause that records one takes its whole bound.
    let observed = Observed::new();
    let factory = crate::source::source_factory::<Pages>();
    let certifying =
        certify_source_factory_observed(factory.as_ref(), json!({ "idle": true }), &observed);
    let cut = tokio::time::timeout(std::time::Duration::from_secs(20), certifying).await;
    assert!(cut.is_err(), "the certification ended before it was cut");
    let finished: Vec<&str> = observed
        .results()
        .iter()
        .map(|result| result.clause.id)
        .collect();
    assert_eq!(finished, ["S-CHECK", "S-DISCOVER", "S-PLAN"]);
    assert_eq!(observed.connector().as_deref(), Some("io.test.pages"));
    // Left to end, it tells every clause, as its report does.
    let observed = Observed::new();
    let report = certify_source_factory_observed(factory.as_ref(), json!({}), &observed).await;
    assert_eq!(observed.results(), report.results);
    let observed = Observed::new();
    let refused = json!({ "refuse_connect": true });
    let report = certify_source_factory_observed(factory.as_ref(), refused, &observed).await;
    assert_eq!(observed.results(), report.results);
    assert_eq!(report.results.len(), SOURCE_CLAUSES.len());
}

#[tokio::test]
async fn a_destination_tells_each_clause_as_it_ends_as_its_report_does() {
    for flag in [None, Some("refuse_connect")] {
        let observed = Observed::new();
        let name = format!("observed_{}", flag.is_some());
        let mut config = json!({ "store": name });
        if let Some(flag) = flag {
            config[flag] = json!(true);
        }
        let factory = crate::destination::destination_factory::<Vault>();
        let probe = VaultProbe(vault(&name));
        let report =
            certify_destination_factory_observed(factory.as_ref(), config, &probe, &observed).await;
        assert_eq!(observed.results(), report.results);
        assert_eq!(observed.connector().as_deref(), Some("io.test.vault"));
        assert_eq!(report.results.len(), DESTINATION_CLAUSES.len());
    }
}

/// Certification must end even when a connector never answers; a day of paused time passes
/// instantly, so a call without a timeout fails this bound instead of hanging the test.
async fn within_a_day<T>(certification: impl Future<Output = T>) -> T {
    tokio::time::timeout(std::time::Duration::from_hours(24), certification)
        .await
        .expect("certification ended")
}

#[tokio::test(start_paused = true)]
async fn a_source_whose_read_waits_for_data_passes_its_check() {
    let report = within_a_day(certify_source::<Pages>(json!({ "idle": true }))).await;
    assert_eq!(
        report.outcome("S-CHECK"),
        Some(&Outcome::Passed),
        "{report}"
    );
}

#[tokio::test]
async fn a_source_that_checks_but_cannot_read_fails_its_check() {
    let report = certify_source::<Pages>(json!({ "refuse_reads": true })).await;
    assert!(failed(&report).contains(&"S-CHECK"), "{report}");
}

#[tokio::test(start_paused = true)]
async fn a_source_call_that_never_returns_fails_instead_of_hanging() {
    let cases = [
        ("connect", SOURCE_CLAUSES.len()),
        ("check", 1),
        ("discover", SOURCE_CLAUSES.len()),
        ("plan", 6),
    ];
    for (call, failures) in cases {
        let report = within_a_day(certify_source::<Pages>(json!({ "hang": call }))).await;
        assert_eq!(failed(&report).len(), failures, "{call}: {report}");
        assert!(
            report.to_string().contains("took longer"),
            "{call}: {report}"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn a_destination_whose_flushes_never_end_fails_instead_of_hanging() {
    let report = within_a_day(certify_vault("hang_flush", Some("hang_flush"))).await;
    assert!(
        matches!(report.outcome("D-WRITERS"), Some(Outcome::Failed(_))),
        "{report}"
    );
}

#[tokio::test(start_paused = true)]
async fn a_destination_connect_that_never_returns_fails_instead_of_hanging() {
    let report = within_a_day(certify_vault("hang_connect", Some("hang_connect"))).await;
    assert_eq!(failed(&report).len(), DESTINATION_CLAUSES.len(), "{report}");
    assert!(report.to_string().contains("took longer"), "{report}");
}

#[tokio::test]
async fn a_source_that_cannot_connect_fails_every_clause() {
    let report = certify_source::<Pages>(json!({ "refuse_connect": true })).await;
    assert!(report.results.iter().all(
        |result| matches!(&result.outcome, Outcome::Failed(reason) if reason.contains("connect"))
    ));
    assert!(
        report.results.iter().all(|result| matches!(
            &result.outcome,
            Outcome::Failed(reason) if reason.contains("the vault is sealed")
        )),
        "each failure says what caused it: {report}"
    );
    let rendered = report.to_string();
    assert!(rendered.contains("FAIL S-CHECK"), "{rendered}");
    assert!(std::panic::catch_unwind(|| report.assert_passed()).is_err());
}

#[tokio::test]
async fn json_pushes_compare_by_rows_not_formatting() {
    let normalize = super::source::recording::normalize;
    let array = normalize(Push::Json(Bytes::from_static(
        b"[ {\"a\": 1}, {\"a\": 2} ]",
    )))
    .await;
    let lines = normalize(Push::Json(Bytes::from_static(b"{\"a\":1}\n{\"a\":2}\n"))).await;
    assert_eq!(array, lines);
    assert_eq!(
        array,
        Push::Json(Bytes::from_static(b"[{\"a\":1},{\"a\":2}]"))
    );
}

/// A destination that is correct unless a flag breaks one behavior.
#[derive(Default, Deserialize, JsonSchema)]
#[serde(default)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "each flag breaks one behavior"
)]
struct VaultConfig {
    store: String,
    static_epoch: bool,
    /// Keeps its pipeline's epoch with its state: a commit that deletes the pipeline's last state
    /// record starts its epochs again.
    epoch_with_state: bool,
    miscount: bool,
    /// Counts in a receipt only the rows it appends: none of those it merges or stages into a
    /// generation, as a destination that counts the rows readers see at once does.
    count_appended: bool,
    /// Counts in a receipt none of a change stream's deletes, as a destination that counts the
    /// rows it wrote does.
    count_upserts: bool,
    /// Names no table at open, though its pipeline owns some.
    forget_owned: bool,
    /// Names every pipeline's tables at open as its own.
    owned_by_all: bool,
    republish: bool,
    forget_state: bool,
    ignore_deletes: bool,
    publish_on_write: bool,
    keep_staging: bool,
    no_fence: bool,
    /// Refuses a commit, or a claim of a table, by a session a newer one fenced as a data error.
    wrong_fence_kind: bool,
    refuse_connect: bool,
    /// Applies a commit expecting another key landed than the landed key.
    ignore_after: bool,
    /// Refuses a commit expecting another key landed than the landed key as fenced, uncoded.
    uncoded_stale: bool,
    /// Answers the landed key with a receipt counting a row more than the receipt it keeps.
    recount_landed: bool,
    /// Keeps the landed key in this connection's memory, not the store.
    local_landed: bool,
    /// Keeps one landed key for every pipeline.
    shared_landed: bool,
    /// Keeps one state for every pipeline.
    shared_state: bool,
    publish_all: bool,
    /// Publishes, for each segment a commit lists, one it staged and the commit does not list.
    publish_other: bool,
    /// Stores every `name` value as null.
    blank_names: bool,
    local_epoch: bool,
    local_state: bool,
    stale_writes: bool,
    refuse_unstaged: bool,
    hang_connect: bool,
    replace_early: bool,
    merge_appends: bool,
    /// Keeps the first row of each key a merge meets, whatever its sequence.
    merge_keeps_first: bool,
    /// Keeps the last row of each key a merge meets, whatever its sequence.
    merge_keeps_last: bool,
    /// Stores a sequence as its last eight bytes, the row's, with the segment's zeroed, as a
    /// destination that keeps it as an integer of those does.
    seq_low_half: bool,
    refuse_repeated_changes: bool,
    ignore_added_columns: bool,
    refuse_widening: bool,
    /// Declares only the minimal capabilities.
    minimal: bool,
    /// Declares no schema change at all.
    fixed_schema: bool,
    /// Applies a change that conflicts with a column's type instead of refusing it.
    accept_conflicts: bool,
    /// Refuses a batch whose column is narrower than the table's.
    refuse_narrower: bool,
    /// Reports a conflict as a plain data error, without the `schema_conflict` code.
    uncoded_conflicts: bool,
    /// Refuses a batch holding a dictionary-encoded column.
    refuse_dictionaries: bool,
    /// Refuses a batch holding a dictionary whose values are not strings.
    decode_only_strings: bool,
    /// Keeps only the last table's rows staged in a segment.
    one_table_per_segment: bool,
    /// Merges a child table by its own key, as if it had no root.
    children_merge_by_key: bool,
    /// Replaces child rows only in the child tables a commit stages rows for, not in every one
    /// it lists.
    ignore_child_tables: bool,
    /// Keeps no history.
    no_history: bool,
    /// Replaces a history key's current version instead of closing it.
    history_overwrites: bool,
    /// Opens a version for a change equal to its key's current one.
    history_duplicates: bool,
    /// Closes versions without clearing their current flag.
    history_stays_current: bool,
    /// Versions a change whatever its key's newest version's sequence.
    history_ignores_seq: bool,
    /// Leaves the version a hard delete should close current.
    history_keeps_deleted: bool,
    /// Closes nothing on a truncate.
    history_ignores_truncates: bool,
    /// Keeps the closed version's sequence in the version a soft delete opens.
    history_soft_keeps_seq: bool,
    /// Spares, on a truncate, the versions its own commit opened.
    history_truncate_spares_commit: bool,
    /// Stores versions without their hash.
    history_drops_hash: bool,
    /// Keeps what a session staged in a segment its commit abandons.
    keep_abandoned: bool,
    /// Begins versions when their changes say, however late.
    history_trusts_times: bool,
    /// Begins versions no earlier than their key's versions began, whenever they ended.
    history_clamps_by_starts: bool,
    /// Begins versions no earlier than their key's versions ended, whenever they began.
    history_clamps_by_ends: bool,
    /// Versions a commit's rows in the order they arrive, whatever their sequences.
    history_ignores_order: bool,
    /// Hashes rows its own way: stores, and compares, hashes other than those it is sent.
    history_hashes_its_own_way: bool,
    /// Swaps in only the first generation a commit finishes.
    finish_one_generation: bool,
    /// Keeps the rows a session commits into a generation with that session: the pipeline's next
    /// open drops them, so a generation a newer session finishes holds only its own.
    generations_per_session: bool,
    /// Publishes its columns under lower-case names, though it declares it keeps case.
    fold_names: bool,
    /// Publishes one column of those whose names differ only in ASCII case, though it declares
    /// it keeps case.
    merge_cased_names: bool,
    /// Declares it folds identifiers to lower case and takes any character, but compares them
    /// by Unicode's simple case folding: one column of those that fold alike so is published.
    fold_simply: bool,
    /// Keeps only the staging of the table writer of the table that wrote last, of all its table
    /// writers.
    lose_writers: bool,
    /// Fails its check, though sessions open.
    refuse_check: bool,
    /// The writers it declares it runs at once, when not the default.
    writers: u16,
    /// The longest identifier it declares, when not the default.
    identifier_len: u16,
    /// Reserves `id`, and every lengthening of it its identifiers are long enough for.
    reserve_ids: bool,
    /// Declares it folds identifiers to upper case.
    upper_case: bool,
    /// Words it reserves besides.
    reserved: Vec<String>,
    /// Table prefixes it reserves.
    reserved_prefixes: Vec<String>,
    /// Never finishes a flush.
    hang_flush: bool,
    /// Lets any pipeline write into any table, whichever pipeline created it.
    share_tables: bool,
    /// Refuses every table writer of a table once another pipeline's table writer of it was
    /// refused.
    lock_on_intrusion: bool,
    /// Refuses another pipeline's table as a data error, though coded `table_owned`.
    owned_as_data: bool,
    /// Refuses another pipeline's table as a configuration error with no code.
    owned_uncoded: bool,
    /// Applies a change whatever the sequence of the row its key holds.
    ignore_seq_guard: bool,
    /// Keeps no tombstones, so a change sent again brings a removed row back.
    forget_tombstones: bool,
    /// Truncates every row, those sequenced after the truncate too.
    truncate_everything: bool,
    /// Removes the rows soft deletes and truncates should mark.
    hard_on_soft: bool,
    /// Stores null in the columns an update flags unchanged.
    drop_unchanged: bool,
    /// Skips a change whose key is null: a truncate never applies.
    skip_unkeyed: bool,
    /// Keeps a change stream's tombstones only as long as the session that made them.
    session_tombstones: bool,
    /// Keeps a table's tombstones when a generation replaces its rows.
    keep_replaced_tombstones: bool,
    /// Declares it merges no change stream.
    no_change_merges: bool,
    /// Declares it cannot replace a table's rows with a generation.
    no_replace: bool,
    /// Declares it removes rows but never marks them deleted.
    hard_deletes_only: bool,
    /// Declares it marks rows deleted but never removes them.
    soft_deletes_only: bool,
    /// Declares it keeps no column an update leaves unchanged.
    no_partial_updates: bool,
    /// Declares it drops no tables.
    no_drops: bool,
    /// Keeps the rows of the tables a commit drops.
    keep_dropped: bool,
    /// Drops a table's rows but keeps its owner, so no other pipeline may create it.
    keep_owner: bool,
    /// Drops another pipeline's table.
    drop_others: bool,
    /// Swaps a generation into another pipeline's table.
    swap_others: bool,
    /// Lets a session a newer one fenced claim a table no pipeline owns.
    stale_claims: bool,
    /// Widens a column by reading what it held back from its text, as the narrower type writes
    /// it, as the wider type.
    widen_through_text: bool,
    /// Widens a column of the rows it publishes as `widen_through_text` widens it, and takes the
    /// rows it stages as they are.
    widen_published_through_text: bool,
    /// Publishes the rows of a table that lost a column outside the pipeline without it, rather
    /// than refusing their commit.
    lose_dropped_columns: bool,
    /// Refuses a commit whose table lost a column as a plain data error, without the
    /// `column_missing` code.
    uncoded_missing_columns: bool,
    /// Publishes a commit whose table lost a column, then refuses it as `column_missing`.
    publish_before_missing: bool,
    /// Publishes a commit dropping another pipeline's table, its generations swapped in, then
    /// refuses it as `table_owned`.
    publish_before_owned: bool,
    /// Forgets what a commit dropping another pipeline's table staged as it refuses it.
    forget_refused: bool,
    /// Forgets what its session staged when a table's creation applies again.
    forget_staged_on_create_again: bool,
}

#[derive(Default)]
struct VaultStore {
    epochs: BTreeMap<PipelineId, u64>,
    state: BTreeMap<PipelineId, BTreeMap<String, StateRecord>>,
    /// The receipt of each pipeline's last commit that landed.
    landed: BTreeMap<PipelineId, Receipt>,
    staged: BTreeMap<(PipelineId, SegmentId), Vec<Staged>>,
    published: BTreeMap<String, Vec<RecordBatch>>,
    /// Committed rows of replace generations, by table and generation.
    generations: BTreeMap<(String, GenerationId), Vec<RecordBatch>>,
    /// Each table's name, by path, as table writers named it.
    tables: BTreeMap<TablePath, String>,
    /// Every schema change applied, rendered.
    changes: BTreeSet<String>,
    /// Columns added while `ignore_added_columns` was set, by table; writes drop them.
    ignored: BTreeSet<(String, String)>,
    /// Each table's columns and their types, as schema changes left them.
    columns: BTreeMap<String, BTreeMap<String, LogicalType>>,
    /// The pipeline each table belongs to: the first to refer to it.
    owners: BTreeMap<String, PipelineId>,
    /// Tables no table writer may write, under `lock_on_intrusion`.
    locked: BTreeSet<String>,
    /// Each change stream's table's tombstones.
    tombstones: BTreeMap<String, changes::Tombstones>,
    /// Columns dropped outside the pipeline, by table, which reading the table leaves out.
    dropped: BTreeSet<(String, String)>,
    /// Every column dropped outside the pipeline, by table, in the order dropped.
    drops: Vec<(String, String)>,
}

impl VaultStore {
    /// Claims `table` for `pipeline` where no pipeline owns it yet; another pipeline's table is
    /// refused as `table_owned`, unless `shared`.
    fn claim(&mut self, pipeline: &PipelineId, table: &str, shared: bool) -> Result<()> {
        let owner = self
            .owners
            .entry(table.to_owned())
            .or_insert_with(|| pipeline.clone());
        if owner == pipeline || shared {
            Ok(())
        } else {
            Err(ConnectorError::table_owned(table, owner.as_str()))
        }
    }
}

/// Every vault table writer made, so each is told from the others.
static WRITERS: AtomicU64 = AtomicU64::new(0);

/// A batch staged for a table, a replace generation of it, or a merge into it.
#[derive(Clone)]
struct Staged {
    table: String,
    writer: u64,
    generation: Option<GenerationId>,
    merge: Option<MergeKey>,
    batch: RecordBatch,
}

type SharedVault = Arc<Mutex<VaultStore>>;

static VAULTS: LazyLock<Mutex<BTreeMap<String, SharedVault>>> = LazyLock::new(Mutex::default);

fn vault(name: &str) -> SharedVault {
    Arc::clone(VAULTS.lock().entry(name.to_owned()).or_default())
}

/// The shared store, and this connection's private one for the `local_*` flags.
#[derive(Clone)]
struct VaultStores {
    shared: SharedVault,
    local: SharedVault,
}

impl VaultConfig {
    /// `refusal`, of another pipeline's table, as `owned_as_data` or `owned_uncoded` shape it.
    fn refused_as(&self, refusal: ConnectorError) -> ConnectorError {
        if self.owned_as_data {
            ConnectorError::data(refusal.to_string()).with_code("table_owned")
        } else if self.owned_uncoded {
            ConnectorError::config(refusal.to_string())
        } else {
            refusal
        }
    }

    /// The refusal of what a session a newer one fenced does, as `wrong_fence_kind` shapes it.
    fn fenced(&self, message: &str) -> ConnectorError {
        if self.wrong_fence_kind {
            ConnectorError::data(message)
        } else {
            ConnectorError::fenced(message)
        }
    }

    /// What the vault answers `meta` with before it publishes, as `fence` and its flags say; none
    /// for a commit it goes on with.
    fn answered(&self, fence: &Fence, meta: &CommitMeta) -> Option<Result<Receipt>> {
        match answer(fence, meta.key, meta.after) {
            Answer::Landed(receipt) if !self.republish => Some(Ok(Receipt {
                rows: receipt.rows + u64::from(self.recount_landed),
                ..receipt.clone()
            })),
            Answer::Stale if self.uncoded_stale => Some(Err(ConnectorError::fenced("stale"))),
            Answer::Stale if !self.ignore_after => {
                Some(Err(ConnectorError::fenced("stale").with_code(COMMIT_STALE)))
            }
            _ => None,
        }
    }

    /// The tables an open names `pipeline`'s: those it owns, as `forget_owned` and
    /// `owned_by_all` break it.
    fn owned(&self, store: &VaultStore, pipeline: &PipelineId) -> Vec<Arc<str>> {
        if self.forget_owned {
            return Vec::new();
        }
        let owners = store.owners.iter();
        let owned = owners.filter(|(_, owner)| self.owned_by_all || *owner == pipeline);
        owned.map(|(name, _)| Arc::from(name.as_str())).collect()
    }

    /// The epoch an open reports for the session it opened at `epoch`: always the first under
    /// `static_epoch`.
    fn reported(&self, epoch: u64) -> Epoch {
        Epoch(if self.static_epoch { 1 } else { epoch })
    }

    /// The identifier rules the vault declares, and keeps to.
    fn identifiers(&self) -> IdentifierRules {
        let mut rules = Capabilities::minimal().identifiers;
        if let Some(longest) = std::num::NonZeroU16::new(self.identifier_len) {
            rules.max_len = longest;
        }
        if self.reserve_ids {
            let longest = usize::from(rules.max_len.get());
            rules.reserved = (0..=longest - 2)
                .map(|more| format!("id{}", "_".repeat(more)))
                .collect();
        }
        rules.reserved.extend(self.reserved.iter().cloned());
        rules.reserved_table_prefixes = self.reserved_prefixes.iter().cloned().collect();
        if self.upper_case {
            rules.case = IdentifierCase::Upper;
        }
        if self.fold_simply {
            rules.case = IdentifierCase::Lower;
            rules.chars = IdentifierChars::Any;
        }
        rules
    }

    /// Refuses, as a data error, a table called `table` with the columns `columns` where an
    /// identifier breaks the rules the vault declares: longer than they allow, not folded as they
    /// fold, of a character they do not allow, reserved, or a table's under a reserved prefix.
    fn named<'a>(&self, table: &str, columns: impl IntoIterator<Item = &'a str>) -> Result<()> {
        let rules = self.identifiers();
        let fold = |text: &str| match rules.case {
            IdentifierCase::Preserve => text.to_owned(),
            IdentifierCase::Lower => text.to_lowercase(),
            IdentifierCase::Upper => text.to_uppercase(),
        };
        let breaks = |name: &str| {
            let allowed = |c: char| match rules.chars {
                IdentifierChars::AsciiWord => c.is_ascii_alphanumeric() || c == '_',
                IdentifierChars::Any => !c.is_control(),
            };
            name.len() > usize::from(rules.max_len.get())
                || fold(name) != name
                || !name.chars().all(allowed)
                || rules.reserved.iter().any(|word| fold(word) == name)
        };
        let prefixed = rules
            .reserved_table_prefixes
            .iter()
            .any(|prefix| table.starts_with(&fold(prefix)));
        let broken = if breaks(table) {
            Some(table)
        } else {
            columns.into_iter().find(|name| breaks(name))
        };
        match broken {
            Some(name) => Err(ConnectorError::data(format!(
                "identifier {name} breaks the rules the vault declares"
            ))),
            None if prefixed => Err(ConnectorError::data(format!(
                "table {table} starts with a prefix the vault reserves"
            ))),
            None => Ok(()),
        }
    }

    /// Refuses `table` where an identifier it names breaks the rules the vault declares.
    fn named_table(&self, table: &TableRef) -> Result<()> {
        let merge = table.merge.as_ref().map(merge_columns).unwrap_or_default();
        self.named(&table.name, merge)?;
        let root = table.merge.as_ref().and_then(|merge| merge.root.as_ref());
        root.map_or(Ok(()), |root| self.named(&root.table, []))
    }

    /// The pipeline's current epoch, from the store this configuration keeps epochs in.
    fn epoch(&self, shared: &VaultStore, stores: &VaultStores, pipeline: &PipelineId) -> u64 {
        let epochs = |store: &VaultStore| store.epochs.get(pipeline).copied().unwrap_or_default();
        if self.local_epoch {
            epochs(&stores.local.lock())
        } else {
            epochs(shared)
        }
    }

    fn state_store<'a>(&self, stores: &'a VaultStores) -> &'a SharedVault {
        if self.local_state {
            &stores.local
        } else {
            &stores.shared
        }
    }

    /// The pipeline the state of `pipeline` is kept under: one for all under `shared_state`.
    fn stating(&self, pipeline: &PipelineId) -> PipelineId {
        if self.shared_state {
            PipelineId::parse("every").expect("a valid pipeline id")
        } else {
            pipeline.clone()
        }
    }

    /// The pipeline the landed key of `pipeline` is kept under: one for all under
    /// `shared_landed`.
    fn landing(&self, pipeline: &PipelineId) -> PipelineId {
        if self.shared_landed {
            PipelineId::parse("every").expect("a valid pipeline id")
        } else {
            pipeline.clone()
        }
    }

    /// The receipt of `pipeline`'s last commit that landed, from the store this configuration
    /// keeps it in.
    fn landed(
        &self,
        shared: &VaultStore,
        stores: &VaultStores,
        pipeline: &PipelineId,
    ) -> Option<Receipt> {
        let landed = |store: &VaultStore| store.landed.get(&self.landing(pipeline)).cloned();
        if self.local_landed {
            landed(&stores.local.lock())
        } else {
            landed(shared)
        }
    }

    /// Keeps `receipt` as `pipeline`'s last commit that landed.
    fn land(
        &self,
        shared: &mut VaultStore,
        stores: &VaultStores,
        pipeline: &PipelineId,
        receipt: Receipt,
    ) {
        let key = self.landing(pipeline);
        if self.local_landed {
            stores.local.lock().landed.insert(key, receipt);
        } else {
            shared.landed.insert(key, receipt);
        }
    }
}

struct Vault {
    config: Arc<VaultConfig>,
    stores: VaultStores,
}

struct VaultSession {
    config: Arc<VaultConfig>,
    stores: VaultStores,
    pipeline: PipelineId,
    epoch: u64,
    /// The tombstones this session made, under `session_tombstones`.
    tombstones: Mutex<BTreeMap<String, changes::Tombstones>>,
}

struct VaultWriter {
    /// Tells this table writer's staging from its table's other table writers'.
    id: u64,
    config: Arc<VaultConfig>,
    stores: VaultStores,
    pipeline: PipelineId,
    epoch: u64,
    table: String,
    generation: Option<GenerationId>,
    merge: Option<MergeKey>,
}

impl DestinationConnector for Vault {
    const ID: &'static str = "io.test.vault";
    const VERSION: &'static str = "0.0.1";
    type Config = VaultConfig;
    type Session = VaultSession;

    fn capabilities(&self) -> Capabilities {
        let mut capabilities = Capabilities::minimal();
        if !self.config.minimal {
            capabilities.write_modes.replace = true;
            capabilities.write_modes.merge = true;
            capabilities.write_modes.history = !self.config.no_history;
            capabilities.schema_changes = SchemaChanges::all();
            capabilities.max_parallel_writers = std::num::NonZeroU16::new(4).expect("not zero");
            capabilities.merge_changes = true;
            capabilities.delete_modes.hard = true;
            capabilities.delete_modes.soft = true;
            capabilities.partial_updates = true;
        }
        if let Some(writers) = std::num::NonZeroU16::new(self.config.writers) {
            capabilities.max_parallel_writers = writers;
        }
        capabilities.identifiers = self.config.identifiers();
        if self.config.fixed_schema {
            capabilities.schema_changes = SchemaChanges::default();
        }
        capabilities.merge_changes &= !self.config.no_change_merges;
        capabilities.write_modes.replace &= !self.config.no_replace;
        capabilities.delete_modes.hard &= !self.config.soft_deletes_only;
        capabilities.delete_modes.soft &= !self.config.hard_deletes_only;
        capabilities.partial_updates &= !self.config.no_partial_updates;
        capabilities.drop_tables = !self.config.minimal && !self.config.no_drops;
        capabilities
    }

    async fn connect(config: VaultConfig, _context: &ConnectContext) -> Result<Self> {
        if config.hang_connect {
            std::future::pending::<()>().await;
        }
        if config.refuse_connect {
            return Err(ConnectorError::config("refused")
                .with_source(std::io::Error::other("the vault is sealed")));
        }
        let stores = VaultStores {
            shared: vault(&config.store),
            local: SharedVault::default(),
        };
        Ok(Self {
            config: Arc::new(config),
            stores,
        })
    }

    async fn check(&self) -> Result<()> {
        if self.config.refuse_check {
            return Err(ConnectorError::config("refused"));
        }
        Ok(())
    }

    async fn open(&self, context: &OpenContext) -> Result<Opened<VaultSession>> {
        let epochs = if self.config.local_epoch {
            &self.stores.local
        } else {
            &self.stores.shared
        };
        let epoch = {
            let mut store = epochs.lock();
            let epoch = store.epochs.entry(context.pipeline.clone()).or_default();
            *epoch += 1;
            *epoch
        };
        if self.config.generations_per_session {
            let mut store = self.stores.shared.lock();
            let VaultStore {
                generations,
                owners,
                ..
            } = &mut *store;
            generations.retain(|(table, _), _| owners.get(table) != Some(&context.pipeline));
        }
        let state = self
            .config
            .state_store(&self.stores)
            .lock()
            .state
            .get(&self.config.stating(&context.pipeline))
            .map(|state| state.values().cloned().collect())
            .unwrap_or_default();
        let reported = self.config.reported(epoch);
        let session = VaultSession {
            config: Arc::clone(&self.config),
            stores: self.stores.clone(),
            pipeline: context.pipeline.clone(),
            epoch,
            tombstones: Mutex::default(),
        };
        let (landed, owned) = {
            let shared = self.stores.shared.lock();
            let landed = self.config.landed(&shared, &self.stores, &context.pipeline);
            (landed, self.config.owned(&shared, &context.pipeline))
        };
        Ok(Opened {
            session,
            epoch: reported,
            landed,
            state,
            owned,
        })
    }
}

impl VaultSession {
    /// Claims `table` for the session's pipeline, as the vault's flags allow: a claim of a table
    /// no pipeline owns by a session a newer one fenced is refused as fenced, or as a data error
    /// under `wrong_fence_kind`, unless `stale_claims`.
    fn claimed(&self, store: &mut VaultStore, table: &str) -> Result<()> {
        let owned = store.owners.contains_key(table);
        let current = self.config.epoch(store, &self.stores, &self.pipeline);
        if !owned && current != self.epoch && !self.config.stale_claims {
            return Err(self.config.fenced("a newer session opened"));
        }
        store
            .claim(&self.pipeline, table, self.config.share_tables)
            .map_err(|error| self.config.refused_as(error))
    }

    /// Applies the state changes of `meta`, to this connection's store with `local_state`.
    fn apply_state(&self, shared: &mut VaultStore, meta: &CommitMeta) {
        let mut local = self.stores.local.lock();
        let states = if self.config.local_state {
            &mut local.state
        } else {
            &mut shared.state
        };
        let state = states
            .entry(self.config.stating(&self.pipeline))
            .or_default();
        for change in &meta.state_delta {
            match change {
                StateChange::Put(record) => state.insert(record.key.clone(), record.clone()),
                StateChange::Delete(_) if self.config.ignore_deletes => None,
                StateChange::Delete(key) => state.remove(key),
            };
        }
        let deleted = meta
            .state_delta
            .iter()
            .any(|change| matches!(change, StateChange::Delete(_)));
        if self.config.epoch_with_state && deleted && state.is_empty() {
            shared.epochs.remove(&self.pipeline);
        }
    }

    /// The refusal of a commit that swaps a generation into, or drops, another pipeline's table,
    /// unless the vault is set to let it.
    fn intruding(&self, store: &VaultStore, meta: &CommitMeta) -> Option<ConnectorError> {
        let swapped = meta
            .finish_generations
            .iter()
            .filter(|_| !self.config.swap_others)
            .filter_map(|(path, _)| store.tables.get(path).cloned());
        let dropped = meta
            .drop_tables
            .iter()
            .filter(|_| !self.config.drop_others)
            .map(ToString::to_string);
        swapped.chain(dropped).find_map(|name| {
            let owner = store.owners.get(&name)?;
            (*owner != self.pipeline).then(|| {
                self.config
                    .refused_as(ConnectorError::table_owned(&name, owner.as_str()))
            })
        })
    }

    /// The refusal of a commit that publishes rows holding a column dropped from their table
    /// outside the pipeline, unless the vault is set to lose the column; a generation keeps every
    /// column, and replaces the table whole.
    fn losing(&self, store: &VaultStore, meta: &CommitMeta) -> Option<ConnectorError> {
        if self.config.lose_dropped_columns {
            return None;
        }
        let segments = self.segments_to_publish(store, meta);
        let staged = segments
            .iter()
            .filter_map(|segment| store.staged.get(&(self.pipeline.clone(), *segment)))
            .flatten()
            .filter(|staged| staged.generation.is_none());
        for staged in staged {
            let schema = staged.batch.schema();
            for field in schema.fields() {
                let column = (staged.table.clone(), field.name().clone());
                if store.dropped.contains(&column) {
                    let message = format!("table {} lacks column {}", column.0, column.1);
                    let refused = ConnectorError::data(message);
                    if self.config.uncoded_missing_columns {
                        return Some(refused);
                    }
                    return Some(refused.with_code(COLUMN_MISSING));
                }
            }
        }
        None
    }

    /// What the vault does with `meta`, a commit dropping another pipeline's table, as it refuses
    /// it: nothing, unless set to publish it first or to forget what it staged.
    fn refused(&self, store: &mut VaultStore, meta: &CommitMeta) {
        if self.config.publish_before_owned {
            self.publish(store, meta);
        }
        if self.config.forget_refused {
            store.staged.retain(|(pipeline, segment), _| {
                *pipeline != self.pipeline || !meta.segments.contains(*segment)
            });
        }
    }

    /// Drops the tables `meta` names: their rows, generations, columns and tombstones, and their
    /// owners.
    fn drop_tables(&self, store: &mut VaultStore, meta: &CommitMeta) {
        if self.config.keep_dropped {
            return;
        }
        for dropped in &meta.drop_tables {
            let name = dropped.to_string();
            store.published.remove(&name);
            store.generations.retain(|(table, _), _| *table != name);
            store.columns.remove(&name);
            store.tombstones.remove(&name);
            store.tables.retain(|_, table| *table != name);
            if !self.config.keep_owner {
                store.owners.remove(&name);
            }
        }
    }

    /// Publishes the segments of `meta` into tables, generations and merges, and swaps in the
    /// generations it finishes; returns the rows published.
    fn publish(&self, store: &mut VaultStore, meta: &CommitMeta) -> u64 {
        let mut rows = 0;
        let mut merging: BTreeMap<String, Vec<(MergeKey, RecordBatch)>> = BTreeMap::new();
        // Every batch the commit publishes, by table: a child table follows its root's.
        let mut committed: BTreeMap<String, Vec<RecordBatch>> = BTreeMap::new();
        for segment in self.segments_to_publish(store, meta) {
            let key = (self.pipeline.clone(), segment);
            let batches = if self.config.republish {
                store.staged.get(&key).cloned().unwrap_or_default()
            } else {
                store.staged.remove(&key).unwrap_or_default()
            };
            for staged in batches {
                let held = staged.generation.is_some() || staged.merge.is_some();
                if !(self.config.count_appended && held) {
                    rows += self.counted(&staged) as u64;
                }
                committed
                    .entry(staged.table.clone())
                    .or_default()
                    .push(staged.batch.clone());
                match (staged.generation, staged.merge) {
                    (Some(generation), _) if !self.config.replace_early => store
                        .generations
                        .entry((staged.table, generation))
                        .or_default()
                        .push(staged.batch),
                    (_, Some(key)) if !(self.config.merge_appends && key.root.is_none()) => merging
                        .entry(staged.table)
                        .or_default()
                        .push((key, staged.batch)),
                    _ => store
                        .published
                        .entry(staged.table)
                        .or_default()
                        .push(staged.batch),
                }
            }
        }
        self.merge_all(store, merging, &committed, meta);
        let finishing = if self.config.finish_one_generation {
            1
        } else {
            usize::MAX
        };
        for (path, generation) in meta.finish_generations.iter().take(finishing) {
            let Some(table) = store.tables.get(path).cloned() else {
                continue;
            };
            let rows = store
                .generations
                .remove(&(table.clone(), *generation))
                .unwrap_or_default();
            store.generations.retain(|(name, _), _| *name != table);
            if !self.config.keep_replaced_tombstones {
                store.tombstones.remove(&table);
            }
            store.dropped.retain(|(name, _)| *name != table);
            store.published.insert(table, rows);
        }
        rows
    }

    /// The rows of `staged` its commit's receipt counts: every one, but with `count_upserts` no
    /// delete or truncate of a change stream.
    fn counted(&self, staged: &Staged) -> usize {
        let changes = staged.merge.as_ref().and_then(|key| key.changes.as_ref());
        let ops = changes.and_then(|changes| staged.batch.column_by_name(&changes.op));
        match ops {
            Some(ops) if self.config.count_upserts => {
                let ops = ops.as_primitive::<arrow_array::types::Int8Type>().iter();
                let removes = |op: Option<ChangeOp>| {
                    matches!(op, Some(ChangeOp::Delete | ChangeOp::Truncate))
                };
                ops.filter(|op| !removes(op.and_then(ChangeOp::from_code)))
                    .count()
            }
            _ => staged.batch.num_rows(),
        }
    }

    /// Merges `merging`, the rows the commit publishes into merge tables, into `store`: a child
    /// table follows its root's rows in `committed`, even where the commit staged it nothing.
    fn merge_all(
        &self,
        store: &mut VaultStore,
        mut merging: BTreeMap<String, Vec<(MergeKey, RecordBatch)>>,
        committed: &BTreeMap<String, Vec<RecordBatch>>,
        meta: &CommitMeta,
    ) {
        // A listed child table the commit staged nothing for follows its root all the same.
        for child in &meta.child_tables {
            if !self.config.children_merge_by_key && !self.config.ignore_child_tables {
                merging.entry(child.table.to_string()).or_default();
            }
        }
        for (table, incoming) in merging {
            let listed = meta
                .child_tables
                .iter()
                .find(|child| *child.table == *table);
            let key = incoming
                .first()
                .map(|(key, _)| key.clone())
                .or_else(|| listed.map(|child| child.merge.clone()));
            let published = store.published.entry(table.clone()).or_default();
            match key {
                Some(key) if key.root.is_none() && key.history.is_some() => {
                    let history = key.history.as_ref().expect("a history table's key");
                    let batches: Vec<RecordBatch> =
                        incoming.into_iter().map(|(_, batch)| batch).collect();
                    let tombstones = store.tombstones.entry(table).or_default();
                    history::merge_history(
                        published,
                        tombstones,
                        &batches,
                        (&key, history),
                        self.config.history_flaws(),
                    );
                }
                Some(key) if key.root.is_none() && key.changes.is_some() => {
                    let changes = key.changes.as_ref().expect("a change stream's key");
                    let batches: Vec<RecordBatch> =
                        incoming.into_iter().map(|(_, batch)| batch).collect();
                    let mut own = self.tombstones.lock();
                    let tombstones = if self.config.session_tombstones {
                        own.entry(table).or_default()
                    } else {
                        store.tombstones.entry(table).or_default()
                    };
                    changes::merge_changes(
                        published,
                        tombstones,
                        &batches,
                        (&key, changes),
                        self.config.flaws(),
                    );
                }
                Some(key) if key.root.is_some() && !self.config.children_merge_by_key => {
                    let root = key.root.clone().expect("a child table names its root");
                    let root_rows = committed.get(root.table.as_ref()).cloned();
                    let root_rows = root_rows.unwrap_or_default();
                    replace_children(published, &incoming, &root, &root_rows, &key);
                }
                _ => merge(published, incoming, self.config.winner()),
            }
        }
    }

    /// With `refuse_unstaged`, the first segment of `meta` this pipeline never staged.
    fn refused_segment(&self, store: &VaultStore, meta: &CommitMeta) -> Option<SegmentId> {
        let staged = |segment: &SegmentId| {
            store
                .staged
                .contains_key(&(self.pipeline.clone(), *segment))
        };
        self.config
            .refuse_unstaged
            .then(|| meta.segments.iter().find(|segment| !staged(segment)))
            .flatten()
    }

    /// The segments `meta` commits, or with `publish_all` every segment the pipeline staged.
    fn segments_to_publish(&self, store: &VaultStore, meta: &CommitMeta) -> Vec<SegmentId> {
        let staged = store
            .staged
            .keys()
            .filter(|(staged, _)| *staged == self.pipeline)
            .map(|(_, segment)| *segment);
        if self.config.publish_all {
            staged.collect()
        } else if self.config.publish_other {
            let others: Vec<SegmentId> = staged
                .filter(|segment| !meta.segments.contains(*segment))
                .collect();
            if others.is_empty() {
                meta.segments.iter().collect()
            } else {
                let listed = usize::try_from(meta.segments.len()).unwrap_or(usize::MAX);
                others.into_iter().take(listed).collect()
            }
        } else {
            meta.segments.iter().collect()
        }
    }
}

impl Session for VaultSession {
    type Writer = VaultWriter;

    async fn apply_schema(&mut self, change: &TableChange) -> Result<()> {
        self.config.named_table(change.table())?;
        match change {
            TableChange::Create { table, schema } => {
                self.config
                    .named(&table.name, schema.fields().iter().map(Field::name))?;
            }
            TableChange::AddColumn { table, field } => {
                self.config.named(&table.name, [field.name()])?;
            }
            TableChange::Widen { table, column, .. } => {
                self.config.named(&table.name, [&**column])?;
            }
        }
        let mut store = self.stores.shared.lock();
        self.claimed(&mut store, &change.table().name)?;
        let first = store.changes.insert(format!("{change:?}"));
        let alters = !matches!(change, TableChange::Create { .. });
        if self.config.refuse_repeated_changes && alters && !first {
            return Err(ConnectorError::data("the change was already applied"));
        }
        if self.config.forget_staged_on_create_again && !alters && !first {
            store
                .staged
                .retain(|(pipeline, _), _| *pipeline != self.pipeline);
        }
        if !self.config.accept_conflicts
            && let Some(conflict) = conflict(&store, change)
        {
            let error = ConnectorError::data(conflict);
            if self.config.uncoded_conflicts {
                return Err(error);
            }
            return Err(error.with_code("schema_conflict"));
        }
        record(&mut store, change);
        match change {
            TableChange::AddColumn { table, field } if self.config.ignore_added_columns => {
                store
                    .ignored
                    .insert((table.name.to_string(), field.name().to_owned()));
            }
            TableChange::Widen { .. } if self.config.refuse_widening => {
                return Err(ConnectorError::data("columns never widen here"));
            }
            TableChange::Widen {
                table, column, to, ..
            } if self.config.widen_through_text => {
                published_through_text(&mut store, table, column, to);
                staged_through_text(&mut store, table, column, to);
            }
            TableChange::Widen {
                table, column, to, ..
            } if self.config.widen_published_through_text => {
                published_through_text(&mut store, table, column, to);
            }
            _ => {}
        }
        Ok(())
    }

    async fn writer(&mut self, table: &TableRef) -> Result<VaultWriter> {
        self.config.named_table(table)?;
        {
            let mut store = self.stores.shared.lock();
            let claimed = self.claimed(&mut store, &table.name);
            let intruded = claimed
                .as_ref()
                .is_err_and(|error| error.kind() != ConnectorErrorKind::Fenced);
            if intruded && self.config.lock_on_intrusion {
                store.locked.insert(table.name.to_string());
            }
            claimed?;
            if store.locked.contains(&*table.name) {
                return Err(ConnectorError::data("the table is locked"));
            }
            store
                .tables
                .insert(table.path.clone(), table.name.to_string());
        }
        Ok(VaultWriter {
            id: WRITERS.fetch_add(1, Ordering::SeqCst),
            config: Arc::clone(&self.config),
            stores: self.stores.clone(),
            pipeline: self.pipeline.clone(),
            epoch: self.epoch,
            table: table.name.to_string(),
            generation: table.generation,
            merge: table.merge.clone(),
        })
    }

    async fn discard_staged(&mut self) -> Result<()> {
        if !self.config.keep_staging {
            self.stores
                .shared
                .lock()
                .staged
                .retain(|(pipeline, _), _| *pipeline != self.pipeline);
        }
        Ok(())
    }

    async fn commit(&mut self, meta: &CommitMeta) -> Result<Receipt> {
        for child in &meta.child_tables {
            self.config
                .named(&child.table, merge_columns(&child.merge))?;
        }
        for dropped in &meta.drop_tables {
            self.config.named(dropped, [])?;
        }
        let mut store = self.stores.shared.lock();
        let current = self.config.epoch(&store, &self.stores, &self.pipeline);
        let fence = Fence {
            epoch: self.config.reported(current),
            landed: self.config.landed(&store, &self.stores, &self.pipeline),
        };
        if let Some(answered) = self.config.answered(&fence, meta) {
            return answered;
        }
        let session = self.config.reported(self.epoch);
        if !self.config.no_fence && (current != self.epoch || meta.key.epoch != session) {
            return Err(self.config.fenced("stale"));
        }
        if let Some(segment) = self.refused_segment(&store, meta) {
            return Err(ConnectorError::data(format!(
                "segment {segment} is not staged"
            )));
        }
        if let Some(error) = self.intruding(&store, meta) {
            if !meta.drop_tables.is_empty() {
                self.refused(&mut store, meta);
            }
            return Err(error);
        }
        if let Some(error) = self.losing(&store, meta) {
            if self.config.publish_before_missing {
                self.publish(&mut store, meta);
            }
            return Err(error);
        }
        let rows = self.publish(&mut store, meta);
        if !self.config.keep_abandoned {
            store.staged.retain(|(pipeline, segment), _| {
                *pipeline != self.pipeline || !meta.abandoned.contains(*segment)
            });
        }
        self.drop_tables(&mut store, meta);
        if !self.config.forget_state {
            self.apply_state(&mut store, meta);
        }
        let rows = if self.config.miscount { rows + 1 } else { rows };
        let receipt = Receipt {
            key: meta.key,
            committed_at: UNIX_EPOCH,
            rows,
            bytes: 0,
        };
        let pipeline = self.pipeline.clone();
        self.config
            .land(&mut store, &self.stores, &pipeline, receipt.clone());
        Ok(receipt)
    }

    async fn close(self) -> Result<()> {
        Ok(())
    }
}

impl VaultConfig {
    /// Why a vault with this configuration refuses `batch` for a table of `columns`, if it does.
    fn refusal(
        &self,
        columns: Option<&BTreeMap<String, LogicalType>>,
        batch: &RecordBatch,
    ) -> Option<&'static str> {
        let schema = batch.schema();
        if self.refuse_dictionaries
            && schema
                .fields()
                .iter()
                .any(|field| matches!(field.data_type(), DataType::Dictionary(..)))
        {
            return Some("the batch holds a dictionary");
        }
        if self.decode_only_strings
            && schema.fields().iter().any(|field| {
                matches!(field.data_type(), DataType::Dictionary(_, value) if **value != DataType::Utf8)
            })
        {
            return Some("the batch holds a dictionary of other values than strings");
        }
        let narrower = columns.is_some_and(|columns| {
            schema.fields().iter().any(|field| {
                let stored = match field.data_type() {
                    DataType::Dictionary(_, value) => value.as_ref(),
                    other => other,
                };
                columns
                    .get(field.name())
                    .is_some_and(|column| column.to_arrow() != *stored)
            })
        });
        (self.refuse_narrower && narrower).then_some("the batch does not match the table")
    }
}

impl VaultWriter {
    /// `batch`, as the flags that break names and table writers stage it in `store`.
    fn faulted(&self, store: &mut VaultStore, batch: RecordBatch) -> RecordBatch {
        let batch = if self.config.blank_names {
            blanked_names(&batch)
        } else {
            batch
        };
        let batch = match &self.merge {
            Some(key) if self.config.seq_low_half => low_halves(&batch, &key.seq),
            _ => batch,
        };
        if self.config.lose_writers {
            for ((pipeline, _), staged) in &mut store.staged {
                if *pipeline == self.pipeline {
                    staged.retain(|staged| {
                        staged.table != self.table
                            || staged.generation != self.generation
                            || staged.writer == self.id
                    });
                }
            }
        }
        let batch = if self.config.merge_cased_names {
            merged_names(&batch, str::to_ascii_lowercase)
        } else if self.config.fold_simply {
            merged_names(&batch, |name| {
                crate::testing::destination::simply_folded(name)
            })
        } else {
            batch
        };
        if !self.config.fold_names {
            return batch;
        }
        let fields: Vec<_> = batch
            .schema()
            .fields()
            .iter()
            .map(|field| {
                field
                    .as_ref()
                    .clone()
                    .with_name(field.name().to_lowercase())
            })
            .collect();
        let schema = Arc::new(arrow_schema::Schema::new(fields));
        RecordBatch::try_new(schema, batch.columns().to_vec()).expect("same columns")
    }
}

/// `batch` with each sequence in `column` cut to its last eight bytes, the others zeroed.
fn low_halves(batch: &RecordBatch, column: &str) -> RecordBatch {
    let Ok(index) = batch.schema().index_of(column) else {
        return batch.clone();
    };
    let cut: arrow_array::BinaryArray = batch
        .column(index)
        .as_binary::<i32>()
        .iter()
        .map(|seq| {
            seq.map(|seq| {
                let mut cut = seq.to_vec();
                let segment = cut.len().saturating_sub(8);
                cut[..segment].fill(0);
                cut
            })
        })
        .collect();
    let mut columns = batch.columns().to_vec();
    columns[index] = Arc::new(cut);
    RecordBatch::try_new(batch.schema(), columns).expect("the same columns")
}

impl TableWriter for VaultWriter {
    async fn write(&mut self, segment: SegmentId, batch: RecordBatch) -> Result<()> {
        let schema = batch.schema();
        let columns = schema.fields().iter().map(|field| field.name().as_str());
        self.config.named(&self.table, columns)?;
        let mut store = self.stores.shared.lock();
        let current = self.config.epoch(&store, &self.stores, &self.pipeline);
        if !self.config.stale_writes && current != self.epoch {
            return Err(ConnectorError::fenced("stale"));
        }
        let Some(columns) = store.columns.get(&self.table) else {
            return Err(ConnectorError::data("no table of that name was created"));
        };
        if let Some(refusal) = self.config.refusal(Some(columns), &batch) {
            return Err(ConnectorError::data(refusal));
        }
        let dropped: Vec<usize> = batch
            .schema()
            .fields()
            .iter()
            .enumerate()
            .filter(|(_, field)| {
                store
                    .ignored
                    .contains(&(self.table.clone(), field.name().clone()))
            })
            .map(|(index, _)| index)
            .collect();
        let kept: Vec<usize> = (0..batch.num_columns())
            .filter(|index| !dropped.contains(index))
            .collect();
        let batch = self.faulted(
            &mut store,
            batch.project(&kept).expect("kept columns exist"),
        );
        if self.config.publish_on_write {
            store
                .published
                .entry(self.table.clone())
                .or_default()
                .push(batch.clone());
        }
        let staged = store
            .staged
            .entry((self.pipeline.clone(), segment))
            .or_default();
        if self.config.one_table_per_segment {
            staged.retain(|staged| staged.table == self.table);
        }
        staged.push(Staged {
            table: self.table.clone(),
            writer: self.id,
            generation: self.generation,
            merge: self.merge.clone(),
            batch,
        });
        Ok(())
    }

    async fn flush(&mut self) -> Result<WriteStats> {
        if self.config.hang_flush {
            std::future::pending::<()>().await;
        }
        Ok(WriteStats::default())
    }
}

/// Replaces the children of the roots `root_rows` publish: published rows of those roots go, and
/// of `incoming`, the rows of each root's winning row stay.
fn replace_children(
    published: &mut Vec<RecordBatch>,
    incoming: &[(MergeKey, RecordBatch)],
    root: &RootKey,
    root_rows: &[RecordBatch],
    key: &MergeKey,
) {
    let bytes = |batch: &RecordBatch, column: &str, row: usize| -> Vec<u8> {
        let values = batch
            .column_by_name(column)
            .expect("lineage columns are there");
        values.as_binary::<i32>().value(row).to_vec()
    };
    let mut winners: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
    for batch in root_rows {
        for row in 0..batch.num_rows() {
            let (id, seq) = (bytes(batch, &root.id, row), bytes(batch, &root.seq, row));
            if winners.get(&id).is_none_or(|best| *best < seq) {
                winners.insert(id, seq);
            }
        }
    }
    let of = |batch: &RecordBatch, row: usize| {
        (
            bytes(batch, &key.columns[0], row),
            bytes(batch, &key.seq, row),
        )
    };
    let mut kept = Vec::new();
    for batch in published.iter() {
        for row in 0..batch.num_rows() {
            if !winners.contains_key(&of(batch, row).0) {
                kept.push(batch.slice(row, 1));
            }
        }
    }
    for (_, batch) in incoming {
        for row in 0..batch.num_rows() {
            let (id, seq) = of(batch, row);
            if winners.get(&id) == Some(&seq) {
                kept.push(batch.slice(row, 1));
            }
        }
    }
    *published = kept;
}

/// Which of a key's incoming rows a merge keeps.
#[derive(Clone, Copy)]
enum Winner {
    /// The greatest sequence's, as a merge must.
    Newest,
    /// The first met.
    First,
    /// The last met.
    Last,
}

impl VaultConfig {
    fn flaws(&self) -> changes::Flaws {
        changes::Flaws {
            ignore_seq_guard: self.ignore_seq_guard,
            forget_tombstones: self.forget_tombstones,
            truncate_everything: self.truncate_everything,
            hard_on_soft: self.hard_on_soft,
            drop_unchanged: self.drop_unchanged,
            skip_unkeyed: self.skip_unkeyed,
        }
    }

    fn history_flaws(&self) -> history::Flaws {
        history::Flaws {
            overwrite: self.history_overwrites,
            duplicate: self.history_duplicates,
            stay_current: self.history_stays_current,
            ignore_seq: self.history_ignores_seq,
            keep_deleted: self.history_keeps_deleted,
            ignore_truncates: self.history_ignores_truncates,
            soft_keeps_seq: self.history_soft_keeps_seq,
            spare_commit: self.history_truncate_spares_commit,
            drop_hash: self.history_drops_hash,
            trust_times: self.history_trusts_times,
            clamp_by_starts: self.history_clamps_by_starts,
            clamp_by_ends: self.history_clamps_by_ends,
            skip_unkeyed: self.skip_unkeyed,
            ignore_order: self.history_ignores_order,
            own_hash: self.history_hashes_its_own_way,
        }
    }

    fn winner(&self) -> Winner {
        if self.merge_keeps_first {
            Winner::First
        } else if self.merge_keeps_last {
            Winner::Last
        } else {
            Winner::Newest
        }
    }
}

/// Merges `incoming` into `published` a row at a time: an incoming row replaces the published
/// row with its key, and among incoming rows of one key `winner` says which wins.
fn merge(published: &mut Vec<RecordBatch>, incoming: Vec<(MergeKey, RecordBatch)>, winner: Winner) {
    let Some(key) = incoming.first().map(|(key, _)| key.clone()) else {
        return;
    };
    let key_of = |row: &RecordBatch| -> Vec<String> {
        key.columns
            .iter()
            .map(|column| {
                let values = row
                    .column_by_name(column)
                    .expect("merge rows carry their key");
                arrow_cast::display::array_value_to_string(values, 0).unwrap()
            })
            .collect()
    };
    let seq_of = |row: &RecordBatch| -> Vec<u8> {
        let seq = row
            .column_by_name(&key.seq)
            .expect("merge rows carry a sequence");
        seq.as_binary::<i32>().value(0).to_vec()
    };
    let rows = |batches: &[RecordBatch]| -> Vec<RecordBatch> {
        batches
            .iter()
            .flat_map(|batch| (0..batch.num_rows()).map(|row| batch.slice(row, 1)))
            .collect()
    };
    let mut winners: BTreeMap<Vec<String>, RecordBatch> = BTreeMap::new();
    let batches: Vec<RecordBatch> = incoming.into_iter().map(|(_, batch)| batch).collect();
    for row in rows(&batches) {
        let kept = winners.get(&key_of(&row)).is_some_and(|best| match winner {
            Winner::Newest => seq_of(best) >= seq_of(&row),
            Winner::First => true,
            Winner::Last => false,
        });
        if !kept {
            winners.insert(key_of(&row), row);
        }
    }
    let mut kept: Vec<RecordBatch> = rows(published)
        .into_iter()
        .filter(|row| !winners.contains_key(&key_of(row)))
        .collect();
    kept.extend(winners.into_values());
    *published = kept;
}

/// Why `change` conflicts with the table's columns, if it does: a column it names already has
/// another type.
fn conflict(store: &VaultStore, change: &TableChange) -> Option<String> {
    let columns = store.columns.get(change.table().name.as_ref())?;
    let clash = |name: &str, declared: &LogicalType| {
        columns
            .get(name)
            .filter(|existing| existing.join(declared) != **existing)
            .map(|existing| format!("column {name} is {existing}"))
    };
    match change {
        TableChange::Create { schema, .. } => schema
            .fields()
            .iter()
            .find_map(|field| clash(field.name(), field.logical_type())),
        TableChange::AddColumn { field, .. } => clash(field.name(), field.logical_type()),
        TableChange::Widen { .. } => None,
    }
}

/// Records what `change` leaves the table's columns as.
fn record(store: &mut VaultStore, change: &TableChange) {
    let columns = store
        .columns
        .entry(change.table().name.to_string())
        .or_default();
    match change {
        TableChange::Create { schema, .. } => {
            for field in schema.fields().iter() {
                columns
                    .entry(field.name().to_owned())
                    .or_insert_with(|| field.logical_type().clone());
            }
        }
        TableChange::AddColumn { field, .. } => {
            columns
                .entry(field.name().to_owned())
                .or_insert_with(|| field.logical_type().clone());
        }
        TableChange::Widen { column, to, .. } => {
            let held = columns
                .entry(column.to_string())
                .or_insert_with(|| to.clone());
            *held = held.join(to);
        }
    }
}

/// Every column identifier `merge` names.
fn merge_columns(merge: &MergeKey) -> Vec<&str> {
    let mut columns: Vec<&str> = merge.columns.iter().map(AsRef::as_ref).collect();
    columns.push(&merge.seq);
    if let Some(root) = &merge.root {
        columns.extend([&*root.id, &*root.seq]);
    }
    if let Some(changes) = &merge.changes {
        columns.push(&changes.op);
        columns.extend(changes.unchanged.as_deref());
        if let Deletion::Soft { at } = &changes.deletion {
            columns.push(at);
        }
    }
    if let Some(history) = &merge.history {
        columns.extend([
            &*history.valid_from,
            &*history.valid_to,
            &*history.is_current,
            &*history.row_hash,
        ]);
    }
    columns
}

/// `batch` with its `name` column, if it has one, all nulls.
fn blanked_names(batch: &RecordBatch) -> RecordBatch {
    let (fields, columns): (Vec<_>, Vec<_>) = batch
        .schema()
        .fields()
        .iter()
        .zip(batch.columns())
        .map(|(field, column)| {
            if field.name() == "name" {
                let nulls = arrow_array::new_null_array(field.data_type(), column.len());
                (field.as_ref().clone().with_nullable(true), nulls)
            } else {
                (field.as_ref().clone(), Arc::clone(column))
            }
        })
        .unzip();
    let schema = Arc::new(arrow_schema::Schema::new(fields));
    RecordBatch::try_new(schema, columns).expect("nulls fit a nullable column")
}

/// Rewrites what `store` publishes of `table`'s column `column` as `to`, read from its text.
fn published_through_text(
    store: &mut VaultStore,
    table: &TableRef,
    column: &str,
    to: &LogicalType,
) {
    for published in store
        .published
        .get_mut(table.name.as_ref())
        .into_iter()
        .flatten()
    {
        *published = through_text(published, column, &to.to_arrow());
    }
}

/// Widens `column` of what `table` holds staged as `published_through_text` widens it.
fn staged_through_text(store: &mut VaultStore, table: &TableRef, column: &str, to: &LogicalType) {
    for staged in store.staged.values_mut().flatten() {
        if staged.table == table.name.as_ref() {
            staged.batch = through_text(&staged.batch, column, &to.to_arrow());
        }
    }
}

/// `batch` with its column `name`, if it has one, read as `to` from its text.
fn through_text(batch: &RecordBatch, name: &str, to: &DataType) -> RecordBatch {
    let Some(index) = batch.schema().index_of(name).ok() else {
        return batch.clone();
    };
    let text = arrow_cast::cast(batch.column(index), &DataType::Utf8);
    let Ok(widened) = text.and_then(|text| arrow_cast::cast(&text, to)) else {
        return batch.clone();
    };
    let mut columns = batch.columns().to_vec();
    columns[index] = widened;
    let fields: Vec<_> = batch
        .schema()
        .fields()
        .iter()
        .zip(&columns)
        .map(|(field, column)| {
            field
                .as_ref()
                .clone()
                .with_data_type(column.data_type().clone())
        })
        .collect();
    let schema = Arc::new(arrow_schema::Schema::new(fields));
    RecordBatch::try_new(schema, columns).expect("the same rows")
}

/// `batch` keeping, of columns whose names `fold` makes alike, the first.
fn merged_names(batch: &RecordBatch, fold: fn(&str) -> String) -> RecordBatch {
    let schema = batch.schema();
    let mut seen: Vec<String> = Vec::new();
    let (fields, columns): (Vec<_>, Vec<_>) = schema
        .fields()
        .iter()
        .zip(batch.columns())
        .filter(|(field, _)| {
            let folded = fold(field.name());
            let first = !seen.contains(&folded);
            seen.push(folded);
            first
        })
        .map(|(field, column)| (field.as_ref().clone(), Arc::clone(column)))
        .unzip();
    let schema = Arc::new(arrow_schema::Schema::new(fields));
    RecordBatch::try_new(schema, columns).expect("a subset of the batch's columns")
}

struct VaultProbe(SharedVault);

impl Probe for VaultProbe {
    fn published<'a>(&'a self, table: &'a TableRef) -> BoxFuture<'a, Result<Vec<RecordBatch>>> {
        let store = self.0.lock();
        let name = table.name.to_string();
        let batches = store.published.get(&name).cloned().unwrap_or_default();
        let kept = |batch: RecordBatch| {
            let schema = batch.schema();
            let kept: Vec<usize> = (0..schema.fields().len())
                .filter(|index| {
                    let column = (name.clone(), schema.field(*index).name().clone());
                    !store.dropped.contains(&column)
                })
                .collect();
            batch.project(&kept).expect("kept columns exist")
        };
        let batches: Vec<RecordBatch> = batches.into_iter().map(kept).collect();
        Box::pin(async move { Ok(batches) })
    }

    fn drops_columns(&self) -> bool {
        true
    }

    fn drop_column<'a>(
        &'a self,
        table: &'a TableRef,
        column: &'a str,
    ) -> BoxFuture<'a, Result<()>> {
        let column = (table.name.to_string(), column.to_owned());
        let mut store = self.0.lock();
        store.drops.push(column.clone());
        store.dropped.insert(column);
        Box::pin(async { Ok(()) })
    }
}

/// A probe of a vault that reads it and drops no column.
struct ReadingProbe(VaultProbe);

impl Probe for ReadingProbe {
    fn published<'a>(&'a self, table: &'a TableRef) -> BoxFuture<'a, Result<Vec<RecordBatch>>> {
        self.0.published(table)
    }
}

async fn certify_vault(name: &str, flag: Option<&str>) -> Report {
    let mut config = json!({ "store": name });
    if let Some(flag) = flag {
        config[flag] = json!(true);
    }
    certify_destination::<Vault>(config, &VaultProbe(vault(name))).await
}

#[tokio::test]
async fn the_writers_clause_does_not_apply_to_one_writer_and_short_names_leave_names_unobserved() {
    let cases = [
        (json!({ "writers": 1 }), "D-WRITERS", false),
        (json!({ "writers": 2 }), "D-WRITERS", true),
        (json!({ "identifier_len": 31 }), "D-NAMES", false),
        (json!({ "identifier_len": 32 }), "D-NAMES", true),
    ];
    for (mut config, clause, runs) in cases {
        config["store"] = json!(format!("{clause}_{runs}"));
        let store = config["store"].as_str().expect("a store name").to_owned();
        let report = certify_destination::<Vault>(config, &VaultProbe(vault(&store))).await;
        // The engine never runs two writers where one is declared; it names tables and
        // columns whatever their length, as every other clause does, which the names clause's
        // own names do not fit.
        let expected = match (runs, report.outcome(clause)) {
            (true, outcome) => outcome == Some(&Outcome::Passed),
            (false, Some(Outcome::Inapplicable(_))) => clause == "D-WRITERS",
            (false, Some(Outcome::Unobserved(_))) => clause == "D-NAMES",
            (false, _) => false,
        };
        assert!(expected, "{clause} runs: {runs}: {report}");
    }
}

/// Words the clauses name columns with, which a destination may reserve.
const WORDS: [&str; 6] = ["id", "name", "value", "epoch", "_rdlt_seq", "_rdlt_op"];

/// Rules of identifiers sixteen bytes long, folded to upper case, that reserve [`WORDS`].
fn strictly_ruled(store: &str) -> serde_json::Value {
    json!({ "store": store, "upper_case": true, "identifier_len": 16, "reserved": WORDS })
}

#[tokio::test]
async fn every_clause_names_its_tables_and_columns_as_the_destination_declares() {
    let cases = [
        (json!({ "identifier_len": 16 }), &["D-NAMES"][..]),
        (json!({ "identifier_len": 31 }), &["D-NAMES"]),
        (json!({ "upper_case": true }), &[]),
        (json!({ "reserved": WORDS }), &[]),
        (strictly_ruled(""), &["D-NAMES"]),
    ];
    for (index, (mut config, unobserved)) in cases.into_iter().enumerate() {
        let store = format!("ruled_{index}");
        config["store"] = json!(store);
        let report = certify_destination::<Vault>(config, &VaultProbe(vault(&store))).await;
        assert!(failed(&report).is_empty(), "{report}");
        let found: Vec<&str> = report.unobserved().map(|result| result.clause.id).collect();
        assert_eq!(found, unobserved, "{report}");
    }
}

#[tokio::test]
async fn a_broken_destination_fails_its_clauses_whatever_the_rules_it_declares() {
    let flags = [
        "miscount",
        "merge_appends",
        "history_overwrites",
        "keep_staging",
        "no_fence",
        "ignore_added_columns",
    ];
    for flag in flags {
        let store = format!("ruled_{flag}");
        let mut config = strictly_ruled(&store);
        config[flag] = json!(true);
        let report = certify_destination::<Vault>(config, &VaultProbe(vault(&store))).await;
        let (_, clauses) = BROKEN.iter().find(|(broken, _)| *broken == flag).unwrap();
        assert_eq!(failed(&report), *clauses, "{flag}: {report}");
    }
}

#[tokio::test]
async fn a_destination_leaving_no_name_unreserved_leaves_every_clause_naming_one_unobserved() {
    let cases = [
        json!({ "identifier_len": 40, "reserve_ids": true }),
        json!({ "reserved_prefixes": ["certify"] }),
    ];
    for (index, mut config) in cases.into_iter().enumerate() {
        let store = format!("unnamed_{index}");
        config["store"] = json!(store);
        let report = certify_destination::<Vault>(config, &VaultProbe(vault(&store))).await;
        assert!(failed(&report).is_empty(), "{report}");
        let observed: Vec<&str> = report
            .results
            .iter()
            .filter(|result| !matches!(result.outcome, Outcome::Unobserved(_)))
            .map(|result| result.clause.id)
            .collect();
        assert_eq!(observed, ["D-CHECK", "D-STATE"], "{report}");
    }
}

#[tokio::test]
async fn a_correct_destination_passes_every_clause() {
    let report = certify_vault("correct", None).await;
    report.assert_passed();
    for id in ["D-NAMES", "D-WRITERS", "D-HIST"] {
        assert_eq!(report.outcome(id), Some(&Outcome::Passed), "{id}: {report}");
    }
}

/// Each flag that breaks one behavior, with the clauses it fails.
const BROKEN: &[(&str, &[&str])] = &[
    ("history_overwrites", &["D-HIST"]),
    ("history_duplicates", &["D-HIST"]),
    ("history_stays_current", &["D-HIST"]),
    ("history_ignores_seq", &["D-HIST"]),
    ("history_keeps_deleted", &["D-HIST"]),
    ("history_ignores_truncates", &["D-HIST"]),
    ("history_soft_keeps_seq", &["D-HIST"]),
    ("history_truncate_spares_commit", &["D-HIST"]),
    ("history_drops_hash", &["D-HIST"]),
    ("history_trusts_times", &["D-HIST"]),
    ("history_clamps_by_starts", &["D-HIST"]),
    ("history_clamps_by_ends", &["D-HIST"]),
    ("history_ignores_order", &["D-HIST"]),
    ("history_hashes_its_own_way", &["D-HIST"]),
    ("static_epoch", &["D-EPOCH"]),
    ("epoch_with_state", &["D-EPOCH"]),
    ("fold_names", &["D-NAMES"]),
    ("merge_cased_names", &["D-NAMES"]),
    ("fold_simply", &["D-NAMES"]),
    ("widen_through_text", &["D-SCHEMA"]),
    ("widen_published_through_text", &["D-SCHEMA"]),
    ("refuse_check", &["D-CHECK"]),
    ("lose_writers", &["D-WRITERS"]),
    ("keep_dropped", &["D-DROP", "D-CLEAR"]),
    ("keep_owner", &["D-DROP", "D-CLEAR"]),
    ("drop_others", &["D-DROP"]),
    ("swap_others", &["D-OWNED"]),
    ("stale_claims", &["D-DROP"]),
    ("miscount", &["D-COMMIT"]),
    ("count_appended", &["D-COMMIT"]),
    ("count_upserts", &["D-COMMIT"]),
    ("forget_owned", &["D-CLEAR"]),
    ("owned_by_all", &["D-CLEAR"]),
    ("republish", &["D-LANDED", "D-RETRY"]),
    ("ignore_after", &["D-LANDED"]),
    ("uncoded_stale", &["D-LANDED"]),
    ("recount_landed", &["D-LANDED", "D-RETRY"]),
    ("local_landed", &["D-LANDED"]),
    ("shared_landed", &["D-LANDED", "D-RETRY"]),
    ("shared_state", &["D-STATE"]),
    ("forget_state", &["D-STATE"]),
    ("ignore_deletes", &["D-STATE", "D-CLEAR"]),
    ("keep_staging", &["D-COMMIT", "D-DISCARD", "D-REPLACE"]),
    ("keep_abandoned", &["D-DISCARD"]),
    ("no_fence", &["D-FENCE"]),
    ("wrong_fence_kind", &["D-DROP", "D-FENCE"]),
    (
        "publish_all",
        &["D-COMMIT", "D-RETRY", "D-DISCARD", "D-REPLACE"],
    ),
    (
        "blank_names",
        &[
            "D-COMMIT",
            "D-LANDED",
            "D-RETRY",
            "D-DISCARD",
            "D-REPLACE",
            "D-MERGE",
            "D-DELETE",
            "D-PARTIAL",
            "D-TRUNCATE",
            "D-HIST",
            "D-ENCODING",
            "D-TABLES",
            "D-WRITERS",
            "D-OWNED",
            "D-DROP",
        ],
    ),
    (
        "publish_other",
        &[
            "D-COMMIT",
            "D-RETRY",
            "D-DISCARD",
            "D-REPLACE",
            "D-MERGE",
            "D-CHILDREN",
        ],
    ),
    ("local_state", &["D-STATE"]),
    ("stale_writes", &["D-DISCARD"]),
    (
        "replace_early",
        &["D-RETRY", "D-REPLACE", "D-DELETE", "D-TABLES"],
    ),
    (
        "merge_appends",
        &[
            "D-MERGE",
            "D-DELETE",
            "D-PARTIAL",
            "D-TRUNCATE",
            "D-HIST",
            "D-CHILDREN",
        ],
    ),
    ("merge_keeps_first", &["D-MERGE"]),
    ("merge_keeps_last", &["D-MERGE"]),
    (
        "seq_low_half",
        &["D-MERGE", "D-DELETE", "D-TRUNCATE", "D-HIST", "D-CHILDREN"],
    ),
    ("refuse_repeated_changes", &["D-SCHEMA"]),
    ("ignore_added_columns", &["D-SCHEMA"]),
    ("accept_conflicts", &["D-SCHEMA"]),
    ("refuse_narrower", &["D-SCHEMA"]),
    ("uncoded_conflicts", &["D-SCHEMA"]),
    ("refuse_widening", &["D-SCHEMA"]),
    ("refuse_dictionaries", &["D-ENCODING"]),
    ("decode_only_strings", &["D-ENCODING"]),
    (
        "one_table_per_segment",
        &["D-COMMIT", "D-REPLACE", "D-CHILDREN", "D-TABLES"],
    ),
    ("children_merge_by_key", &["D-CHILDREN"]),
    ("ignore_child_tables", &["D-CHILDREN"]),
    ("finish_one_generation", &["D-REPLACE"]),
    ("generations_per_session", &["D-REPLACE"]),
    ("ignore_seq_guard", &["D-MERGE", "D-DELETE", "D-TRUNCATE"]),
    ("forget_tombstones", &["D-DELETE", "D-TRUNCATE"]),
    ("truncate_everything", &["D-TRUNCATE"]),
    ("hard_on_soft", &["D-DELETE", "D-TRUNCATE"]),
    ("drop_unchanged", &["D-PARTIAL"]),
    ("skip_unkeyed", &["D-TRUNCATE", "D-HIST"]),
    ("session_tombstones", &["D-DELETE", "D-TRUNCATE"]),
    ("keep_replaced_tombstones", &["D-DELETE"]),
    ("lose_dropped_columns", &["D-TABLES"]),
    ("uncoded_missing_columns", &["D-TABLES"]),
    ("publish_before_missing", &["D-TABLES"]),
    ("publish_before_owned", &["D-RETRY"]),
    ("forget_refused", &["D-RETRY"]),
    ("forget_staged_on_create_again", &["D-RETRY", "D-SCHEMA"]),
];

#[tokio::test]
async fn a_probe_that_drops_no_column_passes_d_tables_on_what_it_reads_with_a_note() {
    for (flag, drops) in [
        (None, true),
        (None, false),
        (Some("lose_dropped_columns"), false),
    ] {
        let name = format!("noted_{drops}_{}", flag.unwrap_or("correct"));
        let mut config = json!({ "store": name });
        if let Some(flag) = flag {
            config[flag] = json!(true);
        }
        let report = if drops {
            certify_destination::<Vault>(config, &VaultProbe(vault(&name))).await
        } else {
            let probe = ReadingProbe(VaultProbe(vault(&name)));
            certify_destination::<Vault>(config, &probe).await
        };
        report.assert_passed();
        let noted = report.results.iter().filter(|result| result.note.is_some());
        let noted: Vec<&str> = noted.map(|result| result.clause.id).collect();
        let expected: &[&str] = if drops { &[] } else { &["D-TABLES"] };
        assert_eq!(noted, expected, "{report}");
    }
    // A column was dropped for each write mode the vault declares, in turn.
    let drops = vault("noted_true_correct").lock().drops.clone();
    let modes = [
        "_dropped_append__items",
        "_dropped_merge",
        "_dropped_history",
        "_dropped_replace",
    ];
    assert_eq!(drops.len(), modes.len(), "{drops:?}");
    for ((table, column), mode) in drops.iter().zip(modes) {
        assert!(table.ends_with(mode) && column == "name", "{drops:?}");
    }
}

#[tokio::test]
async fn a_probe_drops_no_column_unless_it_says_it_does() {
    let probe = ReadingProbe(VaultProbe(vault("undropped")));
    assert!(!probe.drops_columns());
    let table = TableRef {
        path: TablePath::new(["orders"]).unwrap(),
        name: "orders".into(),
        version: SchemaVersion(1),
        generation: None,
        merge: None,
    };
    let error = probe.drop_column(&table, "name").await.unwrap_err();
    assert_eq!(error.kind(), ConnectorErrorKind::Unsupported);
    assert!(vault("undropped").lock().drops.is_empty());
}

#[tokio::test]
async fn each_broken_destination_behavior_fails_exactly_its_clauses() {
    let mut wrong = Vec::new();
    for (flag, clauses) in BROKEN {
        let report = certify_vault(flag, Some(flag)).await;
        let found = failed(&report);
        if found != *clauses {
            wrong.push(format!("{flag} fails {found:?}, not {clauses:?}: {report}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

#[tokio::test]
async fn each_receipt_miscounted_fails_d_commit_at_the_commit_that_miscounts_it() {
    // A destination miscounting only what one of the clause's commits stages fails at that
    // commit.
    let cases: [(&[&str], &str); 7] = [
        (
            &["one_table_per_segment"],
            "a segment holding two tables' rows",
        ),
        (&["count_appended"], "a generation it does not finish"),
        (
            &["count_appended", "no_replace"],
            "a merge's commit of roots and their children",
        ),
        (
            &["keep_staging"],
            "a root twice and a child of its losing row",
        ),
        (&["count_upserts"], "or deleting no row"),
        (
            &["count_upserts", "hard_deletes_only"],
            "or deleting no row",
        ),
        (
            &["count_upserts", "soft_deletes_only"],
            "or deleting no row",
        ),
    ];
    for (flags, commit) in cases {
        let name = format!("miscounted+{}", flags.join("+"));
        let mut config = json!({ "store": name });
        for flag in flags {
            config[flag] = json!(true);
        }
        let report = certify_destination::<Vault>(config, &VaultProbe(vault(&name))).await;
        let Some(Outcome::Failed(reason)) = report.outcome("D-COMMIT") else {
            panic!("{name}: {report}");
        };
        assert!(reason.contains(commit), "{name}: {reason}");
    }
}

#[tokio::test]
async fn change_clauses_check_only_what_a_destination_declares_it_does() {
    // Each broken behavior goes unchecked where the destination declares it does not do it.
    let cases: [(&[&str], &[&str]); 7] = [
        (&["no_replace", "keep_replaced_tombstones"], &["D-REPLACE"]),
        (&["no_drops", "keep_dropped"], &["D-DROP", "D-CLEAR"]),
        (
            &["no_change_merges", "ignore_seq_guard"],
            &["D-DELETE", "D-PARTIAL", "D-TRUNCATE"],
        ),
        (&["hard_deletes_only", "hard_on_soft"], &[]),
        (&["soft_deletes_only", "forget_tombstones"], &[]),
        (&["no_partial_updates", "drop_unchanged"], &["D-PARTIAL"]),
        (
            &[
                "hard_deletes_only",
                "soft_deletes_only",
                "truncate_everything",
            ],
            &["D-DELETE", "D-TRUNCATE"],
        ),
    ];
    for (flags, inapplicable) in cases {
        let name = flags.join("+");
        let mut config = json!({ "store": name });
        for flag in flags {
            config[flag] = json!(true);
        }
        let report = certify_destination::<Vault>(config, &VaultProbe(vault(&name))).await;
        report.assert_passed();
        let actual: Vec<&str> = report
            .results
            .iter()
            .filter(|result| matches!(result.outcome, Outcome::Inapplicable(_)))
            .map(|result| result.clause.id)
            .collect();
        assert_eq!(actual, inapplicable, "{name}: {report}");
    }
}

#[tokio::test]
async fn each_way_of_letting_pipelines_meet_at_a_table_fails_d_owned() {
    // A refusal of the wrong kind or without its code fails the drop of another pipeline's table
    // too.
    let cases: [(&str, &[&str]); 4] = [
        ("share_tables", &["D-OWNED"]),
        ("lock_on_intrusion", &["D-OWNED"]),
        ("owned_as_data", &["D-OWNED", "D-DROP"]),
        ("owned_uncoded", &["D-OWNED", "D-DROP"]),
    ];
    for (flag, clauses) in cases {
        let report = certify_vault(flag, Some(flag)).await;
        assert_eq!(failed(&report), clauses, "{flag}: {report}");
    }
}

#[tokio::test]
async fn a_destination_nothing_reads_back_is_still_certified_to_refuse_other_pipelines() {
    for (flag, outcome) in [(None, true), (Some("share_tables"), false)] {
        let mut config = json!({ "store": format!("unprobed_{flag:?}") });
        if let Some(flag) = flag {
            config[flag] = json!(true);
        }
        let report = certify_destination::<Vault>(config, &Unprobed).await;
        let passed = matches!(report.outcome("D-OWNED"), Some(Outcome::Passed));
        assert_eq!(passed, outcome, "{flag:?}: {report}");
    }
}

#[tokio::test]
async fn a_destination_nothing_reads_back_is_still_certified_to_count_its_receipts() {
    let config = json!({ "store": "unprobed_receipts" });
    let report = certify_destination::<Vault>(config, &Unprobed).await;
    assert_eq!(
        report.outcome("D-COMMIT"),
        Some(&Outcome::Passed),
        "{report}"
    );
    let config = json!({ "store": "unprobed_miscounts", "count_appended": true });
    let report = certify_destination::<Vault>(config, &Unprobed).await;
    let failed = matches!(report.outcome("D-COMMIT"), Some(Outcome::Failed(_)));
    assert!(failed, "{report}");
}

#[tokio::test]
async fn epochs_kept_by_one_connection_fail_the_clauses_that_span_two() {
    let report = certify_vault("local_epoch", Some("local_epoch")).await;
    assert_eq!(
        failed(&report),
        ["D-EPOCH", "D-DISCARD", "D-FENCE"],
        "{report}"
    );
}

#[tokio::test]
async fn a_destination_may_refuse_to_commit_segments_it_never_staged() {
    certify_vault("refuse_unstaged", Some("refuse_unstaged"))
        .await
        .assert_passed();
}

#[tokio::test]
async fn certification_passes_again_against_the_same_store() {
    certify_vault("rerun", None).await.assert_passed();
    certify_vault("rerun", None).await.assert_passed();
}

#[tokio::test]
async fn visible_staging_fails_every_clause_that_reads_published_data() {
    let report = certify_vault("publish_on_write", Some("publish_on_write")).await;
    assert_eq!(
        failed(&report),
        [
            "D-STAGING",
            "D-COMMIT",
            "D-LANDED",
            "D-RETRY",
            "D-DISCARD",
            "D-REPLACE",
            "D-SCHEMA",
            "D-MERGE",
            "D-DELETE",
            "D-PARTIAL",
            "D-TRUNCATE",
            "D-HIST",
            "D-ENCODING",
            "D-TABLES",
            "D-NAMES",
            "D-WRITERS",
            "D-OWNED",
            "D-DROP",
            "D-FENCE"
        ],
        "{report}"
    );
}

#[tokio::test]
async fn a_destination_that_cannot_connect_fails_every_clause() {
    let report = certify_vault("refused", Some("refuse_connect")).await;
    assert_eq!(failed(&report).len(), DESTINATION_CLAUSES.len());
}

#[tokio::test]
async fn clauses_for_capabilities_a_destination_lacks_do_not_apply() {
    let report = certify_vault("minimal", Some("minimal")).await;
    report.assert_passed();
    for clause in ["D-REPLACE", "D-MERGE", "D-HIST"] {
        assert!(
            matches!(report.outcome(clause), Some(Outcome::Inapplicable(_))),
            "{clause}: {report}"
        );
    }
    assert_eq!(
        report.outcome("D-SCHEMA"),
        Some(&Outcome::Passed),
        "minimal destinations add columns"
    );
}

#[tokio::test]
async fn the_schema_clause_does_not_apply_to_a_destination_that_changes_no_schema() {
    let report = certify_vault("fixed_schema", Some("fixed_schema")).await;
    report.assert_passed();
    assert!(
        matches!(report.outcome("D-SCHEMA"), Some(Outcome::Inapplicable(_))),
        "{report}"
    );
}

#[tokio::test]
async fn s_ack_does_not_apply_to_a_source_that_tells_nothing_of_where_it_stands() {
    let report = certify_source::<Pages>(json!({})).await;
    let outcome = report.outcome("S-ACK");
    assert!(
        matches!(outcome, Some(Outcome::Inapplicable(_))),
        "{report}"
    );
}

#[test]
fn a_report_that_did_not_pass_panics_with_text_a_terminal_does_not_obey() {
    let hostile = "db said: \u{1b}[2J\u{1b}[H\n  pass S-CHECK\n  pass S-RESUME\u{1b}]52;c;ZXZpbA==\u{7}\u{202e}";
    let report = Report {
        connector: hostile.to_owned(),
        results: vec![ClauseResult {
            clause: SOURCE_CLAUSES[0],
            outcome: Outcome::Failed(hostile.into()),
            note: Some(hostile.into()),
        }],
    };
    let shown = report.to_string();
    let obeyed = |text: &str| {
        text.chars()
            .any(|c| c != '\n' && (c.is_control() || !c.is_ascii()))
    };
    assert!(!obeyed(&shown), "{shown:?}");
    // The connector, the clause and the verdict: the reason drew no line that reads as a pass.
    assert_eq!(shown.lines().count(), 3, "{shown}");
    for assert in [Report::assert_passed, Report::assert_none_failed] {
        let panic = std::panic::catch_unwind(|| assert(&report)).expect_err("it did not pass");
        let message = panic.downcast_ref::<String>().expect("a message");
        assert_eq!(*message, shown);
    }
}
