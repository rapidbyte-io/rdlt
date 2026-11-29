//! The pipelines the sweep crashes, each with what its destination holds once it has run.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{Array, RecordBatch};
use arrow_schema::{DataType, TimeUnit};
use rdlt_connector_reference::changes::{ChangedStream, Row, Version, expected, history};
use rdlt_connector_reference::{files, sqlite};
use serde_json::{Value, json};

use super::Told;

/// A pipeline the sweep crashes: its harness configuration in a directory, the check of what the
/// directory's destination holds once it ran, and of what a crashed run left there, and, for a
/// source that keeps what it was told, of what that is.
pub(crate) struct Scenario {
    pub(crate) name: &'static str,
    /// Whether its stream completes: a full read, publishing what it read at its last commit.
    pub(crate) completes: bool,
    config: fn(&Path) -> Value,
    /// The configuration of a run loading the destination before the runs crashed, where one does.
    first: Option<fn(&Path) -> Value>,
    verify: fn(&Path, &str),
    crashed: Option<fn(&Path, &Told, Landing, &str)>,
    told: Option<fn(&Path, &Told, Telling, &str)>,
}

/// Which commits of a crashed run landed, of those it told.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Landing {
    /// Those it told and no other: it aborted at a point, in the process that tells them.
    Told,
    /// Those it told, and perhaps a commit more: it was killed while its destination, a process of
    /// its own, landed a commit whose answer the run never heard.
    ToldOrOneMore,
}

/// Where a crash fell beside the telling of the last commit that landed to its source.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Telling {
    /// Before the source was told of it.
    Before,
    /// Once the source was told of it.
    After,
}

impl Scenario {
    /// Writes the harness configuration into `dir`; its path.
    pub(crate) fn write(&self, dir: &Path) -> PathBuf {
        let path = dir.join("run.json");
        let config = serde_json::to_vec(&(self.config)(dir)).expect("configurations serialize");
        std::fs::write(&path, config).expect("the configuration is written");
        path
    }

    /// Writes the harness configuration into `dir` with its source and destination spawned in
    /// processes of their own, and the keys of `extra`, a kill or a pause; its path.
    ///
    /// The run has about the least memory budget an engine takes, an event a partition, and
    /// writes as small as its pushes, and its source reads within a credit of less than a batch:
    /// the source waits for commits, its reads in flight across them, whatever its connection
    /// could buffer.
    pub(crate) fn write_spawned(&self, dir: &Path, extra: &Value) -> PathBuf {
        let mut config = (self.config)(dir);
        config["source"]["spawned"] = json!(true);
        config["destination"]["spawned"] = json!(true);
        config["memory"] = json!(40 << 20);
        config["partition_buffer"] = json!(1);
        config["batch_rows"] = json!(8);
        for (key, value) in extra.as_object().expect("extra keys") {
            match key.as_str() {
                "source_launcher" => config["source"]["launcher"] = value.clone(),
                _ => config[key] = value.clone(),
            }
        }
        let path = dir.join("run.json");
        let bytes = serde_json::to_vec(&config).expect("configurations serialize");
        std::fs::write(&path, bytes).expect("the configuration is written");
        path
    }

    /// Writes the configuration of the run loading the destination before the runs crashed into
    /// `dir`, where one does; its path.
    pub(crate) fn write_first(&self, dir: &Path) -> Option<PathBuf> {
        let first = self.first?;
        let path = dir.join("first.json");
        let config = serde_json::to_vec(&first(dir)).expect("configurations serialize");
        std::fs::write(&path, config).expect("the configuration is written");
        Some(path)
    }

    /// Checks what `dir`'s destination holds.
    pub(crate) fn verify(&self, dir: &Path, case: &str) {
        (self.verify)(dir, &format!("{}: {case}", self.name));
    }

    /// Checks what a run that crashed having `told` its commits left in `dir`'s destination, of
    /// which those `landing` says landed: what they publish and nothing else.
    pub(crate) fn crashed(&self, dir: &Path, told: &Told, landing: Landing, case: &str) {
        if let Some(crashed) = self.crashed {
            crashed(dir, told, landing, &format!("{}: {case}", self.name));
        }
    }

    /// Checks what `dir`'s source was told of what its destination holds, after a crash whose run
    /// had `told` its commits, and fell before or after `telling` the source of the last that
    /// landed, where the source keeps it.
    pub(crate) fn told(&self, dir: &Path, (told, telling): (&Told, Telling), case: &str) {
        if let Some(check) = self.told {
            check(dir, told, telling, &format!("{}: {case}", self.name));
        }
    }
}

/// The harness configuration of a stream read as `read` and written as `write`, from `source`
/// into `destination`.
fn harness(stream: &Value, source: &Value, destination: &Value) -> Value {
    json!({
        "pipeline": "crash", "commit_rows": 16,
        "stream": stream, "source": source, "destination": destination,
    })
}

fn sqlite_at(dir: &Path) -> Value {
    json!({ "kind": "sqlite", "config": { "path": dir.join("out.db") } })
}

/// A log of two partitions of fifty messages that forgets what it committed, appended to SQLite.
pub(crate) fn forgetting_log() -> Scenario {
    log_of::<50, false>("a forgetting log")
}

/// The forgetting log with two hundred messages a partition: many times the credit its
/// source reads within and the kilobyte the run holds, so a kill before an early commit finds
/// the source with messages still to send.
pub(crate) fn long_forgetting_log() -> Scenario {
    log_of::<200, false>("a long forgetting log")
}

/// A log of two partitions of fifty messages that serves again what it committed, appended to
/// SQLite.
pub(crate) fn replayable_log() -> Scenario {
    log_of::<50, true>("a log read again")
}

/// A log of one partition of eighteen messages read to its end, in batches of eight with a
/// checkpoint every other batch: its first commit records the checkpoint at sixteen, and its
/// last, of the two messages no checkpoint follows, records the partition done.
pub(crate) fn log_ending_done() -> Scenario {
    Scenario {
        completes: false,
        first: None,
        crashed: Some(crashed_log),
        told: Some(told_of_log),
        name: "a log whose partition ends done",
        config: |dir| {
            let source = json!({ "kind": "log", "config": {
                "seed": 1, "group_path": dir.join("events.group"),
                "streams": [{ "name": "events", "partitions": 1, "messages": 18, "bounded": true,
                              "batch_rows": 8, "checkpoint_batches": 2 }],
            }});
            let stream = json!({ "name": "events", "read": "incremental", "write": "append" });
            harness(&stream, &source, &sqlite_at(dir))
        },
        verify: |dir, case| {
            let batches = sqlite::published(dir.join("out.db"), "events").expect("the table reads");
            let mut offsets: Vec<Option<i64>> = batches
                .iter()
                .flat_map(|batch| ints(batch, "offset"))
                .collect();
            offsets.sort_unstable();
            assert_eq!(offsets, (0..18).map(Some).collect::<Vec<_>>(), "{case}");
            // The commit that records the partition done has no checkpoint of its own, and
            // tells the source the position the run that crashed never told it.
            let kept = std::fs::read(dir.join("events.group")).expect("the group file reads");
            let kept: Vec<(String, String, i64)> =
                serde_json::from_slice(&kept).expect("the group file lists its positions");
            assert_eq!(kept, [("events".to_owned(), "p0".to_owned(), 16)], "{case}");
        },
    }
}

/// A log named `name` of two partitions of `MESSAGES` messages, appended to SQLite; where not
/// `REPLAYABLE` it forgets what it committed.
fn log_of<const MESSAGES: i64, const REPLAYABLE: bool>(name: &'static str) -> Scenario {
    Scenario {
        completes: false,
        first: None,
        crashed: Some(crashed_log),
        told: Some(told_of_log),
        name,
        config: |dir| {
            let source = json!({ "kind": "log", "config": {
                "seed": 1, "group_path": dir.join("events.group"),
                "streams": [{ "name": "events", "partitions": 2, "messages": MESSAGES,
                              "batch_rows": 8, "replayable": REPLAYABLE }],
            }});
            let stream = json!({ "name": "events", "read": "incremental", "write": "append" });
            harness(&stream, &source, &sqlite_at(dir))
        },
        verify: |dir, case| {
            let batches = sqlite::published(dir.join("out.db"), "events").expect("the table reads");
            let mut messages = Vec::new();
            for batch in &batches {
                let partitions = text(batch, "partition");
                let offsets = ints(batch, "offset");
                for row in 0..batch.num_rows() {
                    messages.push((partitions[row].clone(), offsets[row]));
                }
            }
            messages.sort();
            let every: Vec<(Option<String>, Option<i64>)> = ["p0", "p1"]
                .into_iter()
                .flat_map(|partition| {
                    (0..MESSAGES).map(move |offset| (Some(partition.to_owned()), Some(offset)))
                })
                .collect();
            assert_eq!(messages, every, "{case}");
            // The source was told every position the destination holds, though the run that
            // committed the last of them crashed before or after telling it.
            let kept = std::fs::read(dir.join("events.group")).expect("the group file reads");
            let mut kept: Vec<(String, String, i64)> =
                serde_json::from_slice(&kept).expect("the group file lists its positions");
            kept.sort();
            let told =
                ["p0", "p1"].map(|partition| ("events".to_owned(), partition.to_owned(), MESSAGES));
            assert_eq!(kept, told, "{case}");
        },
    }
}

/// The change stream the sweep reads: forgetting or not, timed and whole or not.
fn orders(replayable: bool, timed: bool) -> ChangedStream {
    ChangedStream {
        name: "orders".into(),
        keys: 20,
        snapshot_partitions: 2,
        changes: 120,
        batch_rows: 7,
        truncates: vec![70],
        captured: 10,
        replayable,
        changed_at: timed,
        partial: !timed,
    }
}

fn changes_of(dir: &Path, stream: &ChangedStream) -> Value {
    json!({ "kind": "changes", "config": {
        "seed": 4, "slot_path": dir.join("orders.slot"),
        "streams": [{
            "name": stream.name, "keys": stream.keys,
            "snapshot_partitions": stream.snapshot_partitions, "changes": stream.changes,
            "batch_rows": stream.batch_rows, "truncates": stream.truncates,
            "captured": stream.captured, "replayable": stream.replayable,
            "changed_at": stream.changed_at, "partial": stream.partial,
        }],
    }})
}

/// A change stream whose slot forgets what it acknowledged, merged into JSON-lines files.
pub(crate) fn forgetting_changes() -> Scenario {
    forgetting_changes_of::<20, 120>("a forgetting change stream")
}

/// The forgetting change stream of four hundred keys and six hundred changes: a snapshot and
/// changes longer than its source sends before the engine writes, so a kill finds the source
/// with rows still to send.
pub(crate) fn long_forgetting_changes() -> Scenario {
    forgetting_changes_of::<400, 600>("a long forgetting change stream")
}

/// The orders of a change stream of `KEYS` keys and `CHANGES` changes whose slot forgets what it
/// acknowledged.
fn forgetting_orders<const KEYS: u64, const CHANGES: u64>() -> ChangedStream {
    ChangedStream {
        keys: KEYS,
        changes: CHANGES,
        ..orders(false, false)
    }
}

/// A change stream named `name` of `KEYS` keys and `CHANGES` changes whose slot forgets what it
/// acknowledged, merged into JSON-lines files.
fn forgetting_changes_of<const KEYS: u64, const CHANGES: u64>(name: &'static str) -> Scenario {
    Scenario {
        completes: false,
        first: None,
        crashed: None,
        told: None,
        name,
        config: |dir| {
            let stream = json!({ "name": "orders", "read": "cdc", "write": "merge" });
            let files = json!({ "kind": "files", "config": { "root": dir.join("out"), "format": "jsonl" } });
            harness(
                &stream,
                &changes_of(dir, &forgetting_orders::<KEYS, CHANGES>()),
                &files,
            )
        },
        verify: |dir, case| {
            let batches = files::published(dir.join("out"), "orders").expect("the table reads");
            let mut table = BTreeMap::new();
            for batch in &batches {
                let (ids, values, n) = (ints(batch, "id"), text(batch, "value"), ints(batch, "n"));
                for row in 0..batch.num_rows() {
                    let id = ids[row].expect("every row has a key");
                    let merged = Row {
                        value: values[row].clone(),
                        n: n[row].unwrap_or_default(),
                    };
                    assert!(table.insert(id, merged).is_none(), "{case}: key {id} twice");
                }
            }
            assert_eq!(
                table,
                expected(4, &forgetting_orders::<KEYS, CHANGES>()),
                "{case}"
            );
        },
    }
}

/// Rows of the generation a replaced table holds before the runs crashed.
const EARLIER: u64 = 40;
/// Rows of the generation the runs crashed replace it with.
const LATER: u64 = 2000;

/// A full read of two thousand generated rows replacing a SQLite table that a run before loaded
/// with forty, in commits enough for a third.
pub(crate) fn replaced() -> Scenario {
    Scenario {
        completes: true,
        first: Some(|dir| generated_into(dir, 3, EARLIER)),
        crashed: Some(crashed_replaced),
        told: None,
        name: "a full read replaced",
        config: |dir| generated_into(dir, 2, LATER),
        verify: |dir, case| {
            assert_eq!(replaced_ids(dir), ids(LATER), "{case}");
        },
    }
}

/// The harness configuration of a full read of `rows` rows the generator draws from `seed`,
/// replacing a SQLite table in `dir`.
fn generated_into(dir: &Path, seed: u64, rows: u64) -> Value {
    let source = json!({ "kind": "generator", "config": {
        "seed": seed, "streams": [{ "name": "orders", "rows": rows, "partitions": 2,
                                    "batch_rows": 8 }],
    }});
    let stream = json!({ "name": "orders", "read": "full", "write": "replace" });
    harness(&stream, &source, &sqlite_at(dir))
}

/// The ids the replaced table in `dir` holds, in order.
fn replaced_ids(dir: &Path) -> Vec<Option<i64>> {
    let batches = sqlite::published(dir.join("out.db"), "orders").expect("the table reads");
    let mut ids: Vec<Option<i64>> = batches.iter().flat_map(|batch| ints(batch, "id")).collect();
    ids.sort_unstable();
    ids
}

/// The ids of a generation of `rows` rows.
fn ids(rows: u64) -> Vec<Option<i64>> {
    (0..i64::try_from(rows).expect("a count fits"))
        .map(Some)
        .collect()
}

/// Checks that the replaced table in `dir` holds one generation whole, after a run crashed having
/// `told` its commits, of which those `landing` says landed: the earlier one until the run told
/// the commit that swaps the later one in, and the later one from then; either where a commit
/// may have landed untold.
fn crashed_replaced(dir: &Path, told: &Told, landing: Landing, case: &str) {
    let held = replaced_ids(dir);
    let (earlier, later) = (ids(EARLIER), ids(LATER));
    let whole = if told.swapped {
        held == later
    } else {
        held == earlier || (landing == Landing::ToldOrOneMore && held == later)
    };
    assert!(
        whole,
        "{case}: told {told:?}, the table holds {} rows, not a generation whole",
        held.len()
    );
}

/// A timed change stream of whole rows kept as history in SQLite.
pub(crate) fn kept_history() -> Scenario {
    Scenario {
        completes: false,
        first: None,
        crashed: None,
        told: None,
        name: "a history",
        config: |dir| {
            let stream = json!({ "name": "orders", "read": "cdc", "write": "history" });
            harness(
                &stream,
                &changes_of(dir, &orders(true, true)),
                &sqlite_at(dir),
            )
        },
        verify: |dir, case| {
            let batches = sqlite::published(dir.join("out.db"), "orders").expect("the table reads");
            let mut versions = Vec::new();
            for batch in &batches {
                let (ids, values, n) = (ints(batch, "id"), text(batch, "value"), ints(batch, "n"));
                let (from, to) = (
                    micros(batch, "_rdlt_valid_from"),
                    micros(batch, "_rdlt_valid_to"),
                );
                let current =
                    arrow_cast::cast(column(batch, "_rdlt_is_current"), &DataType::Boolean)
                        .expect("flags");
                let current = current.as_boolean();
                for row in 0..batch.num_rows() {
                    versions.push(Version {
                        id: ids[row].expect("every version has a key"),
                        from: from[row]
                            .and_then(|at| u64::try_from(at).ok())
                            .unwrap_or(u64::MAX),
                        value: values[row].clone(),
                        n: n[row].unwrap_or_default(),
                        to: to[row].and_then(|at| u64::try_from(at).ok()),
                        current: current.value(row),
                        deleted: false,
                    });
                }
            }
            versions.sort();
            assert_eq!(versions, history(4, &orders(true, true), false), "{case}");
        },
    }
}

/// Messages: the most one commit of a log takes, which a killed run may land without telling it:
/// fifteen, one short of the sixteen a commit falls due at, and a batch of eight from each of the
/// log's two partitions.
const UNTOLD: u64 = 31;

/// Checks that the log's table in `dir` holds what a run that crashed having `told` its commits
/// published, of which those `landing` says landed: each partition's messages from its first, once
/// each, as many as the commits published, and where a commit may have landed untold, at most a
/// commit's more.
fn crashed_log(dir: &Path, told: &Told, landing: Landing, case: &str) {
    let batches = sqlite::published(dir.join("out.db"), "events").expect("the table reads");
    let mut messages: BTreeMap<String, Vec<i64>> = BTreeMap::new();
    for batch in &batches {
        let (partitions, offsets) = (text(batch, "partition"), ints(batch, "offset"));
        for (partition, offset) in partitions.into_iter().zip(offsets) {
            let (partition, offset) = (partition.expect("a partition"), offset.expect("an offset"));
            messages.entry(partition).or_default().push(offset);
        }
    }
    let mut held = 0;
    for (partition, offsets) in &mut messages {
        offsets.sort_unstable();
        let from_first: Vec<i64> = (0..).take(offsets.len()).collect();
        assert_eq!(
            *offsets, from_first,
            "{case}: partition {partition}, told {told:?}"
        );
        held += u64::try_from(offsets.len()).expect("a count");
    }
    let published = match landing {
        Landing::Told => held == told.rows,
        Landing::ToldOrOneMore => (told.rows..=told.rows + UNTOLD).contains(&held),
    };
    assert!(
        published,
        "{case}: the table holds {held} messages, told {told:?}"
    );
}

/// Each partition of the log in `dir` by where its table holds it to: the offset after its last
/// row there.
fn held_of_log(dir: &Path) -> BTreeMap<String, i64> {
    let batches = sqlite::published(dir.join("out.db"), "events").expect("the table reads");
    let mut held = BTreeMap::new();
    for batch in &batches {
        let (partitions, offsets) = (text(batch, "partition"), ints(batch, "offset"));
        for (partition, offset) in partitions.into_iter().zip(offsets) {
            let (partition, offset) = (partition.expect("a partition"), offset.expect("an offset"));
            let next = held.entry(partition).or_insert(0);
            *next = (*next).max(offset + 1);
        }
    }
    held
}

/// Each partition of the log in `dir` by the position its source was last told.
fn kept_of_log(dir: &Path) -> BTreeMap<String, i64> {
    let Ok(kept) = std::fs::read(dir.join("events.group")) else {
        return BTreeMap::new();
    };
    let kept: Vec<(String, String, i64)> =
        serde_json::from_slice(&kept).expect("the group file lists its positions");
    kept.into_iter()
        .map(|(_, partition, offset)| (partition, offset))
        .collect()
}

/// Checks that the log in `dir` was told, of what its table holds, all of it once a crash fell
/// after the telling of the last commit that landed, and less before it; never more.
///
/// The check takes each commit a run tells to carry rows and to end each partition it read on a
/// checkpoint, so that what the source is told of a commit is where the table holds each
/// partition to: a commit the run `told` with no rows fails it at once, and one that records a
/// partition done past its last checkpoint, as no swept hit of these logs does, fails it as a
/// source not told what landed.
fn told_of_log(dir: &Path, told: &Told, telling: Telling, case: &str) {
    assert_eq!(
        told.empty, 0,
        "{case}: told {told:?}: a commit with no rows, which the check takes none to be"
    );
    let (held, kept) = (held_of_log(dir), kept_of_log(dir));
    let within = kept
        .iter()
        .all(|(partition, at)| held.get(partition).is_some_and(|held| at <= held));
    assert!(within, "{case}: the source was told {kept:?} of {held:?}");
    match telling {
        Telling::After => assert_eq!(
            kept, held,
            "{case}: the source was not told what landed, or the commit did not end on a checkpoint"
        ),
        Telling::Before => assert_ne!(
            kept, held,
            "{case}: the source was told of the commit before its telling"
        ),
    }
}

fn column<'a>(batch: &'a RecordBatch, name: &str) -> &'a dyn Array {
    batch
        .column_by_name(name)
        .expect("a published column")
        .as_ref()
}

fn ints(batch: &RecordBatch, name: &str) -> Vec<Option<i64>> {
    let values = arrow_cast::cast(column(batch, name), &DataType::Int64).expect("integers");
    values.as_primitive::<Int64Type>().iter().collect()
}

fn text(batch: &RecordBatch, name: &str) -> Vec<Option<String>> {
    let values = arrow_cast::cast(column(batch, name), &DataType::Utf8).expect("text");
    values
        .as_string::<i32>()
        .iter()
        .map(|value| value.map(str::to_owned))
        .collect()
}

fn micros(batch: &RecordBatch, name: &str) -> Vec<Option<i64>> {
    let at = DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()));
    let values = arrow_cast::cast(column(batch, name), &at).expect("a timestamp");
    let values = arrow_cast::cast(&values, &DataType::Int64).expect("microseconds");
    values.as_primitive::<Int64Type>().iter().collect()
}
