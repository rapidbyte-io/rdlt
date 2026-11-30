//! `S-ACK` against a change stream read in two phases, as a database's is: a snapshot, then
//! changes that never end and keep where they were acknowledged in a slot.

use std::time::Duration;

use schemars::JsonSchema;
use serde::Deserialize;
use serde_json::json;

use super::super::super::{Outcome, certify_source};
use super::{keep, kept, outcome};
use crate::catalog::{Checkpointing, ReadMode, StreamSpec};
use crate::cursor::Cursor;
use crate::emitter::Emitter;
use crate::error::Result;
use crate::id::{PartitionId, StreamName};
use crate::sink::Headroom;
use crate::source::{Partition, PartitionPlan, ReadStream, SourceConnector, Streams};
use crate::spec::ConnectContext;
use crate::state::{PartitionState, StreamState};

/// The phase a catch-up is read in, between the snapshot and the changes, where there is one.
const CATCH_UP: u16 = 1;

/// The phase the changes are read in.
const CHANGES: u16 = 2;

/// How many rows the catch-up holds.
const CATCH_UP_ROWS: u64 = 2;

/// How many rows the snapshot holds.
const SNAPSHOT_ROWS: u64 = 3;

/// Where the changes start, past the position the snapshot captured.
const CAPTURED: u64 = 100;

/// How long certifying a log deaf to a stop takes at most: its read is given up on as the stop
/// window passes, long before the clause's own bound.
const GIVEN_UP: Duration = Duration::from_mins(1);

#[derive(Default, Deserialize, JsonSchema)]
#[serde(default)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "each flag breaks or shapes one behavior"
)]
struct LogConfig {
    /// The name its slot is kept under, apart from every other test's.
    name: String,
    /// Moves the slot as the changes are read, before any commit.
    ack_on_read: bool,
    /// Moves the slot as it hands out every change of a read but the first, a second apart.
    late_ack: bool,
    /// Never moves the slot for the changes.
    stuck: bool,
    /// Waits for changes that never come after the first it reads.
    idle: bool,
    /// Waits as `idle` does, without hearing a stop.
    deaf: bool,
    /// Waits half a second before its first change.
    slow_start: bool,
    /// Waits as `idle` does, saying how far behind it is as it waits.
    chatty: bool,
    /// Checkpoints the changes only when asked.
    on_demand: bool,
    /// Keeps the snapshot's position in the slot too.
    snapshot_keeps: bool,
    /// Reads the snapshot without checkpoints, so only its end moves the stream on.
    uncheckpointed: bool,
    /// Reads a catch-up between the snapshot and the changes, kept in the slot too.
    catch_up: bool,
}

/// A table's snapshot, then its changes, with a slot that keeps where they were acknowledged.
struct Log {
    config: LogConfig,
}

impl SourceConnector for Log {
    const ID: &'static str = "io.test.log";
    const VERSION: &'static str = "0.0.1";
    const ACKNOWLEDGES: bool = true;
    type Config = LogConfig;

    async fn connect(config: LogConfig, _context: &ConnectContext) -> Result<Self> {
        Ok(Self { config })
    }

    async fn check(&self) -> Result<()> {
        Ok(())
    }

    fn streams(&self) -> Streams<Self> {
        Streams::new().with(Rows {
            on_demand: self.config.on_demand,
        })
    }
}

struct Rows {
    on_demand: bool,
}

fn snapshot() -> PartitionId {
    PartitionId::parse("snapshot").expect("a valid partition")
}

fn changes() -> PartitionId {
    PartitionId::parse("changes").expect("a valid partition")
}

fn catch_up() -> PartitionId {
    PartitionId::parse("catch-up").expect("a valid partition")
}

/// Whether `state` records `partition` read to its end, `rows` rows.
fn ended(state: &StreamState, partition: &PartitionId, rows: u64) -> bool {
    match state.partitions.get(partition) {
        Some(PartitionState::Done) => true,
        Some(PartitionState::Cursor(cursor)) => {
            cursor.decode::<u64>(1).is_ok_and(|read| read == rows)
        }
        _ => false,
    }
}

impl Log {
    /// Whether the slot keeps `partition`'s position.
    fn keeps(&self, partition: &PartitionId) -> bool {
        partition == &changes() || partition == &catch_up() || self.config.snapshot_keeps
    }

    /// Reads the changes from `next` for as long as the read runs.
    async fn changes(&self, mut next: u64, out: &mut Emitter<u64>) -> Result<()> {
        if self.config.slow_start {
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
        let mut handed = 0;
        loop {
            if self.config.late_ack && handed > 0 {
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
            out.rows(&[json!({ "row": next })]).await?;
            next += 1;
            handed += 1;
            if self.config.ack_on_read || (self.config.late_ack && handed > 1) {
                keep(&self.config.name, &changes(), next);
            }
            if !self.config.on_demand || out.checkpoint_due() {
                out.checkpoint(&next).await?;
            }
            if self.config.idle {
                out.stopped().await;
                return Ok(());
            }
            if self.config.deaf {
                std::future::pending::<()>().await;
            }
            if self.config.chatty {
                loop {
                    out.behind(0, Headroom::default()).await?;
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
            }
        }
    }
}

impl ReadStream<Log> for Rows {
    type Cursor = u64;

    fn spec(&self) -> StreamSpec {
        let checkpointing = if self.on_demand {
            Checkpointing::OnDemand
        } else {
            Checkpointing::Natural
        };
        StreamSpec::new(StreamName::new("rows").expect("a valid stream"))
            .with_read_modes([ReadMode::Cdc])
            .with_checkpointing(checkpointing)
    }

    async fn plan(&self, source: &Log, state: &StreamState) -> Result<PartitionPlan> {
        let catching_up = match state.phase {
            Some(CHANGES) => false,
            Some(CATCH_UP) => !ended(state, &catch_up(), CATCH_UP_ROWS),
            _ if !ended(state, &snapshot(), SNAPSHOT_ROWS) => {
                return Ok(PartitionPlan::new(vec![Partition::new(snapshot())]));
            }
            _ => source.config.catch_up,
        };
        if catching_up {
            return Ok(PartitionPlan::new(vec![Partition::new(catch_up())]).phase(CATCH_UP));
        }
        Ok(
            PartitionPlan::new(vec![Partition::new(changes()).unbounded()])
                .phase(CHANGES)
                .start(changes(), Cursor::encode(1, &CAPTURED)?),
        )
    }

    async fn read(
        &self,
        source: &Log,
        partition: &Partition,
        cursor: u64,
        out: &mut Emitter<u64>,
    ) -> Result<()> {
        if partition.id() == &catch_up() {
            for row in cursor..CATCH_UP_ROWS {
                out.rows(&[json!({ "row": row })]).await?;
                out.checkpoint(&(row + 1)).await?;
            }
            return Ok(());
        }
        if partition.id() != &snapshot() {
            return source.changes(cursor, out).await;
        }
        for row in cursor..SNAPSHOT_ROWS {
            out.rows(&[json!({ "row": row })]).await?;
            if !source.config.uncheckpointed {
                out.checkpoint(&(row + 1)).await?;
            }
        }
        Ok(())
    }

    async fn committed(&self, source: &Log, cursors: &[(PartitionId, u64)]) -> Result<()> {
        for (partition, cursor) in cursors {
            let stuck = partition == &changes() && source.config.stuck;
            if source.keeps(partition) && !stuck {
                keep(&source.config.name, partition, *cursor);
            }
        }
        Ok(())
    }

    async fn acknowledged(&self, source: &Log, partition: &PartitionId) -> Result<Option<u64>> {
        Ok(source
            .keeps(partition)
            .then(|| kept(&source.config.name, partition))
            .flatten())
    }
}

#[tokio::test(start_paused = true)]
async fn a_change_log_whose_slot_moves_only_when_committed_passes_s_ack() {
    let shapes = [
        json!({ "name": "log" }),
        json!({ "name": "log_idle", "idle": true }),
        json!({ "name": "log_chatty", "chatty": true }),
        json!({ "name": "log_on_demand", "on_demand": true }),
        json!({ "name": "log_snapshot_keeps", "snapshot_keeps": true }),
        json!({ "name": "log_uncheckpointed", "uncheckpointed": true }),
        json!({ "name": "log_catching_up", "catch_up": true }),
    ];
    for config in shapes {
        let report = certify_source::<Log>(config.clone()).await;
        assert_eq!(outcome(&report), &Outcome::Passed, "{config}: {report}");
        assert_eq!(
            report.outcome("S-STOP"),
            Some(&Outcome::Passed),
            "{config}: {report}"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn a_change_log_whose_slot_moves_but_where_it_was_told_fails_s_ack() {
    let flawed = [
        json!({ "name": "log_acks_on_read", "ack_on_read": true }),
        // Its checkpoints come a second apart, well within the clause's patience.
        json!({ "name": "log_acks_late", "late_ack": true }),
        json!({ "name": "log_stuck", "stuck": true }),
        json!({ "name": "log_stuck_behind_a_catch_up", "stuck": true, "catch_up": true }),
        json!({ "name": "log_stuck_behind_a_kept_snapshot", "stuck": true, "snapshot_keeps": true }),
        json!({ "name": "log_stuck_behind_a_whole_snapshot", "stuck": true, "uncheckpointed": true }),
    ];
    for config in flawed {
        let report = certify_source::<Log>(config.clone()).await;
        assert!(
            matches!(outcome(&report), Outcome::Failed(_)),
            "{config}: {:?}",
            outcome(&report)
        );
    }
}

#[tokio::test(start_paused = true)]
async fn a_change_log_that_waits_for_changes_deaf_to_a_stop_fails_s_stop_as_its_window_passes() {
    let deaf = [
        json!({ "name": "log_deaf", "deaf": true }),
        // Its changes follow a snapshot and a catch-up.
        json!({ "name": "log_deaf_later", "deaf": true, "catch_up": true }),
        // Its first change comes a while after the read starts.
        json!({ "name": "log_deaf_slow", "deaf": true, "slow_start": true }),
    ];
    for config in deaf {
        let report = tokio::time::timeout(GIVEN_UP, certify_source::<Log>(config.clone()))
            .await
            .expect("the deaf read is given up on as its stop window passes");
        assert!(
            matches!(report.outcome("S-STOP"), Some(Outcome::Failed(_))),
            "{config}: {report}"
        );
    }
}
