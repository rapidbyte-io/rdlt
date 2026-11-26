//! The seals waiting for the next commit, and the cursor bytes they hold.

use std::collections::BTreeMap;

use rdlt_connector::{Cursor, PartitionState, SegmentSet};

use crate::partition::{CursorHold, Seal};
use crate::report::{ColumnDiscards, ShredCounts, StreamReport};

/// Seals as they arrive, until a commit takes them: what each stream's sealed segments count,
/// added up as they arrive, the segments that hold rows, and where each partition stands once
/// they are committed.
///
/// A seal at a cursor takes its partition's place and releases the cursor before it, so however
/// many checkpoints a source sends, one cursor a partition waits; a seal that counts nothing
/// keeps nothing else, and one that counts keeps nothing of its own but its segment's id. A seal
/// that ends a partition done keeps the cursor before it, which its source is still told.
#[derive(Debug, Default)]
pub(super) struct WaitingSeals {
    counted: BTreeMap<usize, Counted>,
    /// The segments of the seals waiting that hold rows.
    segments: SegmentSet,
    standing: BTreeMap<usize, Standing>,
    /// Bytes: the cursors the partitions stand at and are still to be told.
    cursor_bytes: u64,
}

/// What the sealed segments of a stream add to its counts.
#[derive(Debug, Default, PartialEq)]
pub(super) struct Counted {
    /// Their counts, but what the stream's schema policy discarded.
    pub(super) counts: StreamReport,
    /// What the stream's schema policy discarded in them, in the order they were sealed.
    pub(super) discards: ColumnDiscards,
}

/// Where a partition stands once the seals waiting are committed.
#[derive(Debug)]
pub(super) struct Standing {
    pub(super) position: PartitionState,
    /// The cursor before a position of done, which the partition's source is told.
    pub(super) before: Option<Cursor>,
    /// What holds the cursors in the budget, declared after them so they are freed first.
    pub(super) held: Vec<CursorHold>,
}

impl Standing {
    /// The cursor the partition's source is told once the seals are committed.
    pub(super) fn told(&self) -> Option<&Cursor> {
        match &self.position {
            PartitionState::Cursor(cursor) => Some(cursor),
            PartitionState::Done => self.before.as_ref(),
        }
    }
}

impl Counted {
    /// Adds what `seal` counts, taking what its schema policy discarded.
    fn add(&mut self, seal: &mut Seal) {
        let counts = &mut self.counts;
        if seal.rows > 0 {
            counts.commits = 1;
        }
        counts.rows += seal.rows;
        counts.bytes += seal.bytes;
        counts.discarded_rows += seal.discarded_rows;
        counts.discarded_values += seal.discarded_values;
        counts.deletes_ignored += seal.deletes_ignored;
        counts.truncates_ignored += seal.truncates_ignored;
        counts.shred.add(&seal.shred);
        counts.filtered.add(seal.filtered);
        if !seal.discards.is_empty() {
            self.discards.absorb(std::mem::take(&mut seal.discards));
        }
    }
}

impl WaitingSeals {
    /// Adds `seal`, of the stream at `stream`: its counts to the stream's, unless it counts
    /// nothing, and its position in place of its partition's.
    pub(super) fn push(&mut self, stream: usize, mut seal: Seal) {
        if !seal.moves_only() || seal.shred != ShredCounts::default() {
            if seal.rows > 0 {
                self.segments.insert(seal.segment);
            }
            self.counted.entry(stream).or_default().add(&mut seal);
        }
        let Seal {
            partition,
            state,
            held,
            ..
        } = seal;
        let earlier = self.standing.remove(&partition);
        if let Some(told) = earlier.as_ref().and_then(Standing::told) {
            self.cursor_bytes = self.cursor_bytes.saturating_sub(bytes_of(told));
        }
        let standing = match (state, earlier) {
            (PartitionState::Done, Some(mut earlier)) => {
                let before = match earlier.position {
                    PartitionState::Cursor(cursor) => Some(cursor),
                    PartitionState::Done => earlier.before.take(),
                };
                earlier.held.push(held);
                Standing {
                    position: PartitionState::Done,
                    before,
                    held: earlier.held,
                }
            }
            (position, _) => Standing {
                position,
                before: None,
                held: vec![held],
            },
        };
        if let Some(told) = standing.told() {
            self.cursor_bytes = self.cursor_bytes.saturating_add(bytes_of(told));
        }
        self.standing.insert(partition, standing);
    }

    /// Bytes: the cursors of the seals waiting.
    pub(super) fn cursor_bytes(&self) -> u64 {
        self.cursor_bytes
    }

    /// What the seals waiting counted, by stream.
    #[cfg(test)]
    pub(super) fn counted(&self) -> &BTreeMap<usize, Counted> {
        &self.counted
    }

    /// The segments of the seals waiting that hold rows.
    #[cfg(test)]
    pub(super) fn segments(&self) -> &SegmentSet {
        &self.segments
    }

    /// Where each partition stands once the seals waiting are committed.
    #[cfg(test)]
    pub(super) fn standing(&self) -> &BTreeMap<usize, Standing> {
        &self.standing
    }

    /// Takes every seal waiting: what each stream's counted, the segments that hold rows, and
    /// where each partition stands.
    pub(super) fn take(&mut self) -> Taken {
        self.cursor_bytes = 0;
        Taken {
            counted: std::mem::take(&mut self.counted),
            segments: std::mem::take(&mut self.segments),
            standing: std::mem::take(&mut self.standing),
        }
    }
}

/// The seals a commit takes: what each stream's counted, by stream, the segments that hold
/// rows, and where each partition stands.
pub(super) struct Taken {
    pub(super) counted: BTreeMap<usize, Counted>,
    pub(super) segments: SegmentSet,
    pub(super) standing: BTreeMap<usize, Standing>,
}

/// Bytes: what `cursor` holds.
fn bytes_of(cursor: &Cursor) -> u64 {
    u64::try_from(cursor.bytes().len()).unwrap_or(u64::MAX)
}
