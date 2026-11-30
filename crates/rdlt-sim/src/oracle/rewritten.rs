//! Streams an operator writes anew part way: a stream its runs append from full reads is written
//! as a replace, and one they replace is appended, in a drawn phase, once a run of it has left a
//! full read part way, so the engine meets a cycle begun in one write mode and read again in
//! another.

#[cfg(test)]
mod tests;

use std::collections::BTreeMap;

use rdlt_connector::{PartitionId, PipelineId, ReadMode, StreamName};
use rdlt_engine::WriteMode;

use super::{PIPELINES, Simulation};
use crate::destination::{
    committed_next, completions, completions_through, newest_epoch, reads_in_progress_of,
};
use crate::reached::Reach;
use crate::rng::SplitMix64;
use crate::seed::Seed;
use crate::workload::{PHASES, Rewritten, SimStream, Workload};

/// What the draw of the streams an operator writes anew mixes into the seed: "rewrite" in ASCII.
const REWRITE: u64 = 0x0072_6577_7269_7465;

/// Streams, per thousand, an operator writes anew where their runs append or replace from full
/// reads.
const REWRITTEN_PER_MILLE: u64 = 500;

/// When and how an operator writes a stream anew.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Rewrite {
    /// The phase it is written anew in, or from the next one's first run on.
    pub(super) phase: usize,
    /// How it is written from then on.
    pub(super) write: WriteMode,
}

/// The streams an operator writes anew part way, and where it did while a read was left so.
#[derive(Debug, Default)]
pub(super) struct Rewriting {
    /// The streams it writes anew, by index.
    pub(super) drawn: BTreeMap<usize, Rewrite>,
    /// Where it wrote a stream anew while a read its runs began was left part way: the phase, the
    /// stream, by index, the full reads of it completed in the phase then, and the path it reaches
    /// once its phase is checked exactly.
    left: Vec<Left>,
}

/// A stream written anew while a read its runs began was left part way.
#[derive(Debug)]
struct Left {
    phase: usize,
    index: usize,
    completed: usize,
    reach: Reach,
}

/// The streams of the world `seed`, of `workload`, an operator writes anew, drawn from a generator
/// of their own, so every other draw of the seed is as it was: each stream draws alike whatever it
/// is, and one in two that is read in full from the drawn phase on is written anew in it, as a
/// replace where it appends and as an append where it replaces.
pub(super) fn rewriting(seed: Seed, workload: &Workload) -> Rewriting {
    let mut rng = SplitMix64::new(seed.value() ^ REWRITE);
    let mut rewriting = Rewriting::default();
    for (index, stream) in workload.streams.iter().enumerate() {
        let drawn = rng.chance(REWRITTEN_PER_MILLE);
        let phases = u64::try_from(PHASES).unwrap_or(1);
        let phase = usize::try_from(rng.below(phases)).unwrap_or(0);
        if let Some(write) = rewritten_as(stream, phase).filter(|_| drawn) {
            rewriting.drawn.insert(index, Rewrite { phase, write });
        }
    }
    rewriting
}

/// How `stream` is written anew from `phase` on, where it may be: an append read in full from then
/// on as a replace, and a replace, read in full in every phase, as an append.
fn rewritten_as(stream: &SimStream, phase: usize) -> Option<WriteMode> {
    let full = stream.reads[phase..]
        .iter()
        .all(|read| *read == ReadMode::Full);
    match stream.write {
        WriteMode::Append if full => Some(WriteMode::Replace),
        WriteMode::Replace => Some(WriteMode::Append),
        _ => None,
    }
}

impl Simulation {
    /// Writes anew, before a run of `phase`, each stream drawn to be written anew in it whose full
    /// read an earlier run of it began is left part way with rows of it landed, noting it for the
    /// phase's check, and each drawn for an earlier phase that no run left so; the pipelines, by
    /// index, of the streams it writes anew now, which must succeed again for their tables to hold
    /// what the model has them hold.
    pub(super) fn rewrite(&mut self, phase: usize) -> Vec<usize> {
        let mut rewritten = Vec::new();
        for (&index, rewrite) in &self.rewriting.drawn {
            let relaxed = &mut self.relaxed[index];
            if relaxed.rewritten.is_some() || phase < rewrite.phase {
                continue;
            }
            let stream = &self.world.workload.streams[index];
            let name = StreamName::new(&stream.name).expect("valid stream name");
            // A read in progress holds positions of its own alone: its first commit deleted the
            // positions of the reads before it.
            let landed = (0..stream.partitions.len()).any(|partition| {
                let id = PartitionId::parse(format!("p{partition}")).expect("valid partition id");
                committed_next(&self.world, &name, &id).is_some_and(|next| next > 0)
            });
            let left = landed && reads_in_progress_of(&self.world, &name);
            if phase == rewrite.phase && !left {
                continue;
            }
            let pipeline = PipelineId::parse(PIPELINES[index % self.world.workload.pipelines])
                .expect("valid pipeline id");
            relaxed.rewritten = Some(Rewritten {
                phase,
                write: rewrite.write,
                epoch: newest_epoch(&self.world, &pipeline),
            });
            rewritten.push(index % self.world.workload.pipelines);
            if left {
                let reach = match rewrite.write {
                    WriteMode::Replace => Reach::AppendedThenReplaced,
                    _ => Reach::ReplacedThenAppended,
                };
                self.rewriting.left.push(Left {
                    phase,
                    index,
                    completed: completions(&self.world, &stream.name, phase),
                    reach,
                });
            }
        }
        rewritten
    }

    /// Notes as reached each stream written anew in `phase` while a read it began was left part way,
    /// where the phase's check of its tables held it exactly: the phase did not stop short, the read
    /// was still left once the switch's sessions were over, no commit of theirs on its way then
    /// completing it, and a stream written as a replace completed a single read since, as a later
    /// replace would leave its table as a read begun anew does, whatever the read after did.
    pub(super) fn checked_rewrites(&mut self, phase: usize, stopped: bool) {
        let (now, later) = self
            .rewriting
            .left
            .drain(..)
            .partition(|left| left.phase == phase);
        self.rewriting.left = later;
        for left in now {
            let name = &self.world.workload.streams[left.index].name;
            let Some(rewritten) = self.relaxed[left.index].rewritten else {
                continue;
            };
            let before = completions_through(&self.world, name, phase, rewritten.epoch);
            let since = completions(&self.world, name, phase) - before;
            let still_left = before == left.completed;
            let exact = left.reach == Reach::ReplacedThenAppended || since == 1;
            if !stopped && still_left && exact {
                self.world.reach(left.reach);
            }
        }
    }
}
