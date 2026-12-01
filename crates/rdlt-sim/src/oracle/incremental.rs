//! Streams an operator reads incrementally part way through a phase: a stream its runs read in full
//! is read incrementally once a run has left a full read of it part way, so the engine meets a full
//! read that an incremental read takes on, which ends it with its first commit where it filled the
//! stream's table, and is refused `cursor_missing` where it fills a generation, until the operator
//! reads the stream in full again, as the refusal asks.

#[cfg(test)]
mod tests;

use std::collections::BTreeMap;

use rdlt_connector::{PipelineId, ReadMode};
use rdlt_engine::WriteMode;

use super::rewritten::{Rewriting, left_part_way};
use super::rows::still_left;
use super::{PIPELINES, Simulation};
use crate::destination::{completions, newest_epoch};
use crate::reached::Reach;
use crate::rng::SplitMix64;
use crate::seed::Seed;
use crate::workload::{Incremental, PHASES, SimStream, Switch, Workload};

/// What the draw of the streams an operator reads incrementally part way mixes into the seed:
/// "partway" in ASCII.
const PART_WAY: u64 = 0x0070_6172_7477_6179;

/// Streams, per thousand, an operator reads incrementally part way where it may: three in four,
/// so a shard reaches each way often, and the rest resume a full read left part way in full.
const INCREMENTAL_PER_MILLE: u64 = 750;

/// The streams an operator reads incrementally part way, and those it read so.
#[derive(Debug, Default)]
pub(super) struct Incrementing {
    /// The streams it reads so, by index, each with the first phase it may read it so in.
    pub(super) drawn: BTreeMap<usize, usize>,
    /// The streams it read so, by index, each with the path it reaches once its phase is checked
    /// exactly.
    left: Vec<(usize, Reach)>,
}

/// The streams of the world `seed`, of `workload`, an operator reads incrementally part way,
/// drawn from a generator of their own, so which streams every other dimension draws is as it
/// was: each stream draws alike whatever it is, and three in four that may be read so
/// ([`incremented`]) are, from a drawn phase on, unless drawn to be written anew (`rewriting`), as
/// the model follows one switch of a stream.
pub(super) fn incrementing(seed: Seed, workload: &Workload, rewriting: &Rewriting) -> Incrementing {
    let mut rng = SplitMix64::new(seed.value() ^ PART_WAY);
    let streaming = workload.features.streaming;
    let phases = u64::try_from(PHASES).unwrap_or(1);
    let mut incrementing = Incrementing::default();
    for (index, stream) in workload.streams.iter().enumerate() {
        let drawn = rng.chance(INCREMENTAL_PER_MILLE);
        let phase = usize::try_from(rng.below(phases)).unwrap_or(0);
        if drawn && incremented(stream, streaming) && !rewriting.drawn.contains_key(&index) {
            incrementing.drawn.insert(index, first(stream, phase));
        }
    }
    incrementing
}

/// Whether `stream`, in a world `streaming` or not, may be read incrementally part way: it is read
/// in full in its last phase, its source checkpoints alike whichever way it is read, and no run
/// follows it without end: its partitions end, or its reads end on a checkpoint outside a
/// streaming world.
fn incremented(stream: &SimStream, streaming: bool) -> bool {
    let full = stream.reads[PHASES - 1] == ReadMode::Full;
    full && (!stream.unbounded || (stream.final_checkpoint && !streaming))
}

/// The first phase an operator may read `stream` incrementally part way in, drawn as `phase`: the
/// last for a stream that fills its table, as its first phase holds it as its combination reads
/// it, which the incremental read taking a full read on would not; and the drawn one for a stream
/// that replaces its table, whose refused read changes nothing.
fn first(stream: &SimStream, phase: usize) -> usize {
    if stream.write == WriteMode::Replace {
        phase
    } else {
        PHASES - 1
    }
}

impl Simulation {
    /// Reads incrementally, from before a run of `phase` on, each stream drawn to be read so in it
    /// or an earlier phase whose full read an earlier run began is left part way with rows of it
    /// landed, and that no reset raced, as the model follows its full reads in their order; the
    /// pipelines, by index, of the streams it reads so now, which must succeed again for the read
    /// to land whole.
    pub(super) fn increment(&mut self, phase: usize) -> Vec<usize> {
        let mut incremented = Vec::new();
        for (&index, &first) in &self.incrementing.drawn {
            let stream = &self.world.workload.streams[index];
            let relaxed = self.relaxed[index];
            let reach = match stream.write {
                WriteMode::Append => Reach::AppendedThenIncremental,
                WriteMode::Merge => Reach::MergedThenIncremental,
                WriteMode::Replace => Reach::ReplacedThenIncremental,
                // The simulation writes a stream read in full no other way.
                _ => continue,
            };
            let kept = relaxed.incremental.is_some() || relaxed.raced.is_some();
            if kept || phase < first || !left_part_way(&self.world, stream) {
                continue;
            }
            let pipeline = index % self.world.workload.pipelines;
            let id = PipelineId::parse(PIPELINES[pipeline]).expect("valid pipeline id");
            self.relaxed[index].incremental = Some(Incremental {
                switch: Switch {
                    phase,
                    epoch: newest_epoch(&self.world, &id),
                    completed: completions(&self.world, &stream.name, phase),
                },
                succeeded: self.succeeded[phase][pipeline],
                refused: false,
            });
            self.world.read_incrementally(&stream.name, phase);
            incremented.push(pipeline);
            self.incrementing.left.push((index, reach));
        }
        incremented
    }

    /// Reads stream `index` in full again where an operator read it, a replace, incrementally part
    /// way through `phase`, as the refusal of that read asks of a stream whose full read fills a
    /// generation; whether it did.
    pub(super) fn read_in_full_again(&mut self, index: usize, phase: usize) -> bool {
        let stream = &self.world.workload.streams[index];
        let switched = self.relaxed[index].incremental.filter(|incremental| {
            let now = incremental.switch.phase == phase && !incremental.refused;
            now && stream.write == WriteMode::Replace
        });
        let Some(incremental) = switched else {
            return false;
        };
        self.relaxed[index].incremental = Some(Incremental {
            refused: true,
            ..incremental
        });
        self.world.read_in_full(&stream.name);
        true
    }

    /// Notes as reached each stream read incrementally part way where its phase's check of its
    /// tables, as the phase `stopped` short or not, held it exactly: the phase did not stop short,
    /// and the full read it found left part way stayed so once the switch's sessions were over, no
    /// commit of theirs on its way then completing it, so the incremental read ended it, or, where
    /// it fills a generation, was refused until the full read completed it.
    pub(super) fn checked_increments(&mut self, stopped: bool) {
        for (index, reach) in self.incrementing.left.drain(..) {
            let Some(incremental) = self.relaxed[index].incremental else {
                continue;
            };
            let name = &self.world.workload.streams[index].name;
            // A replace's table holds alike whether its incremental read was refused or took the
            // generation on, where a read the phase completed before swapped the same rows in.
            let refused = reach != Reach::ReplacedThenIncremental || incremental.refused;
            if !stopped && refused && still_left(&self.world, name, incremental.switch) {
                self.world.reach(reach);
            }
        }
    }
}
