use rdlt_connector::ReadMode;
use rdlt_engine::WriteMode;

use super::incrementing;
use crate::oracle::rewritten::rewriting;
use crate::rng::SplitMix64;
use crate::seed::Seed;
use crate::swarm::Features;
use crate::workload::{PHASES, Workload};

#[test]
fn a_stream_read_in_full_in_its_last_phase_is_read_incrementally_part_way() {
    let mut drawn = Vec::new();
    for seed in 0..400 {
        let mut rng = SplitMix64::new(seed);
        let features = Features::draw(&mut rng);
        let workload = Workload::generate(&mut rng, features);
        let rewriting = rewriting(Seed::new(seed), &workload);
        for (index, first) in incrementing(Seed::new(seed), &workload, &rewriting).drawn {
            let stream = &workload.streams[index];
            assert_eq!(stream.reads[PHASES - 1], ReadMode::Full, "seed {seed}");
            assert!(
                !rewriting.drawn.contains_key(&index),
                "seed {seed}: {} is written anew too",
                stream.name
            );
            // Its source checkpoints alike whichever way it reads, and no run follows it.
            let ends = !stream.unbounded || (stream.final_checkpoint && !features.streaming);
            assert!(ends, "seed {seed}: {stream:?}");
            // A stream that fills its table is read so in its last phase alone.
            let replaced = stream.write == WriteMode::Replace;
            assert!(replaced || first == PHASES - 1, "seed {seed}: {first}");
            let way = (stream.write, stream.unbounded, first);
            if !drawn.contains(&way) {
                drawn.push(way);
            }
        }
    }
    // Each way it is written, whether its partitions end or not, and a replace from every phase.
    let last = PHASES - 1;
    let mut ways = vec![(WriteMode::Append, last), (WriteMode::Merge, last)];
    ways.extend((0..PHASES).map(|phase| (WriteMode::Replace, phase)));
    for (write, first) in ways {
        for unbounded in [false, true] {
            assert!(drawn.contains(&(write, unbounded, first)), "{drawn:?}");
        }
    }
}
