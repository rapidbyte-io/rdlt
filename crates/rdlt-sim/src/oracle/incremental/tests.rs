use rdlt_engine::WriteMode;

use super::incrementing;
use crate::oracle::rewritten::rewriting;
use crate::rng::SplitMix64;
use crate::seed::Seed;
use crate::swarm::Features;
use crate::workload::{PHASES, Workload};

#[test]
fn a_stream_replacing_its_table_is_read_incrementally_part_way_from_a_drawn_phase() {
    let mut drawn = Vec::new();
    for seed in 0..400 {
        let mut rng = SplitMix64::new(seed);
        let features = Features::draw(&mut rng);
        let workload = Workload::generate(&mut rng, features);
        let rewriting = rewriting(Seed::new(seed), &workload);
        for (index, first) in incrementing(Seed::new(seed), &workload, &rewriting).drawn {
            let stream = &workload.streams[index];
            assert_eq!(stream.write, WriteMode::Replace, "seed {seed}");
            assert!(
                !rewriting.drawn.contains_key(&index),
                "seed {seed}: {} is written anew too",
                stream.name
            );
            // Its source checkpoints alike whichever way it reads, and no run follows it.
            let ends = !stream.unbounded || (stream.final_checkpoint && !features.streaming);
            assert!(ends, "seed {seed}: {stream:?}");
            let way = (stream.unbounded, first);
            if !drawn.contains(&way) {
                drawn.push(way);
            }
        }
    }
    // From every phase, whether its partitions end or not.
    for first in 0..PHASES {
        for unbounded in [false, true] {
            assert!(drawn.contains(&(unbounded, first)), "{drawn:?}");
        }
    }
}
