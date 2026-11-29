use std::collections::BTreeSet;

use rdlt_connector::ReadMode;
use rdlt_engine::WriteMode;

use super::rewriting;
use crate::rng::SplitMix64;
use crate::seed::Seed;
use crate::swarm::Features;
use crate::workload::{PHASES, Workload};

#[test]
fn a_stream_read_in_full_from_then_on_is_written_anew_as_the_other_of_append_and_replace() {
    let mut drawn = BTreeSet::new();
    for seed in 0..400 {
        let mut rng = SplitMix64::new(seed);
        let features = Features::draw(&mut rng);
        let workload = Workload::generate(&mut rng, features);
        for (index, rewrite) in rewriting(Seed::new(seed), &workload).drawn {
            let stream = &workload.streams[index];
            let full = stream.reads[rewrite.phase..]
                .iter()
                .all(|read| *read == ReadMode::Full);
            assert!(full, "seed {seed}: {:?} from {rewrite:?}", stream.reads);
            let (from, to) = (stream.write, rewrite.write);
            assert!(
                matches!(
                    (from, to),
                    (WriteMode::Append, WriteMode::Replace)
                        | (WriteMode::Replace, WriteMode::Append)
                ),
                "seed {seed}: {from:?} written anew as {to:?}"
            );
            drawn.insert((rewrite.phase, from == WriteMode::Append));
        }
    }
    // From every phase, each way.
    assert_eq!(drawn.len(), PHASES * 2, "{drawn:?}");
}
