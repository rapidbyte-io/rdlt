use std::time::Duration;

use super::{Landing, Scenario, pick};
use crate::rng::SplitMix64;

/// Where each of a thousand disruptions drawn for runs of `length`, which made `calls` calls of
/// their connectors, lands: a racing run's after twice its delay.
fn landings(length: Option<Duration>, calls: Option<u64>) -> Vec<Landing> {
    let mut rng = SplitMix64::new(3);
    (0..1000)
        .filter_map(|_| match pick(&mut rng, length, calls) {
            Scenario::Plain => None,
            Scenario::Crash(landing) | Scenario::Stop(landing) | Scenario::StopNow(landing) => {
                Some(landing)
            }
            Scenario::Concurrent(after) => Some(Landing {
                after: after * 2,
                within: calls.unwrap_or(64),
            }),
        })
        .collect()
}

#[test]
fn a_disruption_lands_within_the_length_of_the_last_run_that_succeeded() {
    for length in [Duration::from_millis(40), Duration::from_secs(30)] {
        let landed: Vec<Duration> = landings(Some(length), Some(30))
            .iter()
            .map(|landing| landing.after)
            .collect();
        assert!(
            !landed.is_empty() && landed.iter().all(|after| *after < length),
            "{length:?}: {landed:?}"
        );
        let late = landed.iter().filter(|after| **after > length / 2).count();
        assert!(
            late * 4 > landed.len(),
            "{length:?}: few landed in the second half"
        );
    }
    let unknown = landings(None, None);
    assert!(!unknown.is_empty());
    assert!(
        unknown
            .iter()
            .all(|landing| landing.after < Duration::from_secs(2))
    );
}

#[test]
fn a_disruption_also_lands_at_a_call_among_those_the_last_attempt_that_succeeded_made() {
    for (calls, within) in [(Some(30), 30), (None, 64)] {
        let landed = landings(Some(Duration::from_millis(40)), calls);
        assert!(landed.iter().all(|landing| landing.within == within));
    }
    // A run too short to measure is disrupted at a call of its connectors alone.
    let instant = landings(Some(Duration::ZERO), Some(30));
    assert!(!instant.is_empty());
    assert!(
        instant
            .iter()
            .all(|landing| landing.after.is_zero() && landing.within == 30)
    );
}
