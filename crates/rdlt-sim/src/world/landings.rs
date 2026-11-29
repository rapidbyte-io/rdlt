//! Disruptions that land at a call of the connectors rather than at a time: a crash or a stop of
//! the runs a scenario starts, at a call drawn among as many as the last attempt a run succeeded in
//! made, drawn apart from every other draw, so the faults a seed met before fall as they did.

use tokio_util::sync::CancellationToken;

use super::World;
use crate::rng::SplitMix64;

/// What a disruption does where it lands at a call.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Disruption {
    /// It drops the runs before the call has its effect, as if their worker crashed.
    Crash,
    /// It stops the runs, the call going on.
    Stop,
}

/// The draws of which call a disruption lands at, and the calls counted so far.
#[derive(Debug)]
pub(super) struct Landings {
    rng: SplitMix64,
    /// The calls the connectors made, all told.
    calls: u64,
    armed: Option<Armed>,
}

/// A disruption armed to land at a call.
#[derive(Debug)]
struct Armed {
    /// The call it lands at, as `Landings::calls` counts them.
    call: u64,
    disruption: Disruption,
    /// Cancelled once it lands.
    landed: CancellationToken,
}

impl Landings {
    /// Draws from `seed`, with nothing armed.
    pub(super) fn new(seed: u64) -> Self {
        Self {
            rng: SplitMix64::new(seed),
            calls: 0,
            armed: None,
        }
    }
}

impl World {
    /// Arms `disruption` to land at one of the connectors' next `within` calls, drawn: what is
    /// cancelled once it lands.
    pub(crate) fn arm(&self, disruption: Disruption, within: u64) -> CancellationToken {
        let mut landings = self.landings.lock();
        let call = landings.calls + 1 + landings.rng.below(within.max(1));
        let landed = CancellationToken::new();
        landings.armed = Some(Armed {
            call,
            disruption,
            landed: landed.clone(),
        });
        landed
    }

    /// Disarms what [`arm`](Self::arm) armed, landed or not.
    pub(crate) fn disarm(&self) {
        self.landings.lock().armed = None;
    }

    /// The calls the connectors have made so far, of those that may hang.
    pub(crate) fn calls(&self) -> u64 {
        self.landings.lock().calls
    }

    /// Counts a call of a connector, and lands the armed disruption where it is the call drawn:
    /// a crash then holds the call for good, before its effect, until the run it serves is
    /// dropped.
    pub(super) async fn called(&self) {
        let landed = {
            let mut landings = self.landings.lock();
            landings.calls += 1;
            let calls = landings.calls;
            landings.armed.take_if(|armed| armed.call == calls)
        };
        let Some(landed) = landed else {
            return;
        };
        landed.landed.cancel();
        if landed.disruption == Disruption::Crash {
            std::future::pending::<()>().await;
        }
    }
}
