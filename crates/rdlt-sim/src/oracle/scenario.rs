//! How one run of a phase goes: undisturbed, crashed, stopped or raced by a second run, for each
//! pipeline sharing the destination.

use std::sync::Arc;
use std::time::Duration;

use rdlt_connector::{
    ConnectorId, Destination, DestinationConnector as _, Source, SourceConnector as _,
};
use rdlt_engine::{PipelinePlan, Report, RunStatus, StopMode};
use rdlt_host::{ConnectorRef, Provider as _};
use tokio_util::sync::CancellationToken;

use super::events::{Observed, Runs};
use super::refusals::Failure;
use crate::canary::Canary;
use crate::changes::SimChangeSource;
use crate::destination::SimDestination;
use crate::placing::Placing;
use crate::reached::Reach;
use crate::rng::SplitMix64;
use crate::source::SimSource;
use crate::world::{Disruption, World};

#[cfg(test)]
mod tests;

/// The longest a single run may take in virtual time before the oracle calls it hung.
pub(super) const RUN_LIMIT: Duration = Duration::from_secs(3600);

/// How one run of a phase goes.
#[derive(Clone, Copy, Debug)]
pub(super) enum Scenario {
    /// The run proceeds undisturbed.
    Plain,
    /// The run is dropped where it lands, as if its worker crashed.
    Crash(Landing),
    /// The run is asked to stop after committing, where it lands.
    Stop(Landing),
    /// The run is asked to stop at once, where it lands.
    StopNow(Landing),
    /// A second run of the same pipeline starts after the given time.
    Concurrent(Duration),
}

/// Where a disruption lands: the given time after the run starts, unless it is none, or at a call
/// of its connectors drawn among the next `within`, whichever comes first.
#[derive(Clone, Copy, Debug)]
pub(super) struct Landing {
    pub(super) after: Duration,
    pub(super) within: u64,
}

impl Landing {
    /// Arms `disruption` to land at its call of `world`'s connectors; what it cancels where it lands
    /// there.
    fn arm(self, world: &str, disruption: Disruption) -> CancellationToken {
        World::named(world).map_or_else(CancellationToken::new, |world| {
            world.arm(disruption, self.within)
        })
    }

    /// Waits until the disruption lands: its time passes, or `landed`, its call, is cancelled.
    async fn landed(self, landed: CancellationToken) {
        if self.after.is_zero() {
            return landed.cancelled().await;
        }
        tokio::select! {
            biased;
            () = landed.cancelled() => {}
            () = tokio::time::sleep(self.after) => {}
        }
    }
}

/// How long a disruption may wait before any run of the simulation has succeeded.
const UNKNOWN_LENGTH: Duration = Duration::from_secs(2);

/// Among how many calls a disruption lands before any run of the simulation has succeeded.
const UNKNOWN_CALLS: u64 = 64;

/// A disruption for a run, drawn from `rng`, landing within `length`, how long the last run that
/// succeeded took, or within `UNKNOWN_LENGTH` before one has; and a crash or stop at a call among
/// `calls`, those the last attempt a run succeeded in made, or `UNKNOWN_CALLS` before one has.
pub(super) fn pick(rng: &mut SplitMix64, length: Option<Duration>, calls: Option<u64>) -> Scenario {
    let within = u64::try_from(length.unwrap_or(UNKNOWN_LENGTH).as_millis()).unwrap_or(u64::MAX);
    let after = Duration::from_millis(rng.below(within.max(1)));
    let landing = Landing {
        after,
        within: calls.unwrap_or(UNKNOWN_CALLS),
    };
    match rng.below(5) {
        0 => Scenario::Plain,
        1 => Scenario::Crash(landing),
        2 => Scenario::Stop(landing),
        3 => Scenario::StopNow(landing),
        _ => Scenario::Concurrent(after / 2),
    }
}

/// Starts a run of `plan` against the world registered as `world`, its connectors placed by
/// `placing` where there is one, on a simulated network or in played processes, and in this
/// process otherwise.
pub(super) async fn start(
    runs: &Runs,
    plan: &PipelinePlan,
    world: &str,
    placing: Option<&Placing>,
) -> Observed {
    if let Some(placing) = placing {
        let config = Canary::of(world).config();
        // Where faults are on, a connector is now and then placed on the peer that stalls.
        let stalls = || World::named(world).is_some_and(|world| world.stalls());
        let source = placing.source(&config, stalls()).await;
        let destination = placing.destination(&config, stalls()).await;
        return runs.run(plan.clone(), source, destination);
    }
    let (source, destination) = in_process(world).await;
    runs.run(plan.clone(), source, destination)
}

/// The source and destination of the world registered as `world`, placed in this process through
/// the host's registry, as an embedder places connectors it trusts, their configurations'
/// secrets resolved by the world's vault.
pub(super) async fn in_process(world: &str) -> (Arc<dyn Source>, Arc<dyn Destination>) {
    let canary = Canary::of(world);
    let (registry, config) = (canary.registry(), canary.config());
    // A world serving changes has the change source serve them.
    let changes = World::named(world).is_some_and(|world| !world.changes.streams.is_empty());
    let source = if changes {
        SimChangeSource::ID
    } else {
        SimSource::ID
    };
    let reference = |id: &str| {
        ConnectorRef::new(ConnectorId::parse(id).expect("the simulated connectors' ids are valid"))
    };
    let source = registry
        .source(&reference(source), &config)
        .await
        .expect("the simulated source connects")
        .connector;
    let destination = registry
        .destination(&reference(SimDestination::ID), &config)
        .await
        .expect("the simulated destination connects")
        .connector;
    (Arc::from(source), Arc::from(destination))
}

/// How one pipeline's runs of a scenario went.
pub(super) struct Executed {
    /// Whether one of them succeeded.
    pub(super) succeeded: bool,
    /// The failures of those that failed.
    pub(super) failures: Vec<Failure>,
    /// The reports of those that ended.
    pub(super) reports: Vec<Report>,
    /// The trace of the events of each that ended, as its report.
    pub(super) events: Vec<u64>,
    /// How many runs it started.
    pub(super) started: u64,
}

/// Runs `scenario` for each of `plans`, the pipelines sharing the destination, at once: a crash
/// or a stop lands at one call of their connectors for both.
pub(super) async fn execute_all(
    runs: &Runs,
    plans: &[PipelinePlan],
    world: &str,
    placing: Option<&Placing>,
    scenario: Scenario,
) -> Vec<Executed> {
    let landed = match scenario {
        Scenario::Crash(landing) => landing.arm(world, Disruption::Crash),
        Scenario::Stop(landing) | Scenario::StopNow(landing) => {
            landing.arm(world, Disruption::Stop)
        }
        Scenario::Plain | Scenario::Concurrent(_) => CancellationToken::new(),
    };
    let first = execute(runs, &plans[0], (world, placing), scenario, &landed);
    let second = async {
        match plans.get(1) {
            Some(plan) => Some(execute(runs, plan, (world, placing), scenario, &landed).await),
            None => None,
        }
    };
    let (first, second) = tokio::join!(first, second);
    if let Some(world) = World::named(world) {
        world.disarm();
    }
    std::iter::once(first).chain(second).collect()
}

/// Runs `scenario` for the pipeline of `plan`, in the world registered as `world`, its connectors
/// placed by `placing`; a crash or a stop lands at its time or once `landed` is cancelled.
async fn execute(
    runs: &Runs,
    plan: &PipelinePlan,
    (world, placing): (&str, Option<&Placing>),
    scenario: Scenario,
    landed: &CancellationToken,
) -> Executed {
    let (ended, dropped, started) = match scenario {
        Scenario::Plain => (
            vec![bounded(start(runs, plan, world, placing).await, world).await],
            false,
            1,
        ),
        Scenario::Crash(landing) => {
            let run = bounded(start(runs, plan, world, placing).await, world);
            tokio::select! {
                biased;
                ended = run => (vec![ended], false, 1),
                // Dropping the run is the crash.
                () = landing.landed(landed.clone()) => {
                    if let Some(world) = World::named(world) {
                        world.reach(Reach::Crashed);
                    }
                    (Vec::new(), true, 1)
                }
            }
        }
        Scenario::Stop(landing) => {
            let handle = start(runs, plan, world, placing).await;
            let ended = stopped(handle, world, (landing, landed), StopMode::AfterCommit).await;
            (vec![ended], false, 1)
        }
        Scenario::StopNow(landing) => {
            let handle = start(runs, plan, world, placing).await;
            let ended = stopped(handle, world, (landing, landed), StopMode::Now).await;
            (vec![ended], false, 1)
        }
        Scenario::Concurrent(delay) => {
            let first = bounded(start(runs, plan, world, placing).await, world);
            let second = async {
                tokio::time::sleep(delay).await;
                bounded(start(runs, plan, world, placing).await, world).await
            };
            let (first, second) = tokio::join!(first, second);
            (vec![first, second], false, 2)
        }
    };
    let succeeded = ended
        .iter()
        .any(|ran| ran.report.status == RunStatus::Succeeded);
    let mut executed = Executed {
        succeeded: succeeded && !dropped,
        failures: Vec::new(),
        reports: Vec::new(),
        events: Vec::new(),
        started,
    };
    for ran in ended {
        executed.reports.push(ran.report);
        executed.events.push(ran.events);
        executed.failures.extend(ran.failure);
    }
    executed
}

/// Awaits `run` of the world registered as `world`, stopping it as `mode` says once `landing`
/// lands, at its time or once `landed` is cancelled: how it ended.
async fn stopped(
    run: Observed,
    world: &str,
    (landing, landed): (Landing, &CancellationToken),
    mode: StopMode,
) -> Ran {
    let control = run.control();
    let run = bounded(run, world);
    tokio::pin!(run);
    tokio::select! {
        biased;
        ended = &mut run => ended,
        () = landing.landed(landed.clone()) => {
            control.stop(mode);
            run.await
        }
    }
}

/// How a run ended: its report, its failure, and the trace of its events.
struct Ran {
    report: Report,
    failure: Option<Failure>,
    events: u64,
}

/// Awaits `run` of the world registered as `world`, panicking if it takes longer than
/// [`RUN_LIMIT`]: its report, its failure and the trace of its events.
///
/// A secret in either, or events that disagree with how the run ended, are broken invariants.
async fn bounded(run: Observed, world: &str) -> Ran {
    let (outcome, events, wrong) = run.ended(RUN_LIMIT).await;
    if let Some(registered) = World::named(world) {
        Canary::of(world).kept(&registered, &outcome);
        for finding in wrong {
            registered.violation(finding);
        }
    }
    let failure = outcome.error.as_ref().map(Failure::of);
    Ran {
        report: outcome.report,
        failure,
        events,
    }
}
