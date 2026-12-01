//! Deterministic simulation harness for the rdlt engine.
//!
//! A simulation runs on one thread with a paused clock and a seeded [`SimEnv`], so a failing run
//! replays exactly from its [`Seed`]. Some seeds place their connectors on hosts of their own on
//! a simulated network, turmoil's, whose hosts' paused clocks step together.
//!
//! ```
//! use std::time::Duration;
//!
//! use rdlt_engine::Env;
//! use rdlt_sim::{Seed, run};
//!
//! let slept = run(Seed::new(1), |env| async move {
//!     let start = env.instant();
//!     env.sleep(Duration::from_secs(60)).await;
//!     env.instant() - start
//! });
//! assert!(slept >= Duration::from_secs(60));
//! ```

#![forbid(unsafe_code)]

#[cfg(panic = "abort")]
compile_error!(
    "rdlt-sim reports a seed whose run panics by unwinding: build with panic = \"unwind\""
);

/// Counts each thread's heap, for the unit tests that measure one.
#[cfg(test)]
#[global_allocator]
static HEAP: alloc_tracker::Allocator<std::alloc::System> = alloc_tracker::Allocator::system();

mod canary;
mod changes;
mod destination;
mod env;
mod fat;
mod network;
mod oracle;
mod owners;
mod placing;
mod process;
mod reached;
mod rng;
mod seed;
mod source;
mod swarm;
mod workload;
mod world;

pub use changes::{
    ChangeStream, ChangeWorkload, Event, Filter, Filtered, Position, SimChangeSource,
    SimChangeSourceConfig, Value,
};
pub use destination::{
    Cells, Digest, SimDestination, SimDestinationConfig, SimSession, SimWriter, Stored, completions,
};
pub use env::SimEnv;
pub use oracle::{Checked, Held, TRACE_VAR, check_changes, check_exactly_once, stress};
pub use reached::{Reach, Reached};
pub use rng::SplitMix64;
pub use seed::{
    CORES_VAR, Recorded, SEED_VAR, SEEDS_FROM_VAR, SEEDS_VAR, Seed, SeedVarError, Weight,
    for_each_seed, picked, run, run_threaded, seeds,
};
pub use source::{SimCursor, SimSource, SimSourceConfig, schema};
pub use swarm::Features;
pub use workload::{
    Combination, Drift, End, Ends, Excluded, Excluding, Incremental, Level, Masked, PHASES,
    Relaxed, Reshaping, Resolved, Rewritten, Row, SWEPT, SWITCHES, SimStream, Switch, Workload,
    unreached, unswitched,
};
pub use world::{Told, World};
