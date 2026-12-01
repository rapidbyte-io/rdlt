//! The rdlt data-movement engine.
//!
//! An [`Engine`] runs a [`PipelinePlan`] from a source to a destination exactly once: every row
//! the source emits before a committed checkpoint is published exactly once, whatever fails,
//! retries or runs concurrently. Every source of nondeterminism the engine uses (clocks,
//! randomness, CPU scheduling) comes from an [`Env`], so the whole engine runs under
//! deterministic simulation.
//!
//! A process gives its tokio runtime the workers [`Cores::try_from_host`] suggests for the cores
//! it may run on, and the engine's compute pool takes a thread for each of them; an embedder that
//! fixes its own count passes a [`Cores`] to [`SystemEnv::try_new`] instead.
//!
//! ```
//! use rdlt_engine::{Cores, Env, SystemEnv};
//!
//! let cores = Cores::try_from_host()?;
//! let runtime = tokio::runtime::Builder::new_multi_thread()
//!     .worker_threads(cores.runtime_workers().get())
//!     .enable_all()
//!     .build()?;
//! let env = SystemEnv::try_new(cores)?;
//! assert_eq!(env.cores(), cores.count());
//! # drop(runtime);
//! # Ok::<(), Box<dyn std::error::Error>>(())
//! ```
//!
//! # Building
//!
//! The figures in the repository's `docs/perf` assume its release profile: `lto = "fat"` and
//! `codegen-units = 1`, without which the shredder runs measurably slower (`docs/perf/shred.md`
//! records how much). Cargo applies only the root package's profiles, so an embedder sets the
//! same in its own `[profile.release]`, and keeps `panic = "unwind"`: the engine contains a
//! panicking job by unwinding, and does not build without it.

#![forbid(unsafe_code)]

// Kani compiles every crate aborting, and runs nothing it compiles.
#[cfg(all(panic = "abort", not(kani)))]
compile_error!(
    "rdlt-engine fails a run whose task or job panics by unwinding: build with panic = \"unwind\""
);

mod attempt;
#[cfg(feature = "bench")]
#[doc(hidden)]
pub mod bench;
mod budget;
mod compute;
mod config;
mod coordinator;
mod cost;
mod crash;
mod deadline;
mod env;
mod error;
mod event;
#[cfg(any(test, feature = "bench"))]
mod fixtures;
mod json;
mod limits;
mod named;
mod naming;
mod normalize;
mod partition;
mod plan;
mod policy;
mod report;
mod run;
mod scope;
mod shred;
mod status;
mod stored;
mod table;
mod transform;
mod watch;
mod writer;

pub use compute::{ComputePool, ComputePoolError, Cores, Job, RayonPool};
pub use config::{
    BatchPolicy, CommitPolicy, EngineConfig, EngineConfigBuilder, GrowthLimits, RetryPolicy,
};
pub use env::{Env, Sleep, SystemEnv};
pub use error::{Code, Error, ErrorKind, ErrorReport, Origin, codes};
pub use event::{ColumnChange, Event, EventKind, Listed, Scope};
pub use limits::{
    LITERAL_BYTES, NAMED_COLUMNS, REPORTED_ATTEMPTS, REPORTED_FORGOTTEN, REPORTED_LISTED,
    TRANSFORMS_PER_STREAM,
};
pub use plan::{DeleteMode, OnTruncate, PipelinePlan, RetentionLoss, StreamPlan, Until, WriteMode};
pub use policy::{Nested, OnUnsupported, SchemaPolicy, SchemaSettings};
pub use report::{
    Acks, AttemptReport, CommitPhases, Commits, Counters, Discard, DiscardReason, Discards,
    FilteredRows, Flushes, Forgotten, PoolCounters, Report, RunStatus, ShredCounts, StreamReport,
    Trigger, Waited, Waits, WriterCounters,
};
pub use run::{
    Engine, ResetAllReport, ResetReport, ResetScope, RunControl, RunHandle, RunOutcome, StopMode,
};
pub use status::{
    Call, MemoryHeld, OpenWaits, Partitions, Phase, Quiet, Status, Step, StreamStatus, WriterCall,
    WriterStatus,
};
pub use transform::{
    Bound, Literal, Mask, Op, Transform, TransformError, TransformStep, allocated_beyond,
    column_bytes,
};
