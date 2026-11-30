//! Repository automation for rdlt.

#![forbid(unsafe_code)]

mod adr;
mod codegen;
mod coverage;
mod deny;
mod deps;
mod instructions;
mod lexer;
mod lint;
mod public_api;
mod rules;
mod shipped;
mod sim_rate;
mod tools;
mod touched;
mod unsafe_code;
mod unwinding;
mod workspaces;

use std::path::PathBuf;
use std::process::ExitCode;

use clap::{Parser, Subcommand};

/// Repository automation for rdlt.
#[derive(Debug, Parser)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Check comments, structure and error style in every Rust file, where `unsafe` code is, and
    /// that ADRs state their decisions.
    Lint,
    /// Check that workspace crates depend only on what the architecture allows.
    Deps,
    /// Check every workspace's locked dependencies for advisories, bans, licenses and sources.
    Deny,
    /// Check that every tool `mise.toml` names is locked to a download and its checksum.
    Tools,
    /// Check that a connector binary built alone, as a release builds it, has no test surface.
    Shipped,
    /// Generate the wire protocol's Rust code from its `.proto` files.
    Codegen {
        /// Fail when the committed code is stale, instead of writing it.
        #[arg(long)]
        check: bool,
    },
    /// Count each hot path's instructions and allocations on this tree and on `base`, and fail
    /// where one grew past the limit.
    Instructions {
        /// The revision to compare with, checked out and built beside this tree.
        #[arg(long)]
        base: String,
        /// The most a case may grow, in percent of its count on `base`.
        #[arg(long)]
        limit: f64,
    },
    /// Print an llvm-cov JSON export's line and branch coverage, and fail where either is below
    /// its threshold.
    CoverageGate {
        /// Path to the export written by `cargo llvm-cov --json --summary-only`.
        export: PathBuf,
        /// Minimum line coverage, in percent.
        #[arg(long)]
        lines: f64,
        /// Minimum branch coverage, in percent.
        #[arg(long)]
        branches: f64,
    },
    /// Compare the facade's public API with its snapshot, or record it.
    PublicApi {
        /// The nightly toolchain that builds rustdoc's JSON.
        #[arg(long)]
        toolchain: String,
        /// Write the snapshot instead of comparing.
        #[arg(long)]
        update: bool,
    },
    /// Print the directory of each workspace crate the changed paths on standard input touch: each
    /// crate holding one, and each whose build takes in a crate so touched, directly or not.
    Touched {
        /// The directories of the crates that hold proofs, each of which must be a workspace
        /// crate's, such as `crates/rdlt-engine/`.
        proving: Vec<String>,
    },
    /// Fail when a simulation sweep's timing file shows fewer seeds a second than a floor.
    SimRate {
        /// Path to the timing file a sweep wrote, `target/sim-timings/<sweep>.jsonl`.
        timings: PathBuf,
        /// The fewest seeds a second that pass.
        #[arg(long)]
        floor: f64,
    },
}

fn main() -> anyhow::Result<ExitCode> {
    let root = workspace_root();
    match Cli::parse().command {
        Command::Lint => lint::run(&root),
        Command::Deps => deps::run(&root),
        Command::Deny => deny::run(&root),
        Command::Tools => tools::run(&root),
        Command::Shipped => shipped::run(&root),
        Command::Codegen { check } => codegen::run(&root, check),
        Command::Instructions { base, limit } => instructions::run(&root, &base, limit),
        Command::CoverageGate {
            export,
            lines,
            branches,
        } => coverage::run(&export, lines, branches),
        Command::PublicApi { toolchain, update } => public_api::run(&root, &toolchain, update),
        Command::SimRate { timings, floor } => sim_rate::run(&timings, floor),
        Command::Touched { proving } => touched::run(&root, &proving),
    }
}

/// The repository root, one level above this crate's manifest.
fn workspace_root() -> PathBuf {
    let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    manifest_dir
        .parent()
        .expect("xtask sits one level below the repository root")
        .to_path_buf()
}
