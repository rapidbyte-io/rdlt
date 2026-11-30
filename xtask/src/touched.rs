//! `cargo xtask touched`: the workspace crates a change touches, whose proofs the formal checks
//! prove again.

#[cfg(test)]
mod tests;

use std::collections::BTreeSet;
use std::io::{self, Read as _};
use std::path::Path;
use std::process::ExitCode;

use anyhow::Context as _;
use cargo_metadata::{DependencyKind, MetadataCommand};

/// A workspace crate: its directory, relative to the workspace root and ending in `/`, and the
/// workspace crates its build takes in, its dev-dependencies left out.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Crate {
    pub(crate) name: String,
    pub(crate) dir: String,
    pub(crate) builds_on: Vec<String>,
}

/// The directories of the crates of `crates` that the files `changed`, relative to the workspace
/// root, touch: each crate that holds a changed file, and each whose build takes in one so
/// touched, directly or not.
pub(crate) fn touched<'a>(crates: &'a [Crate], changed: &[&str]) -> BTreeSet<&'a str> {
    let mut touched: BTreeSet<&str> = crates
        .iter()
        .filter(|krate| changed.iter().any(|path| path.starts_with(&krate.dir)))
        .map(|krate| krate.name.as_str())
        .collect();
    // Each pass reaches the crates that build on one reached, until a pass reaches none.
    loop {
        let reached: Vec<&str> = crates
            .iter()
            .filter(|krate| !touched.contains(krate.name.as_str()))
            .filter(|krate| {
                krate
                    .builds_on
                    .iter()
                    .any(|on| touched.contains(on.as_str()))
            })
            .map(|krate| krate.name.as_str())
            .collect();
        if reached.is_empty() {
            break;
        }
        touched.extend(reached);
    }
    crates
        .iter()
        .filter(|krate| touched.contains(krate.name.as_str()))
        .map(|krate| krate.dir.as_str())
        .collect()
}

/// The directories of `proving` that are no crate's of `crates`: a crate that holds proofs and
/// that no change could touch.
pub(crate) fn outside<'a>(crates: &[Crate], proving: &'a [String]) -> Vec<&'a str> {
    proving
        .iter()
        .filter(|dir| !crates.iter().any(|krate| krate.dir == **dir))
        .map(String::as_str)
        .collect()
}

/// The crates of the workspace at `root`, as `cargo metadata` lists them.
pub(crate) fn crates(root: &Path) -> anyhow::Result<Vec<Crate>> {
    let metadata = MetadataCommand::new()
        .manifest_path(root.join("Cargo.toml"))
        .no_deps()
        .exec()
        .context("running cargo metadata")?;
    let packages = metadata.workspace_packages();
    let names: BTreeSet<String> = packages.iter().map(|p| p.name.to_string()).collect();
    let mut crates = Vec::new();
    for package in &packages {
        let manifest = &package.manifest_path;
        let dir = manifest
            .parent()
            .and_then(|dir| dir.strip_prefix(&metadata.workspace_root).ok())
            .filter(|dir| !dir.as_str().is_empty())
            .with_context(|| format!("{manifest} lies in no directory beneath the workspace's"))?;
        let builds_on = package
            .dependencies
            .iter()
            .filter(|dependency| !matches!(dependency.kind, DependencyKind::Development))
            .filter(|dependency| names.contains(&dependency.name))
            .map(|dependency| dependency.name.clone())
            .collect();
        crates.push(Crate {
            name: package.name.to_string(),
            dir: format!("{dir}/"),
            builds_on,
        });
    }
    Ok(crates)
}

/// Reads changed paths from standard input, one a line, and prints the directory of each crate
/// of the workspace at `root` they touch, one a line; fails where a directory of `proving`, a
/// crate that holds proofs, is no workspace crate's.
#[expect(
    clippy::print_stdout,
    reason = "the directories are the command's output"
)]
pub(crate) fn run(root: &Path, proving: &[String]) -> anyhow::Result<ExitCode> {
    let mut input = String::new();
    io::stdin()
        .read_to_string(&mut input)
        .context("reading the changed paths")?;
    let changed: Vec<&str> = input
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .collect();
    let crates = crates(root)?;
    let outside = outside(&crates, proving);
    anyhow::ensure!(
        outside.is_empty(),
        "{} hold proofs and are no workspace crate's",
        outside.join(", ")
    );
    for dir in touched(&crates, &changed) {
        println!("{dir}");
    }
    Ok(ExitCode::SUCCESS)
}
