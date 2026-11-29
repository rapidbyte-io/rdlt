//! The host the command line places pipelines by: the operator's host file, then the flags.

#[cfg(test)]
mod tests;

use std::path::{Path, PathBuf};

use crate::args::HostArgs;
use crate::output::Failure;

/// The policy `args` and the operator's file say, a flag given standing in place of the file's
/// setting; with neither, the default host: sandboxed, connectors from
/// `$XDG_DATA_HOME/rdlt/connectors`, no secret allowed.
pub(crate) async fn policy(args: &HostArgs) -> Result<rdlt::HostFile, Failure> {
    read(args, config().as_deref()).await
}

/// The host `args` and the operator's file allow.
pub(crate) async fn host(args: &HostArgs) -> Result<rdlt::Host, Failure> {
    hosted(args, config().as_deref()).await
}

/// Where the operator's host file is looked for where `--host` names none: `rdlt/host.yaml`
/// beneath this.
fn config() -> Option<PathBuf> {
    xdg("XDG_CONFIG_HOME", ".config")
}

/// The directory the default host file is looked for in, which no root a connector may write
/// beneath may hold, beside what a host file it read names: whether or not a file is there, a
/// connector could make one for the next run.
pub(crate) fn kept() -> Option<PathBuf> {
    kept_in(config().as_deref())
}

/// The directory [`kept`] names, the default host file looked for beneath `config`.
fn kept_in(config: Option<&Path>) -> Option<PathBuf> {
    config.map(|dir| dir.join("rdlt"))
}

/// The host `args` and the operator's file allow, the file looked for beneath `config` where
/// `args` names none, holding what it keeps from every root.
async fn hosted(args: &HostArgs, config: Option<&Path>) -> Result<rdlt::Host, Failure> {
    let host = read(args, config).await?.host().await?;
    Ok(match kept_in(config) {
        Some(directory) => host.guarded_dir(directory),
        None => host,
    })
}

/// The policy `args` and the operator's file say, as [`policy`] says, the file looked for beneath
/// `config` where `args` names none.
async fn read(args: &HostArgs, config: Option<&Path>) -> Result<rdlt::HostFile, Failure> {
    let file = match &args.file {
        Some(path) => Some(rdlt::HostFile::from_path(path).await?),
        None => match config {
            Some(dir) => {
                let path = dir.join("rdlt/host.yaml");
                // A missing file is the default host; anything else that cannot be read fails.
                match tokio::fs::metadata(&path).await {
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
                    _ => Some(rdlt::HostFile::from_path(&path).await?),
                }
            }
            None => None,
        },
    };
    let mut policy = file.unwrap_or_default();
    replaced(&mut policy.connectors, &args.connectors);
    replaced(&mut policy.writable, &args.writable);
    replaced(&mut policy.readable, &args.readable);
    replaced(&mut policy.allow_env, &args.allow_env);
    replaced(&mut policy.allow_files, &args.allow_files);
    if policy.connectors.is_empty() {
        policy
            .connectors
            .extend(xdg("XDG_DATA_HOME", ".local/share").map(|dir| dir.join("rdlt/connectors")));
    }
    policy.trust_binaries |= args.trust_binaries;
    policy.allow_network |= args.allow_network;
    if let (Some(cert), Some(key), Some(ca)) = (&args.tls_cert, &args.tls_key, &args.tls_ca) {
        policy.remote = Some(rdlt::RemoteFiles::new(cert, key, ca));
    }
    Ok(policy)
}

/// The pipeline the document at `path` describes, read by the facade, which refuses a path that
/// is no regular file and whose errors start with the path; one that cannot be read exits 74.
pub(crate) async fn document(path: &Path) -> Result<rdlt::PipelineBuilder, Failure> {
    rdlt::Pipeline::from_path(path)
        .await
        .map_err(|error| Failure::of_document(&error))
}

/// `$name`, or `$HOME/<fallback>` where it is unset or not absolute; none without a home.
fn xdg(name: &str, fallback: &str) -> Option<PathBuf> {
    std::env::var_os(name)
        .map(PathBuf::from)
        .filter(|dir| dir.is_absolute())
        .or_else(|| std::env::var_os("HOME").map(|home| PathBuf::from(home).join(fallback)))
}

/// `flags`, where any are given, in place of `setting`.
fn replaced<T: Clone>(setting: &mut Vec<T>, flags: &[T]) {
    if !flags.is_empty() {
        setting.clear();
        setting.extend_from_slice(flags);
    }
}
