//! What a pipeline's connector may be granted of the host's files: only what lies within the
//! roots the provider's operator names, never where what the host runs or keeps could be
//! written, and never what another connector of the process holds while it runs.

use std::path::{Path, PathBuf};

use rdlt_host::{ConnectorRef, Local, Provider as _, Secrets};

use crate::process::{example, local, scripted, scripted_in};

/// A directory `name` within `root`.
fn dir(root: &Path, name: &str) -> PathBuf {
    let path = root.join(name);
    std::fs::create_dir_all(&path).expect("a directory");
    path
}

/// A copy of the scripted connector at `path`.
fn copied(path: &Path) -> PathBuf {
    std::fs::copy(example("scripted_connector"), path).expect("the binary copies");
    path.to_owned()
}

/// The code `local` refuses to place `reference` with.
async fn refused(local: &Local, reference: &ConnectorRef) -> &'static str {
    let placed = local.source(reference, &serde_json::json!({})).await;
    placed.err().expect("refused").code()
}

/// An executable script at `path` that runs under `interpreter`.
fn executable_script(path: &Path, interpreter: &Path) {
    let line = format!("#!{} -e\nexit 3\n", interpreter.display());
    std::fs::write(path, line).expect("the script writes");
    let mode = std::os::unix::fs::PermissionsExt::from_mode(0o755);
    std::fs::set_permissions(path, mode).expect("the script is executable");
}

#[tokio::test]
async fn no_placement_is_made_while_a_root_that_may_be_written_holds_what_the_host_runs_or_keeps() {
    let root = tempfile::tempdir().expect("a temporary directory");
    let held = dir(root.path(), "held");
    let under = || local().writable(&held);
    let binary = copied(&held.join("rdlt-connector-scripted"));
    let interpreter = held.join("sh");
    std::fs::copy("/bin/sh", &interpreter).expect("the shell copies");
    let script = root.path().join("rdlt-connector-script");
    executable_script(&script, &interpreter);
    let executable = std::env::current_exe().expect("the test binary has a path");
    let host = executable.parent().expect("it is in a directory");
    let elsewhere = tempfile::tempdir().expect("a temporary directory");
    let alone = scripted_in(elsewhere.path());
    for (local, reference, what) in [
        (
            under().connectors(held.join("bin")),
            alone.clone(),
            "a connector directory",
        ),
        (
            under().guarded_dir(held.join("wal")),
            alone.clone(),
            "the host's state",
        ),
        (
            under().secrets(Secrets::new().allow_files([held.join("secrets")])),
            alone.clone(),
            "secrets",
        ),
        (under(), scripted().path(&binary), "a binary placed by path"),
        (under(), scripted().path(&script), "a script's interpreter"),
        (
            local().writable(host),
            alone.clone(),
            "the host's executable",
        ),
    ] {
        assert_eq!(
            refused(&local, &reference).await,
            "grant_root_guarded",
            "{what}"
        );
    }
    // A root that may only be read may hold them, and so may a root beside them.
    let reading = local().readable(&held).guarded_dir(held.join("wal"));
    drop(
        reading
            .source(&scripted().path(&binary), &serde_json::json!({}))
            .await
            .expect("placed"),
    );
    let beside = local()
        .writable(dir(root.path(), "beside"))
        .guarded_dir(held.join("wal"));
    drop(
        beside
            .source(&alone, &serde_json::json!({}))
            .await
            .expect("placed"),
    );
}

#[cfg(target_os = "linux")]
mod confined {
    use rdlt_host::{Bubblewrap, Kills};

    use super::*;
    use crate::sandbox::bubblewrap::sandboxed;

    /// A sandboxed provider whose launcher is never reached: what it refuses, it refuses
    /// before it spawns anything.
    fn unlaunched() -> Local {
        Local::sandboxed(Bubblewrap::at("/nonexistent/bwrap"))
    }

    #[tokio::test]
    async fn a_grant_outside_every_root_the_operator_named_is_refused() {
        let root = tempfile::tempdir().expect("a temporary directory");
        let elsewhere = tempfile::tempdir().expect("a temporary directory");
        let alone = scripted_in(elsewhere.path());
        let (readable, writable) = (dir(root.path(), "readable"), dir(root.path(), "writable"));
        let rooted = || unlaunched().readable(&readable).writable(&writable);
        for (local, reference) in [
            // None named, none granted.
            (unlaunched(), alone.clone().read(&readable)),
            (rooted(), alone.clone().write(&readable)),
            (rooted(), alone.clone().read(root.path())),
        ] {
            assert_eq!(refused(&local, &reference).await, "grant_outside");
        }
        // Within its roots, the grant is held, and only the missing launcher refuses it.
        for reference in [
            alone.clone().read(&readable),
            alone.clone().write(&writable),
        ] {
            assert_eq!(refused(&rooted(), &reference).await, "sandbox_missing");
        }
    }

    #[tokio::test]
    async fn a_grant_reached_through_a_link_the_sandbox_makes_is_refused() {
        // Only a host whose `/usr` is merged has `/lib` as a link, which the sandbox makes too.
        let Ok(target) = std::fs::read_link("/lib") else {
            return;
        };
        let lib = Path::new("/").join(target);
        let usr = lib.parent().expect("the directory the link leads into");
        let elsewhere = tempfile::tempdir().expect("a temporary directory");
        let alone = scripted_in(elsewhere.path());
        let local = unlaunched().readable(usr);
        let (reference, config) = (alone.read("/lib/../share"), serde_json::json!({}));
        let refused = local
            .source(&reference, &config)
            .await
            .err()
            .expect("refused");
        assert_eq!(refused.code(), "grant_linked");
        let rdlt_host::ProviderError::Sandbox {
            source: rdlt_host::SandboxError::Linked { instead, .. },
            ..
        } = refused
        else {
            panic!("{refused}");
        };
        assert_eq!(instead, lib.join("../share"));
    }

    #[tokio::test]
    async fn a_grant_to_write_what_every_connector_reads_is_refused() {
        let root = tempfile::tempdir().expect("a temporary directory");
        let read = dir(root.path(), "read");
        let elsewhere = tempfile::tempdir().expect("a temporary directory");
        let alone = scripted_in(elsewhere.path());
        let local = unlaunched().always_readable(&read).writable(root.path());
        let reference = alone.write(dir(&read, "inner"));
        assert_eq!(refused(&local, &reference).await, "grant_overlap");
    }

    #[tokio::test]
    async fn a_root_may_not_hold_the_sandboxs_launcher() {
        let root = tempfile::tempdir().expect("a temporary directory");
        let elsewhere = tempfile::tempdir().expect("a temporary directory");
        let alone = scripted_in(elsewhere.path());
        let local =
            Local::sandboxed(Bubblewrap::at(root.path().join("bwrap"))).writable(root.path());
        assert_eq!(refused(&local, &alone).await, "grant_root_guarded");
    }

    #[tokio::test]
    async fn every_provider_of_the_process_holds_what_its_placements_run() {
        let root = tempfile::tempdir().expect("a temporary directory");
        let bin = dir(root.path(), "bin");
        let elsewhere = tempfile::tempdir().expect("a temporary directory");
        let alone = scripted_in(elsewhere.path());
        let binary = copied(&bin.join("rdlt-connector-scripted"));
        let running = local()
            .source(&scripted().path(&binary), &serde_json::json!({}))
            .await
            .expect("it runs");
        // Another provider's grant over the program it runs is refused.
        let other = unlaunched().writable(root.path());
        let refusal = refused(&other, &alone.write(&bin)).await;
        assert_eq!(refusal, "grant_covers");
        drop(running);
    }

    #[tokio::test]
    async fn a_program_where_a_running_connector_may_write_is_not_run() {
        let Some(local) = sandboxed() else {
            return;
        };
        let root = tempfile::tempdir().expect("a temporary directory");
        let data = dir(root.path(), "data");
        let elsewhere = tempfile::tempdir().expect("a temporary directory");
        let alone = scripted_in(elsewhere.path());
        let writing = local
            .writable(&data)
            .source(&alone.write(&data), &serde_json::json!({}))
            .await
            .expect("it runs");
        let planted = copied(&data.join("rdlt-connector-scripted"));
        let refusal = refused(&super::local(), &scripted().path(&planted)).await;
        assert_eq!(refusal, "program_exposed");
        drop(writing);
    }

    #[tokio::test]
    async fn one_pipelines_connector_reaches_none_of_what_another_pipeline_was_granted() {
        let Some(local) = sandboxed() else {
            return;
        };
        let data = tempfile::tempdir().expect("a temporary directory");
        let elsewhere = tempfile::tempdir().expect("a temporary directory");
        let alone = scripted_in(elsewhere.path());
        let local = local.writable(data.path());
        let (a, b) = (dir(data.path(), "a"), dir(data.path(), "b"));
        std::fs::write(b.join("table"), "b's rows").expect("it writes");
        // Pipeline B's connector runs, granted its own directory.
        let b_ref = alone.clone().write(&b);
        let b_source = local
            .source(&b_ref, &serde_json::json!({}))
            .await
            .expect("b starts");
        // Pipeline A's, through the same provider, is granted its own, and reaches none of b's.
        let a_ref = alone.clone().write(&a);
        let reaching_b = serde_json::json!({
            "writes": a.join("own"),
            "absent": [b.clone(), b.join("table")],
        });
        let a_source = local.source(&a_ref, &reaching_b).await.expect("a starts");
        a_source
            .connector
            .check()
            .await
            .expect("a sees only its own grant");
        let writing_b = serde_json::json!({ "writes": b.join("table") });
        let a_writer = local
            .source(&alone.write(&a).share_access(), &writing_b)
            .await;
        // A's own grant is held by A's connector: a second, unshared, is refused.
        assert_eq!(a_writer.err().expect("refused").code(), "grant_overlap");
        drop(a_source);
        let a_writer = local
            .source(&a_ref, &writing_b)
            .await
            .expect("a starts again");
        a_writer
            .connector
            .check()
            .await
            .expect_err("b's file is not there for a");
        assert_eq!(
            std::fs::read_to_string(b.join("table")).expect("it reads"),
            "b's rows"
        );
        drop(b_source);
        drop(a_writer);
    }

    #[tokio::test]
    async fn a_grant_a_running_wire_holds_is_refused_at_once() {
        let Some(local) = sandboxed() else {
            return;
        };
        let data = tempfile::tempdir().expect("a temporary directory");
        let elsewhere = tempfile::tempdir().expect("a temporary directory");
        let private = std::os::unix::fs::PermissionsExt::from_mode(0o755);
        std::fs::set_permissions(elsewhere.path(), private).expect("its mode is set");
        let local = local.writable(data.path());
        let writing = scripted_in(elsewhere.path()).write(dir(data.path(), "a"));
        let wire = local
            .wire(&writing)
            .await
            .expect("the wire's connector runs");
        // Its placement is there while the wire is: refused now, not once the connect deadline,
        // a minute, has passed.
        let config = serde_json::json!({});
        let placing = local.source(&writing, &config);
        let placed = tokio::time::timeout(std::time::Duration::from_secs(10), placing).await;
        let refused = placed.expect("refused at once").err().expect("refused");
        assert_eq!(refused.code(), "grant_overlap", "{refused}");
        drop(wire);
    }

    #[tokio::test]
    async fn grants_both_stated_to_be_shared_may_overlap() {
        let Some(local) = sandboxed() else {
            return;
        };
        let data = tempfile::tempdir().expect("a temporary directory");
        let elsewhere = tempfile::tempdir().expect("a temporary directory");
        let alone = scripted_in(elsewhere.path());
        let local = local.writable(data.path());
        let shared = alone.clone().write(data.path()).share_access();
        let config = serde_json::json!({});
        let _one = local.source(&shared, &config).await.expect("one starts");
        let _two = local
            .source(&shared, &config)
            .await
            .expect("both are shared");
        let unshared = alone.read(data.path());
        assert_eq!(refused(&local, &unshared).await, "grant_overlap");
    }

    #[tokio::test]
    async fn a_connector_reaches_each_of_many_paths_it_is_granted() {
        let Some(local) = sandboxed() else {
            return;
        };
        let root = tempfile::tempdir().expect("a temporary directory");
        let elsewhere = tempfile::tempdir().expect("a temporary directory");
        let alone = scripted_in(elsewhere.path());
        let mut reference = alone;
        let mut readable = Vec::new();
        for index in 0..5 {
            let read = dir(root.path(), &format!("read-{index}"));
            std::fs::write(read.join("given"), "given").expect("it writes");
            readable.push(read.join("given"));
            reference = reference.read(read);
        }
        let write = dir(root.path(), "write");
        let reference = reference.write(&write);
        let reaching = serde_json::json!({ "readable": readable, "writes": write.join("made") });
        let source = local
            .writable(root.path())
            .source(&reference, &reaching)
            .await
            .expect("it starts");
        source.connector.check().await.expect("it reaches them all");
        assert!(write.join("made").exists());
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_grant_through_a_link_binds_what_it_led_to_when_placed_at_every_spawn() {
        let Some(local) = sandboxed() else {
            return;
        };
        let root = tempfile::tempdir().expect("a temporary directory");
        let elsewhere = tempfile::tempdir().expect("a temporary directory");
        let alone = scripted_in(elsewhere.path());
        let (a, b, c) = (
            dir(root.path(), "a"),
            dir(root.path(), "b"),
            dir(root.path(), "c"),
        );
        let link = a.join("link");
        std::os::unix::fs::symlink(&b, &link).expect("a link");
        let kills = Kills::new();
        let writing = serde_json::json!({ "writes": link.join("made") });
        let source = local
            .writable(root.path())
            .kills(&kills)
            .source(&alone.write(&link), &writing)
            .await
            .expect("it starts")
            .connector;
        source.check().await.expect("it writes");
        assert!(b.join("made").exists());
        // The link is pointed elsewhere, as a connector that may write `a` could, and the
        // connector is spawned again.
        std::fs::remove_file(b.join("made")).expect("removed");
        std::fs::remove_file(&link).expect("unlinked");
        std::os::unix::fs::symlink(&c, &link).expect("retargeted");
        kills.kill();
        let mut written = false;
        for _ in 0..200 {
            if source.check().await.is_ok() {
                written = true;
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        assert!(written, "the connector was never spawned again");
        assert!(b.join("made").exists(), "what was checked is what is bound");
        assert!(!c.join("made").exists(), "the link was followed again");
    }
}
