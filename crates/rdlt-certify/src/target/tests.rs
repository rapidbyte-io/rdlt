use std::fs::{self, Permissions};
use std::io;
use std::os::unix::fs::PermissionsExt as _;
use std::path::PathBuf;
use std::time::Duration;

use rdlt_connector::ConnectorId;
use rdlt_connector::serve::Served;
use rdlt_connector::testing::Outcome;
use rdlt_connector::wire::v1;
use rdlt_host::{
    Confined, ConnectorRef, Launcher, Local, Options, ReadWindow, Redactions, Sandbox, SandboxError,
};
use rdlt_wire::Limits;
use rdlt_wire::prost::Message as _;
use rdlt_wire::tonic::{Code, Status};

use super::{BARRIER_FLOOR, KILL_FLOOR, Target};
use crate::connect::described;
use crate::protocol::Violation;

/// A sandbox that makes no launcher: a placement it would confine is refused before it is asked.
#[derive(Debug)]
struct Unlaunched;

impl Sandbox for Unlaunched {
    fn launcher(&self, _confined: &Confined<'_>) -> Result<Launcher, SandboxError> {
        Err(SandboxError::Unsupported)
    }

    fn programs(&self) -> Vec<PathBuf> {
        Vec::new()
    }

    fn links(&self) -> Vec<(PathBuf, PathBuf)> {
        Vec::new()
    }
}

#[test]
fn s_barrier_reads_a_frame_at_a_time_and_every_other_source_clause_as_the_engine_reads() {
    let served = || Target::served(Served::new());
    assert_eq!(served().connections().read_window, ReadWindow::Growing);
    let given = Options {
        heartbeat: Duration::from_secs(1),
        ..Options::default()
    };
    let fixed = Options {
        read_window: ReadWindow::Fixed,
        ..given
    };
    // Options of a certifier's own set every clause's credit but `S-BARRIER`'s and the kill
    // clauses', which stays as the certification grants it.
    for (target, options) in [
        (served(), Options::default()),
        (served().options(given), given),
        (served().options(fixed), fixed),
    ] {
        assert_eq!(target.connections(), options);
        let barriers = target.barriers_read();
        assert_eq!(barriers.heartbeat, options.heartbeat);
        let barriers = (barriers.read_floor, barriers.read_window);
        assert_eq!(barriers, (BARRIER_FLOOR, ReadWindow::Fixed));
        let killing = target.killing(&Limits::default());
        let killed = (killing.read_floor, killing.read_window);
        assert_eq!(killed, (KILL_FLOOR, ReadWindow::Growing));
    }
}

#[test]
fn an_error_a_connector_sends_is_scrubbed_of_what_it_was_sent_before_it_is_shown() {
    // Shown first, the run of spaces would be one, and the secret said escaped not found.
    let secret = "pass  \"w0rd\"";
    let redactions = Redactions::new();
    redactions.add(secret);
    let target = Target::served(Served::new()).redactions(redactions);
    let sent = v1::Error {
        kind: v1::ErrorKind::Auth as i32,
        message: format!("the password {secret:?} was refused\u{1b}[2J"),
        code: Some("auth".to_owned()),
        retry_after: None,
        limit: None,
        causes: Vec::new(),
    };
    let carried = Status::with_details(Code::Unauthenticated, "", sent.encode_to_vec().into());
    let shown = r#"the password "***" was refused\u{1b}[2J"#;
    assert_eq!(target.error(&carried).to_string(), shown);
    assert_eq!(target.decoded(sent).expect("it decodes").to_string(), shown);
    // A status with no error in its details shows the peer's message, scrubbed too.
    let said = Status::new(Code::Unavailable, format!("gone with {secret:?}"));
    let transport = target.error(&said).to_string();
    assert!(!transport.contains("w0rd"), "{transport}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_placement_refused_shows_the_words_of_the_check_that_refused_it_in_every_clause() {
    let directory = tempfile::tempdir().expect("a temporary directory");
    let script = directory.path().join("connector");
    fs::write(&script, "#!/bin/sh\nexit 0\n").expect("the script writes");
    fs::set_permissions(&script, Permissions::from_mode(0o755)).expect("the script is executable");
    // Grants may write where the connector's binary lies, so a writer there would choose what
    // runs: the guard refuses the placement, or, on a platform with no sandbox, the platform does.
    let local = Local::sandboxed(Unlaunched).writable(directory.path());
    let refused = if cfg!(target_os = "linux") {
        SandboxError::Guarded {
            path: directory.path().to_owned(),
        }
    } else {
        SandboxError::Unsupported
    };
    let id = ConnectorId::parse("test.refused").expect("a valid id");
    let target = Target::spawned(local, ConnectorRef::new(id).path(&script));
    let report = crate::certify_source(&target, serde_json::json!({})).await;
    assert!(!report.results.is_empty(), "{report}");
    for result in &report.results {
        let Outcome::Failed(reason) = &result.outcome else {
            panic!("{} did not fail: {report}", result.clause.id);
        };
        assert!(
            reason.contains(&refused.to_string()),
            "{}: {reason}",
            result.clause.id
        );
    }
    // A protocol clause's own connection shows it as whole.
    let Err(error) = target.client().await else {
        panic!("the placement is refused");
    };
    let violation = Violation::of(error);
    assert!(
        violation.0.contains(&refused.to_string()),
        "{}",
        violation.0
    );
}

#[tokio::test]
async fn a_connection_s_cause_is_shown_scrubbed_of_what_the_connector_was_sent() {
    let secret = "hunter2-reach";
    let redactions = Redactions::new();
    redactions.add(secret);
    let target = Target::connected(move || {
        Box::pin(async move { Err(io::Error::other(format!("refused {secret} at the door"))) })
    })
    .redactions(redactions);
    let Err(error) = target.client().await else {
        panic!("the connection is refused");
    };
    let shown = described(&error);
    assert!(!shown.contains(secret), "{shown}");
    assert!(shown.contains("refused *** at the door"), "{shown}");
    let violation = Violation::of(error);
    assert!(!violation.0.contains(secret), "{}", violation.0);
}
