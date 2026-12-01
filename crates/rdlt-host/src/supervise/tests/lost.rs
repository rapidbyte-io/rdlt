//! A lost connector's process, played, which is killed and seen to end before another starts.

use std::convert::Infallible;
use std::os::unix::fs::PermissionsExt as _;
use std::os::unix::process::ExitStatusExt as _;
use std::path::Path;
use std::process::ExitStatus;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use parking_lot::Mutex;
use rdlt_connector::serve::{Served, serve_connection};
use rdlt_connector::{ConnectorErrorKind, ConnectorId, Source, source_factory};
use rdlt_connector_reference::MemorySource;
use rdlt_testkit::cancel;
use tokio::io::{AsyncWriteExt as _, DuplexStream};
use tokio_util::sync::CancellationToken;

use crate::local::{Ended, LastWords, Local, Played};
use crate::provider::{ConnectorRef, Provider as _};
use crate::remote::{CONNECTOR_LOST, Options};

/// What befell the played processes, each named by the order it started in.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Event {
    Started(u32),
    Ended(u32),
}

/// How the first process played meets its kill.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Killed {
    /// It ends at once, as `SIGKILL` ends a process.
    Ends,
    /// It goes on, as a process the kernel holds does.
    Held,
}

/// Bounds each call of a test, far past any deadline it may meet.
const BOUND: Duration = Duration::from_secs(600);

/// A host whose every process serves the memory source, says which it is on its standard error,
/// and logs to `log` as it starts and as it ends: the first stalls once `stall` is cancelled and
/// meets its kill as `first` says, and none ends at a stop.
fn host(log: &Arc<Mutex<Vec<Event>>>, stall: &CancellationToken, first: Killed) -> Local {
    let started = AtomicU32::new(0);
    let (log, stall) = (Arc::clone(log), stall.clone());
    Local::trusting_binaries().played(move |playing| {
        let process = started.fetch_add(1, Ordering::Relaxed) + 1;
        log.lock().push(Event::Started(process));
        let (stalls, killed) = match process {
            1 => (stall.clone(), first),
            _ => (CancellationToken::new(), Killed::Ends),
        };
        let (socket, connector) = tokio::io::duplex(64 * 1024);
        let (stdout, _) = tokio::io::duplex(64);
        let (stderr, mut says) = tokio::io::duplex(64);
        let exit = Arc::new(Ended::default());
        let (log, exited) = (Arc::clone(&log), Arc::clone(&exit));
        tokio::spawn(async move {
            let said = format!("process {process} serves\n");
            says.write_all(said.as_bytes()).await.ok();
            drop(says);
            tokio::select! {
                biased;
                // A kill wins: the process ends with whatever it was answering.
                () = playing.killed.cancelled(), if killed == Killed::Ends => {}
                never = answering(connector, stalls) => match never {},
            }
            log.lock().push(Event::Ended(process));
            exited.set(ExitStatus::from_raw(9));
        });
        Ok(Played {
            id: process,
            socket: Box::new(socket),
            stdout: Box::new(stdout),
            stderr: Box::new(stderr),
            exit,
        })
    })
}

/// Serves the memory source on `socket` until `stall` is cancelled, then holds the socket and
/// answers nothing more, as a process stopped by `SIGSTOP` does.
async fn answering(socket: DuplexStream, stall: CancellationToken) -> Infallible {
    let served = Served::new().with_source(source_factory::<MemorySource>());
    let serving = serve_connection(Arc::new(served), socket, rdlt_wire::Limits::default());
    tokio::pin!(serving);
    tokio::select! {
        biased;
        // A stall wins: the connection is held as it is, unread.
        () = stall.cancelled() => {}
        _ = &mut serving => {}
    }
    std::future::pending().await
}

/// The memory source, placed by `local` from a binary in `directory`.
async fn placed(local: &Local, directory: &Path) -> Box<dyn Source> {
    let binary = directory.join("rdlt-connector-memory");
    std::fs::write(&binary, "played\n").expect("the binary is written");
    std::fs::set_permissions(&binary, std::fs::Permissions::from_mode(0o700))
        .expect("the binary is the user's alone");
    let id = ConnectorId::parse("io.rapidbyte.memory").expect("a valid id");
    let mut reference = ConnectorRef::new(id);
    reference.path = Some(binary);
    let config = serde_json::json!({ "streams": {} });
    let placing = local.source(&reference, &config);
    let placed = tokio::time::timeout(BOUND, placing).await.expect("bounded");
    placed.expect("the source is placed").connector
}

/// Stalls the first process, and waits past twice the host's patience, by when the host has lost
/// it.
async fn lost(stall: &CancellationToken) {
    stall.cancel();
    let options = Options::default();
    let patience = options.heartbeat.saturating_mul(options.missed.get());
    tokio::time::sleep(patience.saturating_mul(2)).await;
}

#[tokio::test(start_paused = true)]
async fn a_lost_connectors_process_is_killed_and_ends_before_the_next_starts() {
    let directory = tempfile::tempdir().expect("a temporary directory");
    let (log, stall) = (Arc::default(), CancellationToken::new());
    let local = host(&log, &stall, Killed::Ends);
    let source = placed(&local, directory.path()).await;
    let checked = tokio::time::timeout(BOUND, source.check()).await;
    checked.expect("bounded").expect("the first process serves");
    lost(&stall).await;
    let checked = tokio::time::timeout(BOUND, source.check()).await;
    checked.expect("bounded").expect("the next process serves");
    // The stalled process would answer the stop by lingering: only its kill ended it.
    assert_eq!(
        *log.lock(),
        [Event::Started(1), Event::Ended(1), Event::Started(2)]
    );
}

#[tokio::test(start_paused = true)]
async fn a_lost_connector_whose_process_goes_on_once_killed_is_not_started_again() {
    let directory = tempfile::tempdir().expect("a temporary directory");
    let (log, stall) = (Arc::default(), CancellationToken::new());
    let local = host(&log, &stall, Killed::Held);
    let source = placed(&local, directory.path()).await;
    let checked = tokio::time::timeout(BOUND, source.check()).await;
    checked.expect("bounded").expect("the first process serves");
    lost(&stall).await;
    // Each call kills it again, waits a while, and fails as a lost connector does, to be retried,
    // with what it last said.
    for _ in 0..2 {
        let checked = tokio::time::timeout(BOUND, source.check()).await;
        let error = checked.expect("bounded").expect_err("nothing serves");
        assert_eq!(error.kind(), ConnectorErrorKind::Transient, "{error}");
        assert_eq!(error.code(), Some(CONNECTOR_LOST), "{error}");
        let words = std::error::Error::source(&error)
            .and_then(|source| source.downcast_ref::<LastWords>())
            .unwrap_or_else(|| panic!("the error carries no last words: {error:?}"));
        assert_eq!(words.exit, None, "{words}");
        assert!(words.stderr.contains("process 1 serves"), "{words}");
    }
    assert_eq!(*log.lock(), [Event::Started(1)]);
}

/// A source placed on a played host, whose first process its host has lost.
struct Respawning {
    _directory: tempfile::TempDir,
    _local: Local,
    source: Box<dyn Source>,
    log: Arc<Mutex<Vec<Event>>>,
}

#[test]
fn a_lost_connectors_process_ends_before_the_next_starts_wherever_a_call_is_dropped() {
    let points = cancel::at_every_point(
        async || {
            let directory = tempfile::tempdir().expect("a temporary directory");
            let (log, stall) = (Arc::default(), CancellationToken::new());
            let local = host(&log, &stall, Killed::Ends);
            let source = placed(&local, directory.path()).await;
            let checked = tokio::time::timeout(BOUND, source.check()).await;
            checked.expect("bounded").expect("the first process serves");
            lost(&stall).await;
            Respawning {
                _directory: directory,
                _local: local,
                source,
                log,
            }
        },
        async |respawning: &mut Respawning| respawning.source.check().await,
        async |respawning: &mut Respawning, ended: cancel::Ended<rdlt_connector::Result<()>>| {
            if let cancel::Ended::Returned(checked) = ended {
                checked.expect("the next process serves");
            }
            let checked = tokio::time::timeout(BOUND, respawning.source.check()).await;
            checked
                .expect("bounded")
                .expect("a process serves the call made again");
            // Whatever the dropped call left, the first process ended before another started.
            let log = respawning.log.lock();
            let ended = log.iter().position(|event| *event == Event::Ended(1));
            let started = log.iter().position(|event| *event == Event::Started(2));
            assert!(
                ended
                    .zip(started)
                    .is_some_and(|(ended, started)| ended < started),
                "{log:?}"
            );
        },
    );
    assert!(points > 1, "{points} waits");
}
