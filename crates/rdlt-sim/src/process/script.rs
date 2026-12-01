//! A played connector's process: what it serves and says, and how it ends.

use std::ffi::OsString;
use std::os::unix::process::ExitStatusExt as _;
use std::process::ExitStatus;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Weak};
use std::time::Duration;

use parking_lot::Mutex;
use rdlt_connector::serve::{Served, serve_connection};
use rdlt_connector::{
    BoxFuture, ConnectContext, ConnectorSpec, Destination, DestinationFactory, Source,
    SourceFactory,
};
use rdlt_host::limits::TAIL_BYTES;
use rdlt_host::{Ended, Played, Playing};
use tokio::io::{AsyncRead, AsyncReadExt as _, AsyncWrite, AsyncWriteExt as _, DuplexStream};
use tokio::sync::{Notify, mpsc};
use tokio::task::AbortHandle;
use tokio_util::sync::CancellationToken;

use super::Installed;
use crate::network::Serving;
use crate::rng::SplitMix64;

/// Bytes a played socket or standard stream holds before its writer waits, as a pipe's buffer.
const PIPE: usize = 64 * 1024;

/// Milliseconds: below how long a played socket takes to carry what was written to it.
const CARRYING: u64 = 4;

/// Bytes a played socket reads at once of what was written to it.
const READ: usize = 16 * 1024;

/// Reads a played socket holds on their way at once: what each read waits its while there while
/// those after it are read, as a socket's latency delays each message without slowing those behind
/// it, as many as a megabyte holds before the writer waits.
const ON_THEIR_WAY: usize = 64;

/// What the draws of how long a played socket takes to carry each write mix into its process's
/// seed: "carry" in ASCII.
const CARRIED: u64 = 0x0063_6172_7279;

/// What plays one side's processes, and what the simulation does to those still running.
pub(super) struct Script {
    rng: Mutex<SplitMix64>,
    /// What each process's draws of how long its socket carries a write take derive from, apart
    /// from `rng`, so the processes a seed played before draw as they did.
    carrying: u64,
    #[cfg(test)]
    first: u32,
    pids: AtomicU32,
    /// The source each process serves.
    serving: Serving,
    /// How the connector is installed, which says how each process describes its connectors.
    installed: Installed,
    /// The processes played, the latest last; those that ended are let go.
    playing: Mutex<Vec<Weak<Control>>>,
}

/// What the simulation does to one played process while it runs.
#[derive(Default)]
struct Control {
    stalled: Mutex<bool>,
    /// Wakes the relay once the stall ends.
    resumed: Notify,
    /// Ends the process as a connector that exits by itself does.
    ends: Notify,
}

impl Control {
    fn stall(&self, stalled: bool) {
        *self.stalled.lock() = stalled;
        if !stalled {
            self.resumed.notify_waiters();
        }
    }

    /// Resolves once the process is not stalled.
    async fn going(&self) {
        loop {
            let resumed = self.resumed.notified();
            tokio::pin!(resumed);
            resumed.as_mut().enable();
            if !*self.stalled.lock() {
                return;
            }
            resumed.await;
        }
    }
}

/// How one played process behaves, drawn as it starts.
struct Draws {
    /// Lines it writes to its standard output as it starts, more than the host logs at once.
    flood: u64,
    /// Whether it also says its canary at the end of a line longer than the host reads at once.
    long: bool,
    /// How long it takes to end once asked to stop.
    lingers: Duration,
}

impl Draws {
    fn draw(rng: &mut SplitMix64) -> Self {
        Self {
            flood: if rng.chance(125) {
                256 + rng.below(1024)
            } else {
                0
            },
            long: rng.chance(250),
            lingers: Duration::from_millis(rng.below(300)),
        }
    }
}

impl Script {
    /// Plays processes drawn from `seed`, their ids counted from `first`, each serving the source
    /// `serving` names and the simulated destination as a connector `installed` so serves them.
    pub(super) fn new(seed: u64, first: u32, serving: Serving, installed: Installed) -> Self {
        Self {
            rng: Mutex::new(SplitMix64::new(seed)),
            carrying: seed ^ CARRIED,
            #[cfg(test)]
            first,
            pids: AtomicU32::new(first),
            serving,
            installed,
            playing: Mutex::new(Vec::new()),
        }
    }

    /// How many processes it has played.
    #[cfg(test)]
    pub(super) fn played(&self) -> u32 {
        self.pids.load(Ordering::Relaxed) - self.first
    }

    /// Stalls every process still running, or lets them go on.
    pub(super) fn stall(&self, stalled: bool) {
        for control in self.running() {
            control.stall(stalled);
        }
    }

    /// Ends the latest process still running, as a connector that exits by itself.
    pub(super) fn end_latest(&self) {
        if let Some(control) = self.running().last() {
            control.ends.notify_one();
        }
    }

    fn running(&self) -> Vec<Arc<Control>> {
        let mut playing = self.playing.lock();
        playing.retain(|control| control.strong_count() > 0);
        playing.iter().filter_map(Weak::upgrade).collect()
    }

    /// Plays the process `playing` starts: the simulated connector, served on a socket whose
    /// other end the host is given.
    pub(super) fn play(&self, playing: Playing) -> Played {
        let draws = Draws::draw(&mut self.rng.lock());
        let id = self.pids.fetch_add(1, Ordering::Relaxed);
        let control = Arc::new(Control::default());
        self.playing.lock().push(Arc::downgrade(&control));
        let (socket, connector) = tokio::io::duplex(PIPE);
        let (served_end, serving_end) = tokio::io::duplex(PIPE);
        let (stdout, stdout_written) = tokio::io::duplex(PIPE);
        let (stderr, stderr_written) = tokio::io::duplex(PIPE);
        let exit = Arc::new(Ended::default());
        let (said, saying) = mpsc::unbounded_channel();
        let (source, destination) = self.installed.factories(self.serving);
        let source = Saying {
            inner: source,
            said: said.clone(),
        };
        let destination = Saying {
            inner: destination,
            said,
        };
        let served = Served::new()
            .with_source(Box::new(source))
            .with_destination(Box::new(destination));
        let limits = limits(&playing.args);
        let serving = tokio::spawn(serve_connection(Arc::new(served), serving_end, limits));
        let carrying = self.carrying ^ u64::from(id);
        let relaying = tokio::spawn(relay(connector, served_end, Arc::clone(&control), carrying));
        tokio::spawn(life(Life {
            playing,
            control,
            draws,
            serving: serving.abort_handle(),
            relaying: relaying.abort_handle(),
            stdout: stdout_written,
            stderr: stderr_written,
            saying,
            exited: Arc::clone(&exit),
        }));
        Played {
            id,
            socket: Box::new(socket),
            stdout: Box::new(stdout),
            stderr: Box::new(stderr),
            exit,
        }
    }
}

/// The limits a spawned connector serves within, as its arguments state them.
fn limits(args: &[OsString]) -> rdlt_wire::Limits {
    let state = args.iter().find_map(|arg| {
        let bytes = arg.to_str()?.strip_prefix("--max-state-bytes=")?;
        bytes.parse().ok()
    });
    match state {
        Some(state_bytes) => rdlt_wire::Limits {
            state_bytes,
            ..rdlt_wire::Limits::default()
        },
        None => rdlt_wire::Limits::default(),
    }
}

/// A simulated connector's factory that says, on its process's standard error, the canary its
/// configuration's `told.canary` resolved to, as a connector logging its configuration does.
struct Saying<F: ?Sized> {
    inner: Box<F>,
    said: mpsc::UnboundedSender<String>,
}

impl<F: ?Sized> Saying<F> {
    fn say(&self, config: &serde_json::Value) {
        let told = config
            .pointer("/told/canary")
            .and_then(serde_json::Value::as_str);
        if let Some(canary) = told {
            self.said.send(canary.to_owned()).ok();
        }
    }
}

impl SourceFactory for Saying<dyn SourceFactory> {
    fn spec(&self) -> &ConnectorSpec {
        self.inner.spec()
    }

    fn connect(
        &self,
        config: serde_json::Value,
        context: ConnectContext,
    ) -> BoxFuture<'_, rdlt_connector::Result<Box<dyn Source>>> {
        self.say(&config);
        self.inner.connect(config, context)
    }
}

impl DestinationFactory for Saying<dyn DestinationFactory> {
    fn spec(&self) -> &ConnectorSpec {
        self.inner.spec()
    }

    fn connect(
        &self,
        config: serde_json::Value,
        context: ConnectContext,
    ) -> BoxFuture<'_, rdlt_connector::Result<Box<dyn Destination>>> {
        self.say(&config);
        self.inner.connect(config, context)
    }
}

/// Carries what `from` reads to `to` until either ends, each read a while `latency` draws after it
/// was read, as a socket between processes takes, those after it read meanwhile, and held while
/// the process is stalled, as a stopped process reads and writes nothing more.
async fn carry(
    mut from: impl AsyncRead + Unpin,
    mut to: impl AsyncWrite + Unpin,
    control: &Control,
    mut latency: SplitMix64,
) {
    let (sending, mut arriving) = mpsc::channel::<(tokio::time::Instant, Vec<u8>)>(ON_THEIR_WAY);
    let reading = async move {
        let mut buffer = vec![0; READ];
        loop {
            control.going().await;
            let read = match from.read(&mut buffer).await {
                Ok(0) | Err(_) => break,
                Ok(read) => read,
            };
            let carried = Duration::from_millis(latency.below(CARRYING));
            let due = tokio::time::Instant::now() + carried;
            if sending.send((due, buffer[..read].to_vec())).await.is_err() {
                break;
            }
        }
    };
    let writing = async move {
        while let Some((due, read)) = arriving.recv().await {
            tokio::time::sleep_until(due).await;
            control.going().await;
            if to.write_all(&read).await.is_err() {
                break;
            }
        }
        to.shutdown().await.ok();
    };
    tokio::join!(reading, writing);
}

/// Carries bytes both ways between the connector's end of the host's socket and the served
/// connector, each way after the whiles drawn from `carrying`.
async fn relay(host: DuplexStream, served: DuplexStream, control: Arc<Control>, carrying: u64) {
    let (from_host, to_host) = tokio::io::split(host);
    let (from_served, to_served) = tokio::io::split(served);
    tokio::join!(
        carry(from_host, to_served, &control, SplitMix64::new(carrying)),
        carry(from_served, to_host, &control, SplitMix64::new(!carrying))
    );
}

/// A played process from its start to its end.
struct Life {
    playing: Playing,
    control: Arc<Control>,
    draws: Draws,
    serving: AbortHandle,
    relaying: AbortHandle,
    stdout: DuplexStream,
    stderr: DuplexStream,
    saying: mpsc::UnboundedReceiver<String>,
    exited: Arc<Ended<ExitStatus>>,
}

/// How a played process ended.
#[derive(Clone, Copy)]
enum End {
    Killed,
    Stopped,
    Exited,
}

impl End {
    /// The status a process that ended so is reaped with.
    fn status(self) -> ExitStatus {
        match self {
            // Killed by SIGKILL.
            Self::Killed => ExitStatus::from_raw(9),
            Self::Stopped => ExitStatus::from_raw(0),
            Self::Exited => ExitStatus::from_raw(3 << 8),
        }
    }
}

/// Resolves when `killed` is cancelled; never, where nothing may kill the process.
async fn killed(killed: Option<&CancellationToken>) {
    match killed {
        Some(killed) => killed.cancelled().await,
        None => std::future::pending().await,
    }
}

/// Says `canary` on `stderr`, at the end of a line as a connector logging its configuration
/// does, and where `long`, also where the host's read of a long line stops within it.
async fn say(stderr: &mut DuplexStream, canary: &str, long: bool) {
    let mut said = format!("configured with {canary}\n");
    if long {
        said.push_str(&"x".repeat(TAIL_BYTES - 3));
        said.push_str(canary);
        said.push('\n');
    }
    stderr.write_all(said.as_bytes()).await.ok();
}

async fn life(life: Life) {
    let Life {
        playing,
        control,
        draws,
        serving,
        relaying,
        mut stdout,
        mut stderr,
        mut saying,
        exited,
    } = life;
    for _ in 0..draws.flood {
        // A connector serves on its socket: the host logs what it writes here as a fault.
        if stdout
            .write_all(b"a connector's own noise\n")
            .await
            .is_err()
        {
            break;
        }
    }
    let (mut canary, mut listening) = (None::<String>, true);
    let end = loop {
        tokio::select! {
            biased;
            // A kill ends the process at once: each call it was answering ends with its
            // connection, a commit under way among them; a stop comes next.
            () = killed(playing.killed.as_ref()) => break End::Killed,
            () = playing.stopped.cancelled() => break End::Stopped,
            () = control.ends.notified() => break End::Exited,
            said = saying.recv(), if listening => match said {
                Some(said) => {
                    say(&mut stderr, &said, draws.long).await;
                    canary = Some(said);
                }
                None => listening = false,
            },
        }
    };
    match end {
        End::Killed => {}
        End::Stopped => tokio::time::sleep(draws.lingers).await,
        End::Exited => {
            let said = canary.as_deref().unwrap_or("nothing said");
            stderr
                .write_all(format!("exiting with {said}\n").as_bytes())
                .await
                .ok();
        }
    }
    serving.abort();
    relaying.abort();
    drop((stdout, stderr));
    exited.set(end.status());
}

#[cfg(test)]
mod tests;
