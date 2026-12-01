use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

use rdlt_wire::Limits;
use rdlt_wire::tonic::Request;
use rdlt_wire::v1::connector_server::Connector as _;
use tokio_util::sync::CancellationToken;

use super::Service;
use crate::catalog::Catalog;
use crate::cursor::Cursor;
use crate::destination::{Destination, DestinationFactory, OpenContext, OpenedSession};
use crate::error::Result;
use crate::id::{PartitionId, StreamName};
use crate::serve::Served;
use crate::serve::live::CountedSession;
use crate::sink::PartitionSink;
use crate::source::{PartitionPlan, ReadRequest, Sent, Source, SourceFactory};
use crate::spec::{BoxFuture, ConnectContext, ConnectorSpec};
use crate::state::StreamState;
use crate::wire::error;
use crate::wire::v1;
use crate::{Capabilities, ConnectorId, Epoch};

/// Bounds every wait of a test: an Open that hangs fails its test.
const WAIT: Duration = Duration::from_secs(60);

/// Sessions counted in `live` from the start of their open, which takes longer for each of three
/// opens in turn, and `peak` the most at once.
#[derive(Clone, Default)]
struct Counts {
    live: Arc<AtomicUsize>,
    peak: Arc<AtomicUsize>,
    opened: Arc<AtomicU64>,
}

struct Slow(Capabilities, Counts);

impl Destination for Slow {
    fn capabilities(&self) -> &Capabilities {
        &self.0
    }

    fn check(&self) -> BoxFuture<'_, Result<()>> {
        Box::pin(async { Ok(()) })
    }

    fn open<'a>(&'a self, _: &'a OpenContext) -> BoxFuture<'a, Result<OpenedSession>> {
        Box::pin(async move {
            let counts = &self.1;
            // What a destination opens for a session it holds while it opens it.
            let session = CountedSession::new(&counts.live, Duration::ZERO);
            let live = counts.live.load(Ordering::SeqCst);
            counts.peak.fetch_max(live, Ordering::SeqCst);
            let nth = counts.opened.fetch_add(1, Ordering::SeqCst);
            tokio::time::sleep(Duration::from_millis(10 * (nth % 3 + 1))).await;
            Ok(OpenedSession {
                session,
                epoch: Epoch(nth + 1),
                landed: None,
                state: Vec::new(),
                owned: Vec::new(),
            })
        })
    }
}

struct Factory(ConnectorSpec, Counts);

impl DestinationFactory for Factory {
    fn spec(&self) -> &ConnectorSpec {
        &self.0
    }

    fn connect(
        &self,
        _: serde_json::Value,
        _: ConnectContext,
    ) -> BoxFuture<'_, Result<Box<dyn Destination>>> {
        let slow = Slow(Capabilities::minimal(), self.1.clone());
        Box::pin(async move { Ok(Box::new(slow) as Box<dyn Destination>) })
    }
}

#[tokio::test(start_paused = true)]
async fn concurrent_opens_on_a_connection_never_hold_more_sessions_than_it_may() {
    let counts = Counts::default();
    let spec = ConnectorSpec {
        id: ConnectorId::parse("io.test.sessions").expect("a valid id"),
        version: "0.0.1".to_owned(),
        config_schema: serde_json::Value::Null,
    };
    let served = Served::new().with_destination(Box::new(Factory(spec, counts.clone())));
    let stopping = CancellationToken::new();
    let service = Arc::new(Service::new(
        Arc::new(served),
        Limits::default(),
        None,
        3,
        stopping,
    ));
    let handshake = v1::HandshakeRequest {
        role: v1::Role::Destination as i32,
        protocol_major: rdlt_wire::PROTOCOL_MAJOR,
        ..v1::HandshakeRequest::default()
    };
    service.agree(&handshake).expect("the handshake agrees");
    let configure = v1::ConfigureRequest {
        config_json: "{}".to_owned(),
    };
    service
        .connect(configure)
        .await
        .expect("the destination connects");
    let mut opens = tokio::task::JoinSet::new();
    for pipeline in 0..8 {
        let service = Arc::clone(&service);
        opens.spawn(async move {
            let request = v1::OpenRequest {
                pipeline: format!("pipeline-{pipeline}"),
            };
            let opened = service.open(Request::new(request)).await;
            opened.map(|opened| opened.into_inner().session)
        });
    }
    let mut ids = Vec::new();
    while let Some(opened) = tokio::time::timeout(WAIT, opens.join_next())
        .await
        .expect("every open ends")
    {
        ids.push(
            opened
                .expect("no open panics")
                .expect("every open succeeds"),
        );
    }
    ids.sort_unstable();
    assert_eq!(ids, (1..=8).collect::<Vec<u64>>());
    let peak = counts.peak.load(Ordering::SeqCst);
    assert!(
        peak <= 3,
        "{peak} sessions at once on a connection that holds three"
    );
    assert_eq!(counts.live.load(Ordering::SeqCst), 3);
}

/// An empty report, and one of a cursor no read sent.
fn reports() -> [v1::CommittedRequest; 2] {
    let cursor = v1::Cursor {
        version: 1,
        bytes: b"never sent".to_vec().into(),
    };
    let unknown = v1::CommittedCursor {
        partition: "p0".to_owned(),
        cursor: Some(cursor),
    };
    [Vec::new(), vec![unknown]].map(|cursors| v1::CommittedRequest {
        stream: Some(v1::StreamName {
            namespace: None,
            name: "orders".to_owned(),
        }),
        cursors,
    })
}

/// The code each of [`reports`] is refused with by `service`.
async fn refusals(service: &Service) -> Vec<Option<String>> {
    let mut codes = Vec::new();
    for report in reports() {
        let status = service
            .committed(Request::new(report))
            .await
            .expect_err("the report is refused");
        codes.push(error(&status, &|text| text).code().map(str::to_owned));
    }
    codes
}

#[tokio::test(start_paused = true)]
async fn a_report_holding_no_cursor_the_source_knows_is_refused_until_a_source_is_configured() {
    let spec = ConnectorSpec {
        id: ConnectorId::parse("io.test.sessions").expect("a valid id"),
        version: "0.0.1".to_owned(),
        config_schema: serde_json::Value::Null,
    };
    let served = Served::new().with_destination(Box::new(Factory(spec, Counts::default())));
    let service = Service::new(
        Arc::new(served),
        Limits::default(),
        None,
        3,
        CancellationToken::new(),
    );
    let codes = |code: &str| vec![Some(code.to_owned()); 2];
    assert_eq!(refusals(&service).await, codes("no_handshake"));
    let handshake = v1::HandshakeRequest {
        role: v1::Role::Destination as i32,
        protocol_major: rdlt_wire::PROTOCOL_MAJOR,
        ..v1::HandshakeRequest::default()
    };
    service.agree(&handshake).expect("the handshake agrees");
    assert_eq!(refusals(&service).await, codes("not_configured"));
    let configure = v1::ConfigureRequest {
        config_json: "{}".to_owned(),
    };
    service
        .connect(configure)
        .await
        .expect("the destination connects");
    // A destination's connection hears no report.
    assert_eq!(refusals(&service).await, codes("role"));
}

/// The cursors a source was told are committed.
type Told = Arc<parking_lot::Mutex<Vec<(PartitionId, Cursor)>>>;

/// A source that notes what it is told is committed, and applies it all.
struct Telling(Told);

impl Source for Telling {
    fn check(&self) -> BoxFuture<'_, Result<()>> {
        Box::pin(async { Ok(()) })
    }

    fn discover(&self) -> BoxFuture<'_, Result<Catalog>> {
        unreachable!("nothing discovers")
    }

    fn plan<'a>(
        &'a self,
        _: &'a StreamName,
        _: &'a StreamState,
    ) -> BoxFuture<'a, Result<PartitionPlan>> {
        unreachable!("nothing plans")
    }

    fn read(&self, _: ReadRequest, _: PartitionSink) -> BoxFuture<'_, Result<()>> {
        unreachable!("the test notes what reads would send")
    }

    fn committed<'a>(
        &'a self,
        _: &'a StreamName,
        cursors: &'a [(PartitionId, Cursor)],
    ) -> BoxFuture<'a, Result<Vec<PartitionId>>> {
        self.0.lock().extend_from_slice(cursors);
        Box::pin(async { Ok(Vec::new()) })
    }
}

struct TellingFactory(ConnectorSpec, Told);

impl SourceFactory for TellingFactory {
    fn spec(&self) -> &ConnectorSpec {
        &self.0
    }

    fn connect(
        &self,
        _: serde_json::Value,
        _: ConnectContext,
    ) -> BoxFuture<'_, Result<Box<dyn Source>>> {
        let telling = Telling(Arc::clone(&self.1));
        Box::pin(async move { Ok(Box::new(telling) as Box<dyn Source>) })
    }
}

/// A service with a [`Telling`] source connected, whose ring remembers `limit` checkpoints; what
/// it serves, and what the source is told is committed.
async fn telling(limit: usize) -> (Arc<Served>, Service, Told) {
    let told = Told::default();
    let spec = ConnectorSpec {
        id: ConnectorId::parse("io.test.ring").expect("a valid id"),
        version: "0.0.1".to_owned(),
        config_schema: serde_json::Value::Null,
    };
    let mut served = Served::new().with_source(Box::new(TellingFactory(spec, Arc::clone(&told))));
    served.sent = Sent::remembering(limit);
    let served = Arc::new(served);
    let stopping = CancellationToken::new();
    let service = Service::new(Arc::clone(&served), Limits::default(), None, 3, stopping);
    let handshake = v1::HandshakeRequest {
        role: v1::Role::Source as i32,
        protocol_major: rdlt_wire::PROTOCOL_MAJOR,
        ..v1::HandshakeRequest::default()
    };
    service.agree(&handshake).expect("the handshake agrees");
    let configure = v1::ConfigureRequest {
        config_json: "{}".to_owned(),
    };
    service
        .connect(configure)
        .await
        .expect("the source connects");
    (served, service, told)
}

/// The partitions `service` answers unsent of a report of `cursors` of the stream `orders`.
async fn unsent(service: &Service, cursors: &[(&PartitionId, &[u8])]) -> Vec<String> {
    let cursors = cursors
        .iter()
        .map(|(partition, position)| v1::CommittedCursor {
            partition: partition.as_str().to_owned(),
            cursor: Some(v1::Cursor {
                version: 1,
                bytes: position.to_vec().into(),
            }),
        })
        .collect();
    let report = v1::CommittedRequest {
        stream: Some(v1::StreamName {
            namespace: None,
            name: "orders".to_owned(),
        }),
        cursors,
    };
    let answered = service.committed(Request::new(report)).await;
    answered
        .expect("the report is answered")
        .into_inner()
        .unsent
}

#[tokio::test(start_paused = true)]
async fn a_report_outlasting_the_ring_applies_what_it_holds_and_answers_the_rest_unsent() {
    // A ring of two checkpoints, which one commit's busy partition outlasts.
    let (served, service, told) = telling(2).await;
    let stream = StreamName::new("orders").expect("a valid stream name");
    let (quiet, busy) = (
        PartitionId::parse("quiet").expect("a valid id"),
        PartitionId::parse("busy").expect("a valid id"),
    );
    let at = |position: &[u8]| Cursor::new(1, position).expect("a cursor");
    // The commit seals the quiet partition's checkpoint and the busy one's first; the busy
    // partition's reads send more checkpoints than the ring holds before the report.
    served.sent.note(None, &stream, &quiet, &at(b"q1"));
    for position in [b"b1", b"b2", b"b3", b"b4"] {
        served.sent.note(None, &stream, &busy, &at(position));
    }
    let sealed = unsent(&service, &[(&quiet, b"q1"), (&busy, b"b1")]).await;
    assert_eq!(sealed, ["busy"]);
    assert_eq!(*told.lock(), [(quiet.clone(), at(b"q1"))]);
    // The busy partition's newest checkpoint, which the next commit seals, is applied.
    assert!(unsent(&service, &[(&busy, b"b4")]).await.is_empty());
    assert_eq!(told.lock().last(), Some(&(busy, at(b"b4"))));
}
