//! Source connectors: the traits authors implement and the engine-facing form the SDK builds.

#[cfg(feature = "certify")]
mod acknowledged;
#[cfg(feature = "certify")]
mod acknowledging;
mod adapter;
mod plan;
mod sent;
#[cfg(test)]
mod tests;

use std::future::Future;
use std::num::NonZeroUsize;

use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::catalog::{Catalog, InvalidCatalog, StreamSpec};
use crate::cursor::Cursor;
use crate::emitter::Emitter;
use crate::error::{ConnectorError, ConnectorErrorKind, Result};
use crate::exclusion::Exclusion;
use crate::id::{PartitionId, StreamName};
use crate::sink::PartitionSink;
use crate::spec::{BoxFuture, ConnectContext};
use crate::state::StreamState;

#[cfg(feature = "certify")]
pub use acknowledged::{AcknowledgedReader, Acknowledging};
#[cfg(feature = "certify")]
pub use acknowledging::{acknowledging_source_factory, acknowledging_source_factory_from};
pub use adapter::{source_factory, source_factory_from};
pub use plan::{InvalidPlan, Partition, PartitionPlan};
pub use sent::Sent;

/// A source connector, as its author writes it.
///
/// The `#[source(id = "...")]` attribute fills in `ID` and `VERSION`.
pub trait SourceConnector: Sized + Send + Sync + 'static {
    /// The connector's id, such as `io.example.tickets`.
    const ID: &'static str;
    /// The connector's version.
    const VERSION: &'static str;
    /// The configuration the connector accepts; its JSON Schema is published.
    type Config: DeserializeOwned + schemars::JsonSchema + Send;

    /// Whether the connector's streams tell where they stand outside the engine
    /// ([`ReadStream::acknowledged`]), which certification checks moves only in
    /// [`ReadStream::committed`]; `#[source(..., acknowledged)]` sets it.
    ///
    /// Certification tells such a source that a few checkpoints are committed, so it runs against
    /// a slot or consumer group of its own.
    const ACKNOWLEDGES: bool = false;

    /// Builds the connector's clients from its configuration.
    fn connect(
        config: Self::Config,
        context: &ConnectContext,
    ) -> impl Future<Output = Result<Self>> + Send;

    /// Verifies connectivity and permissions; must succeed exactly when reading can.
    fn check(&self) -> impl Future<Output = Result<()>> + Send;

    /// The streams the connector reads.
    fn streams(&self) -> Streams<Self>;

    /// The catalog; by default, the specs of [`SourceConnector::streams`].
    fn discover(&self) -> impl Future<Output = Result<Catalog>> + Send {
        let catalog = self
            .streams()
            .catalog()
            .map_err(|error| invalid_catalog(&error));
        async move { catalog }
    }
}

/// One stream of a source, with its own cursor type.
pub trait ReadStream<S: SourceConnector>: Send + Sync + 'static {
    /// The stream's resume position; `Default` is the start.
    type Cursor: Serialize + DeserializeOwned + Default + Send + Sync + 'static;

    /// The cursor's format version; bump it when the cursor's shape changes incompatibly.
    const CURSOR_VERSION: u16 = 1;

    /// The stream's name and read properties.
    fn spec(&self) -> StreamSpec;

    /// The partitions to read this run; by default one, [`Partition::single`], which never ends.
    fn partitions(
        &self,
        _source: &S,
        _state: &StreamState,
    ) -> impl Future<Output = Result<Vec<Partition>>> + Send {
        async { Ok(vec![Partition::single()]) }
    }

    /// The phase and partitions to read this run: by default the stream's current phase, and
    /// [`ReadStream::partitions`].
    ///
    /// A stream read in phases, as a CDC snapshot and then its changes, overrides this: once
    /// every partition of a phase is done, the next plan names the next phase and its partitions.
    /// A phase that ends, as a snapshot does, plans partitions that end, [`Partition::new`]: one
    /// that never ends, as [`Partition::single`], is never done.
    /// Where a phase's partitions start comes from `state` alone, never from what the source
    /// was told, which trails what landed after a crash before the telling: a start from there
    /// would land rows twice.
    fn plan(
        &self,
        source: &S,
        state: &StreamState,
    ) -> impl Future<Output = Result<PartitionPlan>> + Send {
        async move {
            self.partitions(source, state)
                .await
                .map(PartitionPlan::from)
        }
    }

    /// Reads one partition from `cursor`, pushing data and checkpoints to `out`.
    ///
    /// The cursor comes from the host. Once the read pushes data from it, or ends cleanly, the
    /// host may report it committed ([`committed`](Self::committed)), as it may any checkpoint
    /// the read sends. So a stream that acts on such a report refuses, before it pushes
    /// anything, a cursor it cannot have issued, as one beyond everything it holds
    /// ([`ConnectorError::cursor_unissued`](crate::ConnectorError::cursor_unissued)). And a
    /// stream that starts elsewhere than `cursor`, from a position it keeps itself, sends a
    /// checkpoint of where it starts before anything else: the host is then heard for that
    /// position, and not for `cursor`.
    ///
    /// A read that finishes a partition that ends says so: it ends with data pushed after its
    /// last checkpoint, and the engine records the partition done, with no cursor, and reads it
    /// no more. A read that ends at a checkpoint leaves its partition at that cursor, to be read
    /// from there again by the next plan that names it, as a table polled for new rows is. In a
    /// stream read incrementally, ending finished partitions at a checkpoint keeps a cursor for
    /// every partition the source ever planned, which grows stored state until commits are
    /// refused as `state_bytes_exceeded`; a full read's next cycle clears its partitions. Only a
    /// full read finishes a partition that never ends ([`Partition::unbounded`]), as a stream's
    /// one partition by default: read otherwise, data it pushes after its last checkpoint is read
    /// again by its next read, so an incremental read of it ends at a checkpoint to land its
    /// last rows. A full read that finishes one leaves no cursor past what it sealed, so a read
    /// of the stream that is not full then fails as the engine's `cursor_missing`, until a full
    /// read of it ends at a checkpoint; it can go on being read in full meanwhile. After a reset
    /// with its tables, every row lands only where the source ends each read that is not full on
    /// a checkpoint, since such a read of the partition lands only the rows before its last
    /// checkpoint. A stream read both ways ends its full reads at a checkpoint too. A read the
    /// engine asks to follow ([`Emitter::follows`]) keeps its cursor. An on-demand stream answers a barrier
    /// pending before its last push with a checkpoint before that push.
    fn read(
        &self,
        source: &S,
        partition: &Partition,
        cursor: Self::Cursor,
        out: &mut Emitter<Self::Cursor>,
    ) -> impl Future<Output = Result<()>> + Send;

    /// Called once `cursors` are committed; sources that acknowledge upstream (CDC) do it here.
    ///
    /// Each cursor is a checkpoint a read of its partition sent this host, or where the host's
    /// latest read of the partition started, which [`read`](Self::read) accepted: a served
    /// connector leaves anything else out of the report before this is called. A position may be
    /// reported more than once, and one older than the last: a stream never moves back for it.
    fn committed(
        &self,
        _source: &S,
        _cursors: &[(PartitionId, Self::Cursor)],
    ) -> impl Future<Output = Result<()>> + Send {
        async { Ok(()) }
    }

    /// Where the stream stands for `partition` outside the engine: the cursor it was last told
    /// is committed, as it keeps it beyond a connection (a replication slot's confirmed position,
    /// a consumer group's committed offset); none where it keeps none, or was never told.
    ///
    /// Only certification asks, where the connector says it tells
    /// ([`SourceConnector::ACKNOWLEDGES`]), to check that the position moves only in
    /// [`committed`](Self::committed), and asks from a connection of its own. A stream that tells
    /// answers the cursor `committed` was told as soon as that call returns: one that
    /// acknowledges in the background waits there until the position has moved.
    fn acknowledged(
        &self,
        _source: &S,
        _partition: &PartitionId,
    ) -> impl Future<Output = Result<Option<Self::Cursor>>> + Send {
        async { Ok(None) }
    }
}

/// The streams of a source; built by [`SourceConnector::streams`].
pub struct Streams<S> {
    streams: Vec<Box<dyn adapter::ErasedStream<S>>>,
}

impl<S: SourceConnector> Streams<S> {
    /// No streams.
    pub fn new() -> Self {
        Self {
            streams: Vec::new(),
        }
    }

    /// Adds `stream`.
    #[must_use]
    pub fn with<R: ReadStream<S>>(mut self, stream: R) -> Self {
        self.streams.push(Box::new(stream));
        self
    }

    /// The catalog of the streams' specs.
    pub fn catalog(&self) -> Result<Catalog, InvalidCatalog> {
        Catalog::new(self.streams.iter().map(|stream| stream.spec()).collect())
    }
}

impl<S: SourceConnector> Default for Streams<S> {
    fn default() -> Self {
        Self::new()
    }
}

impl<S> std::fmt::Debug for Streams<S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Streams")
            .field("count", &self.streams.len())
            .finish()
    }
}

/// What the engine asks one partition read for.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct ReadRequest {
    /// The stream.
    pub stream: StreamName,
    /// The partition.
    pub partition: Partition,
    /// Where to resume; `None` reads from the start.
    pub cursor: Option<Cursor>,
    /// Whether a read of an unbounded partition follows it once caught up, waiting for more
    /// until asked to stop; otherwise it returns once caught up to where the source stood when
    /// the read started.
    ///
    /// A bounded partition's read ignores it.
    pub follow: bool,
    /// The top-level columns the stream excludes, which the read may leave out of what it sends,
    /// as a database source leaves them out of its query: whatever it sends, the engine drops
    /// them.
    pub exclude: Exclusion,
}

impl ReadRequest {
    /// A read of `partition` of `stream` from `cursor`, which returns once caught up, of every
    /// column.
    pub fn new(stream: StreamName, partition: Partition, cursor: Option<Cursor>) -> Self {
        Self {
            stream,
            partition,
            cursor,
            follow: false,
            exclude: Exclusion::default(),
        }
    }

    /// This read, following an unbounded partition where `follow` says so.
    #[must_use]
    pub fn following(mut self, follow: bool) -> Self {
        self.follow = follow;
        self
    }

    /// This read, of a stream that excludes `exclusion`'s columns.
    #[must_use]
    pub fn excluding(mut self, exclusion: Exclusion) -> Self {
        self.exclude = exclusion;
        self
    }
}

/// A connected source, as the engine drives it; built by [`source_factory`].
pub trait Source: Send + Sync {
    /// Verifies connectivity and permissions.
    fn check(&self) -> BoxFuture<'_, Result<()>>;

    /// The catalog.
    fn discover(&self) -> BoxFuture<'_, Result<Catalog>>;

    /// The phase and partitions of `stream` to read, given its committed state.
    ///
    /// The engine may plan several of an attempt's streams at once, calling `plan` concurrently
    /// up to a fixed bound, so an implementation must allow concurrent calls.
    fn plan<'a>(
        &'a self,
        stream: &'a StreamName,
        state: &'a StreamState,
    ) -> BoxFuture<'a, Result<PartitionPlan>>;

    /// Reads one partition into `sink` until it is exhausted or stopped.
    ///
    /// A cursor the source cannot have issued is refused before anything is sent: the host of
    /// a read the source accepts may report where it started as committed.
    fn read(&self, request: ReadRequest, sink: PartitionSink) -> BoxFuture<'_, Result<()>>;

    /// Reports that `cursors` of `stream` are committed, each a checkpoint a read sent or where a
    /// read the source accepted started; the partitions whose cursors the source did not apply.
    ///
    /// A served source applies the cursors its host was sent or read from and names the others,
    /// each of which its partition has moved past (see [`Sent`]); in process every cursor applies.
    /// An error fails the report whole.
    fn committed<'a>(
        &'a self,
        stream: &'a StreamName,
        cursors: &'a [(PartitionId, Cursor)],
    ) -> BoxFuture<'a, Result<Vec<PartitionId>>>;

    /// The most calls into the source that may be in flight at once, a read each; none where
    /// nothing bounds them, as in process.
    ///
    /// The engine keeps within it: it makes one other call into the source at a time while it
    /// reads, so it reads fewer partitions at once than this, and refuses a run of a source that
    /// carries no more than that other call.
    fn max_calls(&self) -> Option<NonZeroUsize> {
        None
    }
}

/// Creates connected sources from JSON configuration.
pub trait SourceFactory: Send + Sync {
    /// The connector's identity and configuration schema.
    fn spec(&self) -> &crate::spec::ConnectorSpec;

    /// Validates `config` and connects.
    fn connect(
        &self,
        config: serde_json::Value,
        context: ConnectContext,
    ) -> BoxFuture<'_, Result<Box<dyn Source>>>;

    /// Whether the source tells where it stands outside the engine, for certification.
    fn acknowledges(&self) -> bool {
        false
    }

    /// Validates `config` and connects, with a reader of where the source stands outside the
    /// engine.
    ///
    /// # Errors
    ///
    /// An unsupported error when the source does not tell where it stands.
    #[cfg(feature = "certify")]
    fn connect_acknowledging(
        &self,
        config: serde_json::Value,
        context: ConnectContext,
    ) -> BoxFuture<'_, Result<Acknowledging>> {
        drop((config, context));
        Box::pin(async {
            Err(ConnectorError::new(
                ConnectorErrorKind::Unsupported,
                "this source does not tell where it stands outside the engine",
            )
            .with_code(ACKNOWLEDGED_CODE))
        })
    }
}

/// The code of the error a source refuses to tell where it stands with, where it does not.
pub const ACKNOWLEDGED_CODE: &str = "acknowledged";

fn invalid_catalog(error: &InvalidCatalog) -> ConnectorError {
    ConnectorError::new(ConnectorErrorKind::Internal, error.to_string())
}
