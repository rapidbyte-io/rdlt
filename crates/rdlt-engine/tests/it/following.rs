//! Following runs as the engine keeps their books: read slots, partitions read again, and the stop
//! that precedes a deadline.

use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use rdlt_connector::{
    BoxFuture, Catalog, ConnectContext, Cursor, PartitionId, PartitionPlan, PartitionSink,
    ReadMode, ReadRequest, Source, SourceEvent, StreamName, StreamState, partition_channel,
    source_factory,
};
use rdlt_connector_reference::LogSource;
use rdlt_engine::{CommitPolicy, EngineConfig, EngineConfigBuilder, RunStatus, StopMode, Until};
use serde_json::{Value, json};

use crate::support::{engine, memory, pipeline, published_json, stream};

/// The log source, shaped as each test needs.
#[derive(Default)]
struct Shaped {
    inner: Option<Arc<dyn Source>>,
    /// Holds the end of partition p0's first read this long.
    lag: Option<Duration>,
    /// Holds the end of every read this long.
    hold: Option<Duration>,
    lagged: AtomicBool,
    /// A partition whose reads send no checkpoint.
    withheld: Option<&'static str>,
    /// Whether each plan names the phase it plans, which is what state records, as a phased
    /// source's do.
    naming: bool,
    reading: AtomicUsize,
    busiest: AtomicUsize,
}

impl Shaped {
    fn inner(&self) -> &Arc<dyn Source> {
        self.inner.as_ref().expect("a shaped source wraps one")
    }

    /// Forwards what `request`'s read sends to `sink`, but its checkpoints, until the engine asks
    /// the read to stop: dropping the feed then ends the inner read.
    async fn withholding(
        &self,
        request: ReadRequest,
        mut sink: PartitionSink,
    ) -> rdlt_connector::Result<()> {
        let (inner, mut feed) = partition_channel(NonZeroUsize::new(64).expect("not zero"));
        let forwarding = async move {
            loop {
                let event = tokio::select! {
                    biased;
                    () = sink.stopped() => break,
                    event = feed.recv() => event,
                };
                let Some(event) = event else {
                    break;
                };
                if !matches!(event, SourceEvent::Checkpoint { .. }) {
                    sink.send(event).await?;
                }
            }
            Ok::<(), rdlt_connector::ConnectorError>(())
        };
        let (read, forwarded) = tokio::join!(self.inner().read(request, inner), forwarding);
        read.and(forwarded)
    }
}

impl Source for Shaped {
    fn check(&self) -> BoxFuture<'_, rdlt_connector::Result<()>> {
        self.inner().check()
    }

    fn discover(&self) -> BoxFuture<'_, rdlt_connector::Result<Catalog>> {
        self.inner().discover()
    }

    fn plan<'a>(
        &'a self,
        stream: &'a StreamName,
        state: &'a StreamState,
    ) -> BoxFuture<'a, rdlt_connector::Result<PartitionPlan>> {
        Box::pin(async move {
            let mut plan = self.inner().plan(stream, state).await?;
            if self.naming {
                plan.phase = state.phase;
            }
            Ok(plan)
        })
    }

    fn committed<'a>(
        &'a self,
        stream: &'a StreamName,
        cursors: &'a [(PartitionId, Cursor)],
    ) -> BoxFuture<'a, rdlt_connector::Result<Vec<PartitionId>>> {
        self.inner().committed(stream, cursors)
    }

    fn read(
        &self,
        request: ReadRequest,
        sink: PartitionSink,
    ) -> BoxFuture<'_, rdlt_connector::Result<()>> {
        Box::pin(async move {
            let now = self.reading.fetch_add(1, Ordering::SeqCst) + 1;
            self.busiest.fetch_max(now, Ordering::SeqCst);
            let id = request.partition.id().as_str().to_owned();
            let read = if self.withheld == Some(id.as_str()) {
                self.withholding(request, sink).await
            } else {
                self.inner().read(request, sink).await
            };
            if let Some(lag) = self.lag
                && id == "p0"
                && !self.lagged.swap(true, Ordering::SeqCst)
            {
                tokio::time::sleep(lag).await;
            }
            if let Some(hold) = self.hold {
                tokio::time::sleep(hold).await;
            }
            self.reading.fetch_sub(1, Ordering::SeqCst);
            read
        })
    }
}

async fn log(group: &str, stream: &Value) -> Arc<dyn Source> {
    logs(group, &json!([stream])).await
}

/// A log of the streams `streams` lists, keeping its offsets in `group`.
async fn logs(group: &str, streams: &Value) -> Arc<dyn Source> {
    let config = json!({ "seed": 5, "group": group, "streams": streams });
    let source = source_factory::<LogSource>()
        .connect(config, ConnectContext::new())
        .await
        .expect("the log connects");
    Arc::from(source)
}

fn following(commit_every: Duration) -> EngineConfigBuilder {
    let every = CommitPolicy::new(Some(commit_every), None, None).expect("an interval is valid");
    EngineConfig::builder()
        .writers(2)
        .barrier_wait(Duration::from_millis(100))
        .replan(Duration::from_millis(200))
        .commit(every)
}

/// The offsets each of `partitions` partitions published to `table` in `store`, sorted.
fn offsets(store: &str, table: &str, partitions: u32) -> Vec<Vec<u64>> {
    let rows = published_json(store, table);
    (0..partitions)
        .map(|index| {
            let partition = format!("p{index}");
            let mut offsets: Vec<u64> = rows
                .iter()
                .filter(|row| row["partition"] == partition.as_str())
                .map(|row| row["offset"].as_u64().expect("an offset"))
                .collect();
            offsets.sort_unstable();
            offsets
        })
        .collect()
}

/// Asserts each partition published every offset from 0 once, and returns how many each did.
fn contiguous(store: &str, partitions: u32) -> Vec<u64> {
    offsets(store, "events", partitions)
        .into_iter()
        .enumerate()
        .map(|(index, offsets)| {
            let count = u64::try_from(offsets.len()).expect("a count");
            assert_eq!(offsets, (0..count).collect::<Vec<_>>(), "p{index}");
            count
        })
        .collect()
}

fn incremental() -> rdlt_engine::StreamPlan {
    stream("events").read(ReadMode::Incremental)
}

#[tokio::test(start_paused = true)]
async fn a_following_run_reads_bounded_partitions_no_more_at_once_than_it_has_slots() {
    let stream = json!({
        "name": "events", "partitions": 6, "messages": 3, "per_second": 4, "bounded": true,
    });
    let shaped = Arc::new(Shaped {
        inner: Some(log("slotted", &stream).await),
        hold: Some(Duration::from_millis(50)),
        ..Shaped::default()
    });
    let plan = pipeline("slotted", [incremental()]).with_until(Until::For(Duration::from_secs(2)));
    let source = Arc::clone(&shaped) as Arc<dyn Source>;
    let outcome = engine(following(Duration::from_millis(100)).partitions(2))
        .run(plan, source, memory("slotted").await)
        .await;
    assert_eq!(
        outcome.report.status,
        RunStatus::Succeeded,
        "{:?}",
        outcome.error
    );
    assert!(shaped.busiest.load(Ordering::SeqCst) <= 2);
    assert!(contiguous("slotted", 6).iter().all(|count| *count >= 3));
    // Four of the six first reads wait for one of the two slots.
    assert!(outcome.report.counters.waits.reads.count >= 4);
}

#[tokio::test(start_paused = true)]
async fn a_partition_read_again_while_another_s_end_waits_to_commit_loads_each_message_once() {
    // p0's first read ends five seconds late, after one commit and before the next: p1 is read
    // again meanwhile, while p0's end waits in the coordinator.
    let stream = json!({
        "name": "events", "partitions": 2, "messages": 4, "per_second": 2, "bounded": true,
    });
    let shaped = Arc::new(Shaped {
        inner: Some(log("lagging", &stream).await),
        lag: Some(Duration::from_millis(5100)),
        ..Shaped::default()
    });
    let plan = pipeline("lagging", [incremental()]).with_until(Until::For(Duration::from_secs(12)));
    let outcome = engine(following(Duration::from_secs(5)))
        .run(plan, shaped, memory("lagging").await)
        .await;
    assert_eq!(
        outcome.report.status,
        RunStatus::Succeeded,
        "{:?}",
        outcome.error
    );
    let counts = contiguous("lagging", 2);
    assert!(counts.iter().all(|count| *count > 4), "{counts:?}");
}

#[tokio::test(start_paused = true)]
async fn a_following_run_starts_partitions_a_source_adds_to_plans_naming_their_phase() {
    let stream = json!({
        "name": "events", "partitions": 1, "messages": 4,
        "partitions_later": 2, "later_after_ms": 500,
    });
    let shaped = Arc::new(Shaped {
        inner: Some(log("named", &stream).await),
        naming: true,
        ..Shaped::default()
    });
    let plan = pipeline("named", [incremental()]).with_until(Until::For(Duration::from_secs(2)));
    let outcome = engine(following(Duration::from_millis(100)))
        .run(plan, shaped, memory("named").await)
        .await;
    assert_eq!(
        outcome.report.status,
        RunStatus::Succeeded,
        "{:?}",
        outcome.error
    );
    assert_eq!(contiguous("named", 3), [4, 4, 4]);
}

#[tokio::test(start_paused = true)]
async fn a_following_run_stopped_before_its_deadline_is_stopped() {
    let stream = json!({ "name": "events", "partitions": 1, "messages": 3, "per_second": 2 });
    let source = log("stopped_early", &stream).await;
    let plan =
        pipeline("stopped_early", [incremental()]).with_until(Until::For(Duration::from_secs(10)));
    let run = engine(following(Duration::from_millis(100))).run(
        plan,
        source,
        memory("stopped_early").await,
    );
    let control = run.control();
    let stop = async {
        tokio::time::sleep(Duration::from_secs(1)).await;
        control.stop(StopMode::AfterCommit);
    };
    let (outcome, ()) = tokio::join!(run, stop);
    assert_eq!(
        outcome.report.status,
        RunStatus::Stopped,
        "{:?}",
        outcome.error
    );
}

#[tokio::test(start_paused = true)]
async fn a_plan_that_swaps_followed_partitions_at_every_place_waits_for_the_stopped_read_s_place() {
    // Four partitions leave three places for followed reads, all held. At once stream `a` loses
    // its p1 and stream `b` gains one, and `a`'s stopped read holds its place a second longer.
    let streams = json!([
        {
            "name": "a", "partitions": 2, "messages": 2,
            "partitions_retired": 1, "retired_after_ms": 500,
        },
        {
            "name": "b", "partitions": 1, "messages": 2,
            "partitions_later": 1, "later_after_ms": 500,
        },
    ]);
    let shaped = Arc::new(Shaped {
        inner: Some(logs("swapped", &streams).await),
        hold: Some(Duration::from_secs(1)),
        ..Shaped::default()
    });
    let streams = ["a", "b"].map(|name| stream(name).read(ReadMode::Incremental));
    let plan = pipeline("swapped", streams).with_until(Until::For(Duration::from_secs(3)));
    let outcome = engine(following(Duration::from_millis(100)).partitions(4))
        .run(plan, shaped, memory("swapped").await)
        .await;
    assert_eq!(
        outcome.report.status,
        RunStatus::Succeeded,
        "{:?}",
        outcome.error
    );
    assert_eq!(offsets("swapped", "b", 2), [vec![0, 1], vec![0, 1]]);
}
