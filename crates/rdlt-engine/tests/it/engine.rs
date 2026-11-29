use std::num::{NonZeroU16, NonZeroUsize};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use rdlt_connector::{Checkpointing, ConnectorErrorKind, Destination, ReadMode, TypeKind};
use rdlt_engine::{
    CommitPolicy, Cores, EngineConfig, ErrorKind, RetryPolicy, RunStatus, SchemaPolicy,
    SchemaSettings, StopMode, WriteMode, codes,
};

use crate::support::destinations::limited;
use crate::support::script::{
    Fault, Hang, Planning, PushKind, Script, ScriptStream, id, reconnect,
};
use crate::support::{
    commit_every, counting_engine, engine, engine_within, every_id, generator, memory, pipeline,
    published_ids, published_rows, retrying, stream, until,
};

fn ids(partitions: usize, rows: u64) -> Vec<i64> {
    let mut ids: Vec<i64> = (0..partitions)
        .flat_map(|partition| (0..rows).map(move |offset| id(partition, offset)))
        .collect();
    ids.sort_unstable();
    ids
}

#[tokio::test(start_paused = true)]
async fn a_run_publishes_every_row_once() {
    let source = generator(&[("orders", 1000, 4, 37)]).await;
    let destination = memory("every_row").await;
    let outcome = engine(commit_every(250))
        .run(
            pipeline("every-row", [stream("orders")]),
            source,
            destination,
        )
        .await;
    assert!(outcome.error.is_none(), "{:?}", outcome.error);
    assert_eq!(outcome.report.status, RunStatus::Succeeded);
    assert_eq!(published_ids("every_row", "orders"), every_id(1000));
    assert_eq!(outcome.report.rows, 1000);
    assert_eq!(outcome.report.streams["orders"].rows, 1000);
    assert!(outcome.report.streams["orders"].bytes >= outcome.report.rows * 8);
}

#[tokio::test(start_paused = true)]
async fn default_writers_are_one_per_core_the_env_declares() {
    use crate::support::destinations::counting;
    let unlimited = limited(memory("writers_per_core").await, |capabilities| {
        capabilities.max_parallel_writers = NonZeroU16::MAX;
    });
    let (destination, sessions) = counting(unlimited);
    let source = generator(&[("orders", 1000, 32, 37)]).await;
    let three = Cores::new(NonZeroUsize::new(3).expect("three is not zero"));
    let outcome = engine_within(EngineConfig::builder(), three)
        .run(
            pipeline("writers-per-core", [stream("orders")]),
            source,
            destination,
        )
        .await;
    assert_eq!(outcome.report.status, RunStatus::Succeeded);
    assert_eq!(sessions.opened.load(Ordering::SeqCst), 1);
    assert_eq!(sessions.writers.load(Ordering::SeqCst), 3);
}

#[tokio::test(start_paused = true)]
async fn an_incremental_run_reads_only_the_rows_added_since_the_last_run() {
    let (script, source) = Script::new(vec![ScriptStream::new("events", 2, 30, 7)])
        .connect("incremental")
        .await;
    let plan = pipeline(
        "incremental",
        [stream("events").read(ReadMode::Incremental)],
    );
    let engine = engine(commit_every(10));
    let first = engine
        .run(plan.clone(), source, memory("incremental").await)
        .await;
    assert_eq!(first.report.rows, 60);
    script.streams[0].grow(5);
    let second = engine
        .run(
            plan,
            reconnect("incremental").await,
            memory("incremental").await,
        )
        .await;
    assert_eq!(second.report.status, RunStatus::Succeeded);
    assert_eq!(second.report.rows, 10);
    assert_eq!(published_ids("incremental", "events"), ids(2, 35));
}

#[tokio::test(start_paused = true)]
async fn a_full_append_run_appends_a_fresh_copy_every_run() {
    let plan = pipeline("full-append", [stream("orders")]);
    let engine = engine(commit_every(100));
    for run in 1..=2 {
        let source = generator(&[("orders", 300, 3, 25)]).await;
        let outcome = engine
            .run(plan.clone(), source, memory("full_append").await)
            .await;
        assert_eq!(outcome.report.rows, 300);
        assert_eq!(published_rows("full_append", "orders"), 300 * run);
    }
}

#[tokio::test(start_paused = true)]
async fn a_replace_run_swaps_in_one_complete_copy() {
    let plan = pipeline("replace", [stream("orders").write(WriteMode::Replace)]);
    let engine = engine(commit_every(50));
    for _ in 0..2 {
        let source = generator(&[("orders", 400, 2, 30)]).await;
        let outcome = engine
            .run(plan.clone(), source, memory("replace").await)
            .await;
        assert_eq!(outcome.report.status, RunStatus::Succeeded);
        assert_eq!(outcome.report.streams["orders"].generations_swapped, 1);
        assert_eq!(published_ids("replace", "orders"), every_id(400));
    }
}

#[tokio::test(start_paused = true)]
async fn a_stopped_replace_keeps_its_rows_hidden_and_resumes_into_the_same_generation() {
    let mut stream_script = ScriptStream::new("orders", 2, 40, 5);
    stream_script.idle = true;
    let (script, source) = Script::new(vec![stream_script])
        .connect("stopped_replace")
        .await;
    let plan = pipeline(
        "stopped-replace",
        [stream("orders").write(WriteMode::Replace)],
    );
    let engine = engine(commit_every(20));
    let run = engine.run(plan.clone(), source, memory("stopped_replace").await);
    let control = run.control();
    let stop = async {
        until(|| script.acks.lock().len() >= 4).await;
        control.stop(StopMode::AfterCommit);
    };
    let (outcome, ()) = tokio::join!(run, stop);
    assert_eq!(outcome.report.status, RunStatus::Stopped);
    assert!(outcome.report.rows > 0);
    assert_eq!(
        published_rows("stopped_replace", "orders"),
        0,
        "the generation is hidden"
    );
    let mut done = ScriptStream::new("orders", 2, 40, 5);
    done.idle = false;
    let (resumed, source) = Script::new(vec![done])
        .connect("stopped_replace_done")
        .await;
    let second = engine
        .run(plan, source, memory("stopped_replace").await)
        .await;
    assert_eq!(second.report.status, RunStatus::Succeeded);
    // Into the same generation: only the rows the first run did not commit are read.
    let left = 80 - outcome.report.rows;
    assert_eq!(second.report.rows, left);
    assert_eq!(resumed.pushed.load(Ordering::SeqCst), left);
    assert_eq!(published_ids("stopped_replace", "orders"), ids(2, 40));
}

#[tokio::test(start_paused = true)]
async fn stopping_after_commit_commits_what_is_sealed_and_the_next_run_resumes_from_it() {
    let mut idle = ScriptStream::new("events", 1, 25, 5);
    idle.idle = true;
    let (script, source) = Script::new(vec![idle]).connect("stop_after").await;
    let plan = pipeline("stop-after", [stream("events").read(ReadMode::Incremental)]);
    let engine = engine(commit_every(1000));
    let run = engine.run(plan.clone(), source, memory("stop_after").await);
    let control = run.control();
    let stop = async {
        tokio::time::sleep(Duration::from_secs(1)).await;
        control.stop(StopMode::AfterCommit);
    };
    let (outcome, ()) = tokio::join!(run, stop);
    assert_eq!(outcome.report.status, RunStatus::Stopped);
    assert!(outcome.error.is_none(), "{:?}", outcome.error);
    assert_eq!(published_rows("stop_after", "events"), 25);
    assert_eq!(outcome.report.rows, 25);
    script.streams[0].idle_off();
    script.streams[0].grow(3);
    let outcome = engine
        .run(
            plan,
            reconnect("stop_after").await,
            memory("stop_after").await,
        )
        .await;
    assert_eq!(outcome.report.rows, 3);
    assert_eq!(published_ids("stop_after", "events"), ids(1, 28));
}

#[tokio::test(start_paused = true)]
async fn stopping_now_cancels_the_run_and_reports_what_committed() {
    let mut idle = ScriptStream::new("events", 1, 25, 5);
    idle.idle = true;
    let (script, source) = Script::new(vec![idle]).connect("stop_now").await;
    let plan = pipeline("stop-now", [stream("events").read(ReadMode::Incremental)]);
    let run = engine(commit_every(10)).run(plan, source, memory("stop_now").await);
    let control = run.control();
    let stop = async {
        until(|| !script.acks.lock().is_empty()).await;
        control.stop(StopMode::Now);
    };
    let (outcome, ()) = tokio::join!(run, stop);
    assert_eq!(outcome.report.status, RunStatus::Cancelled);
    assert_eq!(
        outcome.error.map(|error| error.kind()),
        Some(ErrorKind::Cancelled)
    );
    assert_eq!(
        usize::try_from(outcome.report.rows).unwrap(),
        published_rows("stop_now", "events")
    );
}

#[tokio::test(start_paused = true)]
async fn a_newer_run_fences_an_older_one() {
    let mut idle = ScriptStream::new("events", 1, 10, 5);
    idle.idle = true;
    let (script, source) = Script::new(vec![idle]).connect("fenced").await;
    let plan = pipeline("fenced", [stream("events").read(ReadMode::Incremental)]);
    let policy = CommitPolicy::new(Some(Duration::from_secs(1)), None, None).unwrap();
    let engine = engine(EngineConfig::builder().commit(policy).writers(1));
    let older = engine.run(plan.clone(), source, memory("fenced").await);
    let newer = async {
        until(|| !script.acks.lock().is_empty()).await;
        let newer = engine.run(
            plan.clone(),
            reconnect("fenced").await,
            memory("fenced").await,
        );
        let control = newer.control();
        let stop = async {
            // Once the newer run holds the pipeline, new rows make the older run commit.
            tokio::time::sleep(Duration::from_secs(2)).await;
            script.streams[0].grow(5);
            tokio::time::sleep(Duration::from_secs(10)).await;
            control.stop(StopMode::AfterCommit);
        };
        tokio::join!(newer, stop).0
    };
    let (older, newer) = tokio::join!(older, newer);
    assert_eq!(older.report.status, RunStatus::Failed);
    assert_eq!(
        older.error.map(|error| error.kind()),
        Some(ErrorKind::Fenced)
    );
    assert_eq!(newer.report.status, RunStatus::Stopped);
    assert_eq!(published_ids("fenced", "events"), ids(1, 15));
}

#[tokio::test(start_paused = true)]
async fn the_row_threshold_commits_as_sealed_rows_reach_it() {
    for batch in [10, 50] {
        let name = format!("threshold-{batch}");
        let (_, source) = Script::new(vec![ScriptStream::new("events", 1, 1_000, batch)])
            .connect(&name)
            .await;
        let plan = pipeline(&name, [stream("events")]);
        let outcome = engine(commit_every(100))
            .run(plan, source, memory(&name).await)
            .await;
        assert_eq!(outcome.report.rows, 1_000);
        // Each commit takes the seals that reached 100 rows: ten of them, at either batch.
        assert_eq!(
            outcome.report.counters.commits.size, 10,
            "batches of {batch}"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn the_source_hears_every_committed_cursor() {
    let (script, source) = Script::new(vec![ScriptStream::new("events", 2, 30, 10)])
        .connect("acks")
        .await;
    let plan = pipeline("acks", [stream("events").read(ReadMode::Incremental)]);
    engine(commit_every(10))
        .run(plan, source, memory("acks").await)
        .await;
    let acks = script.acks.lock().clone();
    for partition in ["p0", "p1"] {
        let offsets: Vec<u64> = acks
            .iter()
            .filter(|(stream, id, _)| stream == "events" && id == partition)
            .map(|(_, _, next)| *next)
            .collect();
        assert!(
            offsets.windows(2).all(|pair| pair[0] <= pair[1]),
            "{offsets:?}"
        );
        assert_eq!(offsets.last(), Some(&30), "{offsets:?}");
    }
}

#[tokio::test(start_paused = true)]
async fn naturally_checkpointing_partitions_are_never_asked_for_a_checkpoint() {
    let (script, source) = Script::new(vec![ScriptStream::new("events", 2, 50, 5)])
        .connect("natural")
        .await;
    let plan = pipeline("natural", [stream("events")]);
    let outcome = engine(commit_every(10))
        .run(plan, source, memory("natural").await)
        .await;
    assert_eq!(outcome.report.rows, 100);
    assert!(!script.asked.load(Ordering::SeqCst));
}

#[tokio::test(start_paused = true)]
async fn on_demand_partitions_checkpoint_when_a_commit_asks() {
    let mut on_demand = ScriptStream::new("events", 1, 60, 5);
    on_demand.checkpointing = Checkpointing::OnDemand;
    on_demand.final_checkpoint = false;
    on_demand.idle = true;
    let (script, source) = Script::new(vec![on_demand]).connect("on_demand").await;
    let plan = pipeline("on-demand", [stream("events").read(ReadMode::Incremental)]);
    let run = engine(commit_every(10)).run(plan, source, memory("on_demand").await);
    let control = run.control();
    let stop = async {
        until(|| !script.acks.lock().is_empty()).await;
        control.stop(StopMode::AfterCommit);
    };
    let (outcome, ()) = tokio::join!(run, stop);
    assert!(script.asked.load(Ordering::SeqCst));
    assert_eq!(outcome.report.status, RunStatus::Stopped);
    assert_eq!(published_ids("on_demand", "events"), ids(1, 60));
}

#[tokio::test(start_paused = true)]
async fn partitions_read_no_more_at_once_than_configured() {
    let (script, source) = Script::new(vec![ScriptStream::new("events", 6, 20, 2)])
        .connect("slots")
        .await;
    let plan = pipeline("slots", [stream("events")]);
    let config = commit_every(10).partitions(2);
    let outcome = engine(config)
        .run(plan, source, memory("slots").await)
        .await;
    assert_eq!(outcome.report.rows, 120);
    assert!(script.peak_reading.load(Ordering::SeqCst) <= 2);
}

#[tokio::test(start_paused = true)]
async fn an_empty_stream_succeeds_and_commits_its_state() {
    let (_, source) = Script::new(vec![ScriptStream::new("events", 2, 0, 5)])
        .connect("empty")
        .await;
    let plan = pipeline("empty", [stream("events").read(ReadMode::Incremental)]);
    let outcome = engine(commit_every(10))
        .run(plan, source, memory("empty").await)
        .await;
    assert_eq!(outcome.report.status, RunStatus::Succeeded);
    assert_eq!(outcome.report.rows, 0);
    assert_eq!(outcome.report.commits, 1);
}

#[tokio::test(start_paused = true)]
async fn streams_the_run_cannot_load_are_configuration_errors() {
    let (_, source) = Script::new(vec![ScriptStream::new("events", 1, 5, 5)])
        .connect("unknown")
        .await;
    let engine = engine(commit_every(10));
    let unknown = engine
        .run(
            pipeline("unknown", [stream("missing")]),
            source,
            memory("unknown").await,
        )
        .await;
    let (_, source) = Script::new(vec![ScriptStream::new("events", 1, 5, 5)])
        .connect("keyless")
        .await;
    let keyless = engine
        .run(
            pipeline("keyless", [stream("events").write(WriteMode::Merge)]),
            source,
            memory("keyless").await,
        )
        .await;
    let generator_source = generator(&[("orders", 5, 1, 5)]).await;
    let incremental = engine
        .run(
            pipeline("unreadable", [stream("orders").read(ReadMode::Incremental)]),
            generator_source,
            memory("unreadable").await,
        )
        .await;
    let no_replace = limited(memory("no_replace").await, |caps| {
        caps.write_modes.replace = false;
    });
    let unwritable = engine
        .run(
            pipeline("unwritable", [stream("orders").write(WriteMode::Replace)]),
            generator(&[("orders", 5, 1, 5)]).await,
            no_replace,
        )
        .await;
    for (outcome, code) in [
        (unknown, codes::STREAM_NOT_FOUND),
        (keyless, codes::MERGE_KEY_MISSING),
        (incremental, codes::READ_MODE_UNSUPPORTED),
        (unwritable, codes::WRITE_MODE_UNSUPPORTED),
    ] {
        let error = outcome.error.expect("the run fails");
        assert_eq!(error.kind(), ErrorKind::Config);
        assert_eq!(error.code(), Some(code));
        assert!(error.stream().is_some());
        assert_eq!(
            outcome.report.attempts.len(),
            1,
            "configuration errors are not retried"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn a_frozen_table_refuses_other_types_and_takes_nulls() {
    for (kind, name, code) in [
        (
            PushKind::WrongType,
            "wrong_type",
            Some(codes::SCHEMA_FROZEN),
        ),
        (PushKind::Nulls, "nulls", None),
    ] {
        let mut bad = ScriptStream::new("events", 1, 5, 5);
        bad.push = kind;
        let (_, source) = Script::new(vec![bad]).connect(name).await;
        let outcome = engine(commit_every(10))
            .run(
                pipeline(name.replace('_', "-").as_str(), [frozen("events")]),
                source,
                memory(name).await,
            )
            .await;
        assert_eq!(outcome.error.and_then(|error| error.code()), code, "{name}");
        let loaded = if code.is_some() { 0 } else { 5 };
        assert_eq!(published_rows(name, "events"), loaded, "{name}");
    }
}

/// `name` under the freeze policy.
fn frozen(name: &str) -> rdlt_engine::StreamPlan {
    stream(name).schema(SchemaSettings::new().policy(SchemaPolicy::Freeze))
}

#[tokio::test(start_paused = true)]
async fn a_schema_error_ends_the_run_while_the_source_waits_without_emitting() {
    let mut bad = ScriptStream::new("events", 1, 5, 5);
    bad.push = PushKind::WrongType;
    bad.checkpoint_every = 1000;
    bad.final_checkpoint = false;
    bad.hang = Hang::AtEnd;
    let (_, source) = Script::new(vec![bad]).connect("waiting_bad").await;
    let outcome = engine(commit_every(10))
        .run(
            pipeline("waiting-bad", [frozen("events")]),
            source,
            memory("waiting_bad").await,
        )
        .await;
    let error = outcome.error.expect("the run fails");
    assert_eq!(error.code(), Some(codes::SCHEMA_FROZEN));
}

#[tokio::test(start_paused = true)]
async fn json_pushes_load_the_same_rows_as_arrow() {
    let mut json = ScriptStream::new("events", 2, 23, 5);
    json.push = PushKind::Json;
    let (_, source) = Script::new(vec![json]).connect("json").await;
    let outcome = engine(commit_every(10))
        .run(
            pipeline("json", [stream("events")]),
            source,
            memory("json").await,
        )
        .await;
    assert_eq!(
        outcome.report.status,
        RunStatus::Succeeded,
        "{:?}",
        outcome.error
    );
    assert_eq!(published_ids("json", "events"), ids(2, 23));
}

#[tokio::test(start_paused = true)]
async fn json_pushes_waiting_past_the_latency_are_written_without_a_checkpoint() {
    let mut idle = ScriptStream::new("events", 1, 5, 5);
    idle.push = PushKind::Json;
    idle.idle = true;
    idle.checkpointing = Checkpointing::OnDemand;
    let (_, source) = Script::new(vec![idle]).connect("latency").await;
    let engine = engine(commit_every(5));
    let run = engine.run(
        pipeline("latency", [stream("events")]),
        source,
        memory("latency").await,
    );
    let control = run.control();
    // Stopping raises a barrier that would write the rows too, so they must commit before it.
    let stop = async {
        let committed = tokio::time::timeout(
            Duration::from_secs(3),
            until(|| published_rows("latency", "events") == 5),
        )
        .await;
        control.stop(StopMode::AfterCommit);
        committed.is_ok()
    };
    let (outcome, committed) = tokio::join!(run, stop);
    assert!(committed, "the rows committed before the stop");
    assert_eq!(
        outcome.report.status,
        RunStatus::Stopped,
        "{:?}",
        outcome.error
    );
    assert_eq!(published_ids("latency", "events"), ids(1, 5));
}

#[tokio::test(start_paused = true)]
async fn a_transient_failure_is_retried_and_the_run_completes() {
    let fault = Fault {
        batch: 3,
        kind: ConnectorErrorKind::Transient,
        retry_after: None,
    };
    let (_, source) = Script::new(vec![ScriptStream::new("events", 1, 50, 5)])
        .fail(fault)
        .connect("transient")
        .await;
    let plan = pipeline("transient", [stream("events").read(ReadMode::Incremental)]);
    let outcome = engine(retrying(3))
        .run(plan, source, memory("transient").await)
        .await;
    assert_eq!(outcome.report.status, RunStatus::Succeeded);
    assert_eq!(outcome.report.attempts.len(), 2);
    assert_eq!(
        outcome.report.attempts[0]
            .error
            .as_ref()
            .map(|error| error.kind),
        Some(ErrorKind::Source)
    );
    assert_eq!(published_ids("transient", "events"), ids(1, 50));
}

#[tokio::test(start_paused = true)]
async fn a_rate_limited_attempt_waits_as_long_as_it_is_asked() {
    let fault = Fault {
        batch: 1,
        kind: ConnectorErrorKind::RateLimited,
        retry_after: Some(Duration::from_secs(90)),
    };
    let (_, source) = Script::new(vec![ScriptStream::new("events", 1, 10, 5)])
        .fail(fault)
        .connect("rate_limited")
        .await;
    let plan = pipeline("rate-limited", [stream("events")]);
    let retry = RetryPolicy::default().max_attempts(3);
    let outcome = engine(commit_every(10).retry(retry))
        .run(plan, source, memory("rate_limited").await)
        .await;
    assert_eq!(outcome.report.status, RunStatus::Succeeded);
    assert_eq!(outcome.report.attempts.len(), 2);
    let elapsed = outcome.report.elapsed;
    assert!(elapsed >= Duration::from_secs(90), "{elapsed:?}");
}

#[tokio::test(start_paused = true)]
async fn a_rate_limited_attempt_waits_no_longer_than_the_policy_s_longest_delay() {
    let fault = Fault {
        batch: 1,
        kind: ConnectorErrorKind::RateLimited,
        retry_after: Some(Duration::from_hours(8_760)),
    };
    let (_, source) = Script::new(vec![ScriptStream::new("events", 1, 10, 5)])
        .fail(fault)
        .connect("rate_limited_long")
        .await;
    let plan = pipeline("rate-limited-long", [stream("events")]);
    let retry = RetryPolicy::default()
        .max_attempts(3)
        .max_delay(Duration::from_secs(60));
    let outcome = engine(commit_every(5).retry(retry))
        .run(plan, source, memory("rate_limited_long").await)
        .await;
    assert_eq!(outcome.report.status, RunStatus::Succeeded);
    let elapsed = outcome.report.elapsed;
    assert!(elapsed >= Duration::from_secs(60), "{elapsed:?}");
    assert!(elapsed < Duration::from_secs(120), "{elapsed:?}");
}

#[tokio::test(start_paused = true)]
async fn a_data_failure_is_not_retried() {
    let fault = Fault {
        batch: 2,
        kind: ConnectorErrorKind::Data,
        retry_after: None,
    };
    let (_, source) = Script::new(vec![ScriptStream::new("events", 1, 50, 5)])
        .fail(fault)
        .connect("data_failure")
        .await;
    let outcome = engine(retrying(5))
        .run(
            pipeline("data-failure", [stream("events")]),
            source,
            memory("data_failure").await,
        )
        .await;
    assert_eq!(outcome.report.status, RunStatus::Failed);
    assert_eq!(outcome.report.attempts.len(), 1);
    assert_eq!(
        outcome.error.map(|error| error.kind()),
        Some(ErrorKind::Source)
    );
}

#[tokio::test(start_paused = true)]
async fn retries_stop_after_the_last_attempt() {
    let script = (1..=10).fold(
        Script::new(vec![ScriptStream::new("events", 1, 50, 5)]),
        |script, batch| {
            script.fail(Fault {
                batch,
                kind: ConnectorErrorKind::Transient,
                retry_after: None,
            })
        },
    );
    let (_, source) = script.connect("exhausted").await;
    let config = retrying(3).commit(CommitPolicy::new(None, Some(1000), None).unwrap());
    let outcome = engine(config)
        .run(
            pipeline("exhausted", [stream("events")]),
            source,
            memory("exhausted").await,
        )
        .await;
    assert_eq!(outcome.report.status, RunStatus::Failed);
    assert_eq!(outcome.report.attempts.len(), 3);
    assert!(outcome.error.is_some_and(|error| error.is_retryable()));
}

#[tokio::test(start_paused = true)]
async fn a_connector_that_panics_fails_the_run_rather_than_its_caller() {
    use crate::support::destinations::{Step, failing};
    let name = "panic-open";
    let script = Script::new(vec![ScriptStream::new("events", 1, 20, 5)]);
    let (_, source) = script.connect(name).await;
    let retry = RetryPolicy::default().max_attempts(1);
    let destination = failing(memory(name).await, Step::PanicOnOpen);
    let outcome = engine(commit_every(10).retry(retry))
        .run(pipeline(name, [stream("events")]), source, destination)
        .await;
    assert_eq!(outcome.report.status, RunStatus::Failed);
    let error = outcome.error.expect("the attempt fails");
    assert_eq!(error.kind(), ErrorKind::Internal);
}

#[tokio::test(start_paused = true)]
async fn a_failure_at_any_step_of_an_attempt_names_its_side() {
    use crate::support::destinations::{Step, failing};
    let run = |destination, script: Script, name: &'static str| async move {
        let (_, source) = script.connect(name).await;
        let retry = RetryPolicy::default().max_attempts(1);
        engine(commit_every(10).retry(retry))
            .run(
                pipeline(name, [stream("events").read(ReadMode::Incremental)]),
                source,
                destination,
            )
            .await
    };
    let events = || Script::new(vec![ScriptStream::new("events", 1, 20, 5)]);
    for (step, name) in [
        (Step::Open, "fail-open"),
        (Step::CreateTable, "fail-create"),
        (Step::Writer, "fail-writer"),
        (Step::Commit, "fail-commit"),
    ] {
        let outcome = run(failing(memory(name).await, step), events(), name).await;
        let error = outcome.error.expect("the attempt fails");
        assert_eq!(error.kind(), ErrorKind::Destination, "{step:?}");
        assert!(error.is_retryable(), "{step:?}");
        assert_eq!(outcome.report.rows, 0, "{step:?}");
    }
    let mut discover = events();
    discover.fail_discover = true;
    let mut plan = events();
    plan.planning = Planning::Fails;
    let mut ack = events();
    ack.fail_ack = true;
    let discovered = run(memory("fail-discover").await, discover, "fail-discover").await;
    assert_eq!(
        discovered
            .error
            .as_ref()
            .map(|error| (error.kind(), error.is_retryable())),
        Some((ErrorKind::Source, true))
    );
    let planned = run(memory("fail-plan").await, plan, "fail-plan").await;
    let planned = planned.error.expect("planning fails");
    assert_eq!(
        (planned.kind(), planned.is_retryable()),
        (ErrorKind::Source, false)
    );
    assert!(planned.stream().is_some());
    let acknowledged = run(memory("fail-ack").await, ack, "fail-ack").await;
    let error = acknowledged.error.expect("acknowledging fails");
    assert_eq!(error.kind(), ErrorKind::Source);
    assert!(error.stream().is_some());
    assert!(
        acknowledged.report.rows > 0,
        "the commit landed before the acknowledgement failed"
    );
}

#[tokio::test(start_paused = true)]
async fn every_failed_attempt_closes_the_session_it_opened() {
    use crate::support::destinations::{Step, counting, failing};
    for (step, name) in [
        (Step::CreateTable, "closed-create"),
        (Step::Writer, "closed-writer"),
        (Step::Commit, "closed-commit"),
        (Step::StallWrites, "closed-stall"),
        (Step::GarbleState, "closed-state"),
        (Step::EpochPastColumn, "closed-epoch"),
    ] {
        let (destination, sessions) = counting(failing(memory(name).await, step));
        let (_, source) = Script::new(vec![ScriptStream::new("events", 1, 20, 5)])
            .connect(name)
            .await;
        let config = retrying(2).connector_wait(Duration::from_secs(60));
        let outcome = engine(config)
            .run(
                pipeline(name, [stream("events").read(ReadMode::Incremental)]),
                source,
                destination,
            )
            .await;
        assert_eq!(outcome.report.status, RunStatus::Failed, "{step:?}");
        let opened = sessions.opened.load(Ordering::SeqCst);
        assert!(opened >= 1, "{step:?}");
        assert_eq!(sessions.closed.load(Ordering::SeqCst), opened, "{step:?}");
    }
}

#[tokio::test(start_paused = true)]
async fn an_open_at_an_epoch_no_load_column_holds_fails_the_run_typed() {
    use crate::support::destinations::{Step, failing};
    let (_, source) = Script::new(vec![ScriptStream::new("events", 1, 20, 5)])
        .connect("past_epoch")
        .await;
    let outcome = engine(retrying(2))
        .run(
            pipeline("past-epoch", [stream("events").read(ReadMode::Incremental)]),
            source,
            failing(memory("past_epoch").await, Step::EpochPastColumn),
        )
        .await;
    assert_eq!(outcome.report.status, RunStatus::Failed);
    let error = outcome.error.expect("the run failed");
    assert_eq!(
        (error.kind(), error.code()),
        (ErrorKind::Destination, Some(codes::STATE_INVALID))
    );
    assert_eq!(outcome.report.attempts.len(), 1, "no retry mends it");
}

#[tokio::test(start_paused = true)]
async fn a_failed_attempt_waits_for_its_close_no_longer_than_the_close_wait() {
    use crate::support::destinations::{Step, failing};
    let (_, source) = Script::new(vec![ScriptStream::new("events", 1, 20, 5)])
        .connect("stuck_close")
        .await;
    let started = tokio::time::Instant::now();
    let outcome = engine(retrying(2))
        .run(
            pipeline(
                "stuck-close",
                [stream("events").read(ReadMode::Incremental)],
            ),
            source,
            failing(memory("stuck_close").await, Step::StallClose),
        )
        .await;
    assert_eq!(outcome.report.status, RunStatus::Failed);
    let elapsed = started.elapsed();
    // Two closes of a minute each, not two of the connector wait.
    assert!(elapsed >= Duration::from_secs(120), "{elapsed:?}");
    assert!(elapsed < Duration::from_secs(180), "{elapsed:?}");
}

#[tokio::test(start_paused = true)]
async fn a_stopped_partition_commits_only_up_to_its_last_checkpoint() {
    let mut sparse = ScriptStream::new("events", 1, 15, 5);
    sparse.checkpoint_every = 2;
    sparse.final_checkpoint = false;
    sparse.idle = true;
    let (script, source) = Script::new(vec![sparse]).connect("stopped_tail").await;
    let plan = pipeline(
        "stopped-tail",
        [stream("events").read(ReadMode::Incremental)],
    );
    let engine = engine(commit_every(1000));
    let run = engine.run(plan.clone(), source, memory("stopped_tail").await);
    let control = run.control();
    let stop = async {
        tokio::time::sleep(Duration::from_secs(1)).await;
        control.stop(StopMode::AfterCommit);
    };
    let (outcome, ()) = tokio::join!(run, stop);
    assert_eq!(outcome.report.status, RunStatus::Stopped);
    assert_eq!(
        published_ids("stopped_tail", "events"),
        ids(1, 10),
        "the tail after the checkpoint waits"
    );
    script.streams[0].idle_off();
    script.streams[0].grow(5);
    let outcome = engine
        .run(
            plan,
            reconnect("stopped_tail").await,
            memory("stopped_tail").await,
        )
        .await;
    assert_eq!(outcome.report.status, RunStatus::Succeeded);
    assert_eq!(published_ids("stopped_tail", "events"), ids(1, 20));
}

#[tokio::test(start_paused = true)]
async fn an_incremental_partition_that_starts_empty_reads_rows_added_later() {
    let mut empty = ScriptStream::new("events", 1, 0, 5);
    empty.final_checkpoint = false;
    let (script, source) = Script::new(vec![empty]).connect("starts_empty").await;
    let plan = pipeline(
        "starts-empty",
        [stream("events").read(ReadMode::Incremental)],
    );
    let engine = engine(commit_every(10));
    let first = engine
        .run(plan.clone(), source, memory("starts_empty").await)
        .await;
    assert_eq!(
        (first.report.status, first.report.rows),
        (RunStatus::Succeeded, 0)
    );
    script.streams[0].grow(7);
    let second = engine
        .run(
            plan,
            reconnect("starts_empty").await,
            memory("starts_empty").await,
        )
        .await;
    assert_eq!(second.report.rows, 7);
    assert_eq!(published_ids("starts_empty", "events"), ids(1, 7));
}

#[tokio::test(start_paused = true)]
async fn stopping_does_not_start_partitions_still_waiting_for_a_read_slot() {
    let mut queued = ScriptStream::new("events", 8, 10, 5);
    queued.idle = true;
    let (script, source) = Script::new(vec![queued]).connect("queued").await;
    let plan = pipeline("queued", [stream("events").read(ReadMode::Incremental)]);
    let run = engine(commit_every(10).partitions(1)).run(plan, source, memory("queued").await);
    let control = run.control();
    let stop = async {
        until(|| !script.acks.lock().is_empty()).await;
        control.stop(StopMode::AfterCommit);
    };
    let (outcome, ()) = tokio::join!(run, stop);
    assert_eq!(outcome.report.status, RunStatus::Stopped);
    assert_eq!(
        script.reads.load(Ordering::SeqCst),
        1,
        "queued partitions never start"
    );
}

#[tokio::test(start_paused = true)]
async fn a_lost_final_commit_response_never_loads_a_full_read_twice() {
    use crate::support::destinations::{Step, failing};
    let source = generator(&[("orders", 300, 3, 25)]).await;
    let destination = failing(memory("lost_response").await, Step::LoseResponse);
    let plan = pipeline("lost-response", [stream("orders")]);
    let config = retrying(3).commit(CommitPolicy::new(None, Some(1_000_000), None).unwrap());
    let outcome = engine(config).run(plan, source, destination).await;
    assert_eq!(outcome.report.status, RunStatus::Succeeded);
    assert_eq!(outcome.report.attempts.len(), 2);
    assert_eq!(published_ids("lost_response", "orders"), every_id(300));
}

#[tokio::test(start_paused = true)]
async fn a_retry_never_reads_again_a_stream_its_run_completed() {
    let script = Script::new(vec![ScriptStream::new("orders", 2, 20, 5)]);
    script.limited_acks.store(1, Ordering::SeqCst);
    let (_, source) = script.connect("completed_once").await;
    let plan = pipeline("completed-once", [stream("orders")]);
    let engine =
        engine(retrying(3).commit(CommitPolicy::new(None, Some(1_000_000), None).unwrap()));
    let first = engine.run(plan.clone(), source, memory("completed_once").await);
    let second = async {
        // The first run's only commit has landed, and its acknowledgement is rate limited for a
        // minute; meanwhile a second run reads the stream in full, as its own copy.
        until(|| published_rows("completed_once", "orders") == 40).await;
        let source = reconnect("completed_once").await;
        engine
            .run(plan.clone(), source, memory("completed_once").await)
            .await
    };
    let (first, second) = tokio::join!(first, second);
    assert_eq!(second.report.status, RunStatus::Succeeded);
    assert_eq!(first.report.status, RunStatus::Succeeded);
    assert_eq!(first.report.attempts.len(), 2);
    assert_eq!(
        published_rows("completed_once", "orders"),
        80,
        "one copy per run"
    );
}

#[tokio::test(start_paused = true)]
async fn a_lost_commit_still_counts_when_the_next_attempt_fails_to_open() {
    use crate::support::destinations::{Step, failing};
    let (_, source) = Script::new(vec![ScriptStream::new("events", 1, 40, 5)])
        .connect("lost_then_open")
        .await;
    let destination = failing(memory("lost_then_open").await, Step::LoseResponseThenOpen);
    let plan = pipeline(
        "lost-then-open",
        [stream("events").read(ReadMode::Incremental)],
    );
    let outcome = engine(retrying(3)).run(plan, source, destination).await;
    assert_eq!(outcome.report.status, RunStatus::Succeeded);
    assert_eq!(outcome.report.attempts.len(), 3);
    assert!(
        outcome.report.attempts[0].rows > 0,
        "the lost commit belongs to the first attempt"
    );
    let published = u64::try_from(published_rows("lost_then_open", "events")).unwrap();
    assert_eq!((outcome.report.rows, published), (40, 40));
}

#[tokio::test(start_paused = true)]
async fn a_commit_whose_response_was_lost_still_counts_in_the_report() {
    use crate::support::destinations::{Step, failing};
    let (_, source) = Script::new(vec![ScriptStream::new("events", 1, 40, 5)])
        .connect("lost_count")
        .await;
    let destination = failing(memory("lost_count").await, Step::LoseResponse);
    let plan = pipeline("lost-count", [stream("events").read(ReadMode::Incremental)]);
    let outcome = engine(retrying(3)).run(plan, source, destination).await;
    assert_eq!(outcome.report.status, RunStatus::Succeeded);
    assert_eq!(outcome.report.attempts.len(), 2);
    assert!(
        outcome.report.attempts[0].rows > 0,
        "the lost commit belongs to the first attempt"
    );
    let published = u64::try_from(published_rows("lost_count", "events")).unwrap();
    assert_eq!((outcome.report.rows, published), (40, 40));
    assert_eq!(outcome.report.streams["events"].rows, 40);
}

/// The compute jobs a run of five batches of Arrow, each checkpointed on its own, gave its pool
/// on the way to `destination`.
async fn lowering_jobs(name: &str, destination: Arc<dyn Destination>) -> usize {
    let (_, source) = Script::new(vec![ScriptStream::new("events", 1, 25, 5)])
        .connect(name)
        .await;
    let (engine, jobs) = counting_engine(commit_every(1000));
    let outcome = engine
        .run(pipeline(name, [stream("events")]), source, destination)
        .await;
    assert_eq!(
        outcome.report.status,
        RunStatus::Succeeded,
        "{:?}",
        outcome.error
    );
    assert_eq!(outcome.report.rows, 25);
    jobs.load(Ordering::SeqCst)
}

#[tokio::test(start_paused = true)]
async fn plain_arrow_batches_are_cut_and_lowered_where_they_are_read() {
    // The load's first piece builds its constant columns on the pool; the others copy nothing.
    let destination = memory("lowered_where_read").await;
    assert_eq!(lowering_jobs("lowered-where-read", destination).await, 1);
}

#[tokio::test(start_paused = true)]
async fn batches_whose_columns_convert_are_lowered_on_the_pool() {
    // A destination storing no 64-bit integer as it is stores each as its text.
    let textual = limited(memory("lowered_on_the_pool").await, |capabilities| {
        capabilities.types.remove(&TypeKind::Int64);
    });
    assert_eq!(lowering_jobs("lowered-on-the-pool", textual).await, 5);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_run_of_plain_arrow_wakes_a_pool_of_a_thread_a_core_once_a_load() {
    // Forty batches, each checkpointed on its own, beside a pool of four threads: the load's
    // first lowering builds its constant columns there, and nothing else reaches the pool.
    let (_, source) = Script::new(vec![ScriptStream::new("events", 1, 200, 5)])
        .connect("pool_asleep")
        .await;
    let four = Cores::new(NonZeroUsize::new(4).expect("four is not zero"));
    let run = engine_within(commit_every(1000), four).run(
        pipeline("pool-asleep", [stream("events")]),
        source,
        memory("pool_asleep").await,
    );
    // On the real clock: a run that hangs fails the test rather than holding it.
    let outcome = tokio::time::timeout(Duration::from_secs(60), run)
        .await
        .expect("the run ends");
    assert_eq!(
        outcome.report.status,
        RunStatus::Succeeded,
        "{:?}",
        outcome.error
    );
    assert_eq!(outcome.report.rows, 200);
    assert_eq!(outcome.report.counters.pool.jobs, 1);
}

#[tokio::test(start_paused = true)]
async fn a_plan_naming_a_partition_twice_fails_its_stream_before_anything_is_read() {
    let mut script = Script::new(vec![ScriptStream::new("events", 1, 30, 7)]);
    script.planning = Planning::Twice;
    let (script, source) = script.connect("plan_twice").await;
    let plan = pipeline("plan-twice", [stream("events").read(ReadMode::Incremental)]);
    let outcome = engine(commit_every(10))
        .run(plan, source, memory("plan_twice").await)
        .await;
    assert_eq!(outcome.report.status, RunStatus::Failed);
    let error = outcome.error.expect("the run failed");
    assert_eq!(
        (error.kind(), error.code(), error.is_retryable()),
        (ErrorKind::Source, Some(codes::PLAN_INVALID), false)
    );
    assert_eq!(script.reads.load(Ordering::SeqCst), 0);
    assert_eq!(outcome.report.rows, 0);
}

#[tokio::test(start_paused = true)]
async fn a_destination_whose_identifier_rules_pass_their_limits_is_refused() {
    let destination = limited(memory("rules_beyond").await, |capabilities| {
        capabilities.identifiers.reserved_table_prefixes = [String::new()].into();
    });
    let (_, source) = Script::new(vec![ScriptStream::new("events", 1, 10, 5)])
        .connect("rules_beyond")
        .await;
    let plan = pipeline("rules-beyond", [stream("events")]);
    let outcome = engine(commit_every(10))
        .run(plan, source, destination)
        .await;
    assert_eq!(outcome.report.status, RunStatus::Failed);
    let error = outcome.error.expect("the run failed");
    assert_eq!(
        (error.kind(), error.code(), error.is_retryable()),
        (
            ErrorKind::Destination,
            Some(codes::CAPABILITIES_INVALID),
            false
        )
    );
}

#[tokio::test(start_paused = true)]
async fn streams_are_planned_together_a_bounded_number_at_once() {
    // Twenty streams whose plans take a second each: sixteen at once, they take two seconds,
    // where one after another took twenty.
    let names: Vec<String> = (0..20).map(|index| format!("s{index}")).take(20).collect();
    let streams = names
        .iter()
        .map(|name| {
            let mut slow = ScriptStream::new(name, 1, 5, 5);
            slow.plan_wait = Duration::from_secs(1);
            slow
        })
        .take(names.len())
        .collect();
    let (_, source) = Script::new(streams).connect("planned_together").await;
    let started = tokio::time::Instant::now();
    let outcome = engine(commit_every(1000))
        .run(
            pipeline("planned-together", names.iter().map(|name| stream(name))),
            source,
            memory("planned_together").await,
        )
        .await;
    assert_eq!(
        outcome.report.status,
        RunStatus::Succeeded,
        "{:?}",
        outcome.error
    );
    let took = started.elapsed();
    assert!(
        took >= Duration::from_secs(2) && took < Duration::from_secs(3),
        "{took:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn an_earlier_streams_failed_plan_wins_over_a_later_one_failing_sooner() {
    let mut first = ScriptStream::new("first", 1, 5, 5);
    first.plan_wait = Duration::from_secs(2);
    let mut script = Script::new(vec![first, ScriptStream::new("second", 1, 5, 5)]);
    script.planning = Planning::Fails;
    let (_, source) = script.connect("plan_order").await;
    let outcome = engine(commit_every(10))
        .run(
            pipeline("plan-order", [stream("first"), stream("second")]),
            source,
            memory("plan_order").await,
        )
        .await;
    let error = outcome.error.expect("planning fails");
    assert_eq!(
        error.stream().map(ToString::to_string).as_deref(),
        Some("first"),
        "{error:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn no_stream_is_planned_in_a_run_a_stream_s_check_refuses() {
    // Neither the stream before the refused one, nor the refused one, nor those after it.
    let streams = vec![
        ScriptStream::new("good", 1, 5, 5),
        ScriptStream::new("refused", 1, 5, 5),
        ScriptStream::new("after", 1, 5, 5),
    ];
    let (script, source) = Script::new(streams).connect("refused_unplanned").await;
    let outcome = engine(commit_every(10))
        .run(
            pipeline(
                "refused-unplanned",
                [
                    stream("good"),
                    stream("refused").read(ReadMode::Cdc),
                    stream("after"),
                ],
            ),
            source,
            memory("refused_unplanned").await,
        )
        .await;
    let error = outcome.error.expect("the run fails");
    assert_eq!(
        error.code(),
        Some(codes::READ_MODE_UNSUPPORTED),
        "{error:?}"
    );
    let plans: Vec<usize> = script
        .streams
        .iter()
        .map(|stream| stream.plans.load(Ordering::SeqCst))
        .take(3)
        .collect();
    assert_eq!(plans, [0, 0, 0]);
}

#[tokio::test(start_paused = true)]
async fn a_later_streams_check_refuses_the_run_before_an_earlier_stream_is_planned() {
    let mut script = Script::new(vec![
        ScriptStream::new("first", 1, 5, 5),
        ScriptStream::new("refused", 1, 5, 5),
    ]);
    script.planning = Planning::Fails;
    let (_, source) = script.connect("plan_before_refusal").await;
    let outcome = engine(commit_every(10))
        .run(
            pipeline(
                "plan-before-refusal",
                [stream("first"), stream("refused").read(ReadMode::Cdc)],
            ),
            source,
            memory("plan_before_refusal").await,
        )
        .await;
    // The checks refuse it before any plan is made, so the first stream's plan never fails.
    let error = outcome.error.expect("the run is refused");
    assert_eq!(
        (
            error.stream().map(ToString::to_string).as_deref(),
            error.code()
        ),
        (Some("refused"), Some(codes::READ_MODE_UNSUPPORTED)),
        "{error:?}"
    );
}
