//! Planning an attempt's streams together: the partitions they read at once are held to the
//! limit as their plans arrive, before any table changes.

use std::sync::atomic::Ordering;

use rdlt_engine::{ErrorKind, RunStatus, codes};

use crate::support::hooked::{At, hooked, noting};
use crate::support::script::{Script, ScriptStream};
use crate::support::{commit_every, engine, memory, pipeline, stream};

#[tokio::test(start_paused = true)]
async fn streams_whose_plans_pass_the_partition_limit_together_change_no_table_nor_plan_on() {
    // The plans at once are sixteen: those of the first pass the limit together, and no plan
    // starts after them.
    const STREAMS: usize = 40;
    const PARTITIONS: usize = 1_100;
    let names: Vec<String> = (0..STREAMS).map(|index| format!("s{index}")).collect();
    let streams = names.iter().map(|name| {
        let mut scripted = ScriptStream::new(name, PARTITIONS, 1, 1);
        scripted.declares_schema = true;
        scripted
    });
    let (script, source) = Script::new(streams.collect())
        .connect("planned_past_the_limit")
        .await;
    let (hook, changed) = noting();
    let destination = hooked(memory("planned_past_the_limit").await, At::Schema, hook);
    let plan = pipeline(
        "planned-past-the-limit",
        names.iter().map(|name| stream(name)),
    );
    let outcome = engine(commit_every(10))
        .run(plan, source, destination)
        .await;
    assert_eq!(outcome.report.status, RunStatus::Failed);
    let error = outcome.error.expect("the attempt is refused");
    assert_eq!(
        (error.kind(), error.code(), error.is_retryable()),
        (ErrorKind::Source, Some(codes::PLAN_INVALID), false),
        "{error}"
    );
    assert!(!changed.load(Ordering::SeqCst), "a table changed");
    let plans: usize = script
        .streams
        .iter()
        .map(|stream| stream.plans.load(Ordering::SeqCst))
        .sum();
    assert!(plans <= 16, "{plans} streams were planned");
    assert_eq!(script.reads.load(Ordering::SeqCst), 0);
}
