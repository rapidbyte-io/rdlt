//! A source's plan the coordinator waits for: never past the attempt's cancel, nor, in a following
//! run, past its stop.

use std::sync::Arc;
use std::time::Duration;

use super::{Harness, Planned, Setup, phased};
use crate::error::{Error, ErrorKind};
use crate::report::AttemptEnd;

/// A following attempt's coordinator of one change stream, whose source answers no plan,
/// running into the re-plan its interval starts: its task and the handles that drive it.
async fn planning() -> (tokio::task::JoinHandle<Result<(), Error>>, Harness) {
    let (mut coordinator, harness) = Setup::new(vec![phased(&[])], Vec::new())
        .coordinator()
        .await;
    coordinator.parts.source = Arc::new(Planned::default());
    coordinator.parts.follow = true;
    let replan = coordinator.parts.replan;
    let task = tokio::spawn(coordinator.run());
    tokio::time::sleep(replan + Duration::from_secs(1)).await;
    (task, harness)
}

/// How the coordinator of `task` ended, failing the test where it is still running a second of
/// paused time from now: the plan it waits for is never answered.
async fn ended_at_once(task: tokio::task::JoinHandle<Result<(), Error>>) -> Result<(), Error> {
    tokio::time::timeout(Duration::from_secs(1), task)
        .await
        .expect("the coordinator ends without waiting for the plan")
        .expect("the coordinator does not panic")
}

#[tokio::test(start_paused = true)]
async fn an_attempt_cancelled_while_its_source_plans_ends_at_once() {
    let (task, harness) = planning().await;
    harness.cancel.cancel();
    let ended = ended_at_once(task).await;
    let error = ended.expect_err("a cancelled attempt fails");
    assert_eq!(error.kind(), ErrorKind::Cancelled, "{error}");
}

#[tokio::test(start_paused = true)]
async fn a_following_attempt_asked_to_stop_while_its_source_plans_stops_at_once() {
    let (task, harness) = planning().await;
    harness.stop.cancel();
    ended_at_once(task)
        .await
        .expect("the attempt stops cleanly");
    assert_eq!(harness.log.lock().end, Some(AttemptEnd::Stopped));
    assert!(harness.stop_reads.is_cancelled());
}
