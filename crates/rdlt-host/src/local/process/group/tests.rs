use std::io::{BufRead as _, BufReader};
use std::os::unix::process::CommandExt as _;
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::time::Duration;

use nix::sys::signal::{Signal, kill};
use nix::sys::wait::{WaitPidFlag, WaitStatus};
use nix::unistd::Pid;

use super::{Ended, Leader, Leading, Owned, Terms};
use crate::local::sandbox::Stops;

/// A group stopped by `SIGTERM`, with `grace` to end.
fn signalled(grace: Duration) -> Terms {
    Terms {
        stops: Stops::BySignal,
        grace,
    }
}

/// A shell leading a group of its own, which it shares with a `sleep` it started and whose
/// process id it wrote; then it runs `then`.
fn leading(then: &str) -> (Child, Pid) {
    let mut child = Command::new("sh")
        .args(["-c", &format!("sleep 1000 & echo $!; {then}")])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .process_group(0)
        .spawn()
        .expect("a shell starts");
    let mut written = String::new();
    let stdout = child.stdout.take().expect("its output is piped");
    BufReader::new(stdout)
        .read_line(&mut written)
        .expect("it writes its member");
    let member = written.trim().parse().expect("a process id");
    (child, Pid::from_raw(member))
}

fn pid(child: &Child) -> Pid {
    Pid::from_raw(i32::try_from(child.id()).expect("a process id"))
}

/// `child` and its group, owned, with `grace` to end once stopped.
fn owned(child: Child, grace: Duration) -> Owned {
    Owned::new(child, signalled(grace), None, Arc::default())
}

#[test]
fn what_a_wait_answers_says_whether_the_leader_is_still_a_child_of_this_process() {
    assert_eq!(Leader::of(&Ok(None)), Leader::Running);
    let (mut child, member) = leading("exit 3");
    let leader = rustix::process::Pid::from_child(&child);
    let asked = || super::asked(leader);
    // Exited and unreaped, it is asked of as often as one likes.
    while Leader::of(&asked()) == Leader::Running {
        std::thread::sleep(Duration::from_millis(5));
    }
    assert_eq!(Leader::of(&asked()), Leader::Exited);
    assert_eq!(Leader::of(&asked()), Leader::Exited);
    child.wait().expect("it is reaped");
    // Reaped, it is no child of this process: nothing may be assumed of its id.
    assert!(asked().is_err());
    assert_eq!(Leader::of(&asked()), Leader::Lost);
    kill(member, Signal::SIGKILL).expect("the member is killed");
}

#[test]
fn a_leader_something_else_reaped_is_neither_signalled_nor_waited_for() {
    let (child, member) = leading("exec sleep 1000");
    // Something else in this process reaps the leader, as a loop waiting for any child does.
    kill(pid(&child), Signal::SIGKILL).expect("the leader is killed");
    nix::sys::wait::waitpid(pid(&child), None).expect("it is reaped elsewhere");
    let mut owned = owned(child, Duration::ZERO);
    owned.held().stop();
    // Nor is it killed, and nothing is left to tell its exit, before its thread sees it gone or
    // after.
    assert!(!owned.held().kill());
    // Its member lives: asked, the group would be watched for as long as one may.
    let ended = owned.ended(|_| false);
    assert!(!owned.held().kill());
    // Its group's id may be another's by now: the member it held was sent nothing.
    let alive = kill(member, None).is_ok();
    kill(member, Signal::SIGKILL).ok();
    assert!(alive, "the group was signalled after its leader was reaped");
    assert_eq!(ended, (None, false));
}

#[test]
fn a_group_is_living_while_a_member_that_has_not_ended_is_in_it() {
    let (mut child, member) = leading("exit 0");
    let group = rustix::process::Pid::from_child(&child);
    while Leader::of(&super::asked(group)) == Leader::Running {
        std::thread::sleep(Duration::from_millis(5));
    }
    // The leader has ended and is unreaped; its member lives.
    assert!(super::members::living(group));
    kill(member, Signal::SIGKILL).expect("the member is killed");
    // The member is reaped by whatever adopted it, and the leader stays, ended: on Linux the
    // null signal still answers for it, and it is no living member.
    let until = std::time::Instant::now() + Duration::from_secs(20);
    while kill(member, None).is_ok() && std::time::Instant::now() < until {
        std::thread::sleep(Duration::from_millis(5));
    }
    #[cfg(target_os = "linux")]
    {
        assert!(rustix::process::test_kill_process_group(group).is_ok());
        assert!(!super::members::living(group));
    }
    child.wait().expect("it is reaped");
    assert!(!super::members::living(group));
}

#[cfg(target_os = "linux")]
#[test]
fn a_process_says_its_state_and_its_group_at_each_depth_of_namespaces() {
    use super::members::member;
    let status = "Name:\tsleep (a)\nState:\tS (sleeping)\nNSpid:\t900\t7\nNSpgid:\t880\t3\n";
    // At the depth this process is at, the group is what its namespace numbers it.
    assert_eq!(member(status, 1), Some((880, true)));
    assert_eq!(member(status, 2), Some((3, true)));
    // A process of a namespace above this one's has no group in it.
    assert_eq!(member(status, 3), None);
    for (state, living) in [
        ("Z (zombie)", false),
        ("X (dead)", false),
        ("R (running)", true),
    ] {
        let status = format!("State:\t{state}\nNSpgid:\t5\n");
        assert_eq!(member(&status, 1), Some((5, living)), "{state}");
    }
    assert_eq!(member("State:\tS (sleeping)\n", 1), None);
    assert_eq!(member("NSpgid:\t5\n", 1), None);
    assert_eq!(member("State:\tS\nNSpgid:\tfive\n", 1), None);
}

#[test]
fn a_stop_has_asked_every_member_to_end_before_it_returns() {
    let (child, member) = leading("exec sleep 1000");
    let leader = pid(&child);
    // No thread owns the group: what reaches it, the stop itself sent.
    let owned = owned(child, Duration::from_secs(1000));
    owned.held().stop();
    let terminated = WaitStatus::Signaled(leader, Signal::SIGTERM, false);
    assert_eq!(nix::sys::wait::waitpid(leader, None), Ok(terminated));
    let until = std::time::Instant::now() + Duration::from_secs(20);
    while kill(member, None).is_ok() && std::time::Instant::now() < until {
        std::thread::sleep(Duration::from_millis(5));
    }
    assert!(
        kill(member, None).is_err(),
        "the member was not asked to end"
    );
    // Reaped elsewhere since, the leader is sent nothing more, however often it is stopped.
    owned.held().stop();
    owned.discarded();
}

/// How `leader` ended, once it has, which it must within 20 s.
fn waited(leader: Pid) -> Option<WaitStatus> {
    let until = std::time::Instant::now() + Duration::from_secs(20);
    loop {
        match nix::sys::wait::waitpid(leader, Some(WaitPidFlag::WNOHANG)) {
            Ok(WaitStatus::StillAlive) if std::time::Instant::now() < until => {
                std::thread::sleep(Duration::from_millis(5));
            }
            Ok(WaitStatus::StillAlive) | Err(_) => return None,
            Ok(status) => return Some(status),
        }
    }
}

#[test]
fn a_kill_has_killed_every_member_of_a_frozen_group_before_it_returns() {
    let (child, member) = leading("exec sleep 1000");
    let leader = pid(&child);
    nix::sys::signal::killpg(leader, Signal::SIGSTOP).expect("the group is frozen");
    // No thread owns the group, and its grace outlasts the test: what ends it, the kill sent.
    let owned = owned(child, Duration::from_secs(1000));
    let told = owned.held().kill();
    let status = waited(leader);
    let killed = gone(member);
    kill(member, Signal::SIGKILL).ok();
    // Reaped here since, the leader is sent nothing more, and nothing is left to tell its exit.
    let reaped = !owned.held().kill();
    owned.discarded();
    assert!(told, "the leader was not left to be reaped");
    let signalled = WaitStatus::Signaled(leader, Signal::SIGKILL, false);
    assert_eq!(status, Some(signalled));
    assert!(killed, "the member was not killed");
    assert!(reaped, "a leader reaped elsewhere was left to be reaped");
}

#[test]
fn a_stop_or_a_kill_made_while_the_leader_is_reaped_returns_at_once_and_sends_nothing() {
    use std::os::unix::process::ExitStatusExt as _;
    use std::sync::mpsc::channel;

    let (child, _member) = leading("exec sleep 1000");
    let leader = pid(&child);
    let mut owned = owned(child, Duration::from_secs(1000));
    let held = owned.held();
    let (reaping, seen) = channel();
    let (release, released) = channel::<()>();
    let (reaped, finished) = channel();
    // The thread that owns the group reaps the killed leader, which the kernel holds until the
    // test lets it go, as it holds a process in uninterruptible sleep.
    std::thread::spawn(move || {
        let held = owned.held();
        let state = held.state.lock();
        let status = owned.reap(state, |child| {
            reaping.send(()).ok();
            released.recv().ok();
            child.wait()
        });
        reaped.send(status).ok();
    });
    let reached = seen.recv_timeout(Duration::from_secs(20));
    let (asked, answered) = channel();
    std::thread::spawn({
        let held = Arc::clone(&held);
        move || {
            held.stop();
            asked.send(held.kill()).ok();
        }
    });
    let answer = answered.recv_timeout(Duration::from_secs(5));
    let marked = held
        .state
        .try_lock_for(Duration::from_secs(5))
        .map(|state| (state.leader, state.stdin.is_some()));
    release.send(()).ok();
    let status = finished.recv_timeout(Duration::from_secs(20));
    if status.is_err() {
        // A reap that sent no kill waits on a leader still running: unreaped, it is killed here,
        // so nothing is left.
        kill(leader, Signal::SIGKILL).ok();
    }
    assert_eq!(reached, Ok(()), "the leader was never reaped");
    // Neither waited on the reap, and the kill is told an exit is still to come.
    assert_eq!(answer, Ok(true));
    // Marked as being reaped, it was sent nothing: the stop left its input open.
    assert_eq!(marked, Some((Leading::Reaping, true)));
    let status = status.expect("the reap ends once let go");
    assert_eq!(status.and_then(|status| status.signal()), Some(9));
    // Reaped, it is sent nothing more, and no exit is left to tell.
    assert!(!held.kill());
}

#[test]
fn a_connectors_exit_is_told_before_its_group_is_asked_whether_it_is_empty() {
    let (child, _member) = leading("exit 3");
    let told = Arc::new(Ended::default());
    let mut owned = Owned::new(child, signalled(Duration::ZERO), None, Arc::clone(&told));
    let asked = |_| {
        // Whoever waits to say how the connector ended need not wait for its members.
        let code = told.get().and_then(|status| status.code());
        assert_eq!(code, Some(3));
        false
    };
    let (status, emptied) = owned.ended(asked);
    assert_eq!(
        (status.and_then(|status| status.code()), emptied),
        (Some(3), false)
    );
}

/// Waits until `member` is gone, for 20 s at most.
fn gone(member: Pid) -> bool {
    let until = std::time::Instant::now() + Duration::from_secs(20);
    while kill(member, None).is_ok() && std::time::Instant::now() < until {
        std::thread::sleep(Duration::from_millis(5));
    }
    kill(member, None).is_err()
}

#[test]
fn a_stop_asks_the_members_of_a_group_whose_leader_has_exited_and_is_unreaped() {
    let (child, member) = leading("exit 0");
    let leader = rustix::process::Pid::from_child(&child);
    while Leader::of(&super::asked(leader)) == Leader::Running {
        std::thread::sleep(Duration::from_millis(5));
    }
    // No thread owns the group: what reaches its member, the stop itself sent.
    let owned = owned(child, Duration::from_secs(1000));
    owned.held().stop();
    let asked = gone(member);
    kill(member, Signal::SIGKILL).ok();
    owned.discarded();
    assert!(asked, "the member of an exited leader was not asked to end");
}

#[test]
fn a_connector_stopped_by_the_end_of_its_input_is_sent_no_signal_until_it_is_killed() {
    let (child, member) = leading("read line; exit 7");
    let leader = pid(&child);
    let terms = Terms {
        stops: Stops::ByInputEnd,
        grace: Duration::from_secs(1000),
    };
    let owned = Owned::new(child, terms, None, Arc::default());
    owned.held().stop();
    // The leader ends as its input does, by itself: a signal would have ended it otherwise.
    let exited = WaitStatus::Exited(leader, 7);
    assert_eq!(nix::sys::wait::waitpid(leader, None), Ok(exited));
    // And its member was sent nothing.
    std::thread::sleep(Duration::from_millis(100));
    let alive = kill(member, None).is_ok();
    kill(member, Signal::SIGKILL).ok();
    assert!(
        alive,
        "a member was signalled by a stop that sends no signal"
    );
    owned.discarded();
}

#[test]
fn a_group_stopped_again_keeps_the_grace_its_first_stop_began() {
    let (child, member) = leading("exec sleep 1000");
    let owned = owned(child, Duration::from_secs(1000));
    let held = owned.held();
    held.stop();
    let killing = held.state.lock().killing;
    assert!(killing.is_some());
    std::thread::sleep(Duration::from_millis(20));
    // Its leader, ended and unreaped, is still this process's child: only the sending is done.
    held.stop();
    assert_eq!(held.state.lock().killing, killing);
    kill(member, Signal::SIGKILL).ok();
    owned.discarded();
}

#[test]
fn a_group_is_seen_empty_once_its_last_member_ends_and_not_while_one_lives_on() {
    let reaped = || {
        let (mut child, member) = leading("exit 0");
        child.wait().expect("it is reaped");
        (rustix::process::Pid::from_child(&child), member)
    };
    // A member that ends while the group is asked about.
    let (group, member) = reaped();
    let ending = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(200));
        kill(member, Signal::SIGKILL)
    });
    assert!(super::emptied(group));
    ending
        .join()
        .expect("it ends")
        .expect("the member is killed");
    // A member that outlives the asking.
    let (group, member) = reaped();
    let emptied = super::emptied(group);
    kill(member, Signal::SIGKILL).expect("the member is killed");
    assert!(!emptied);
}
