//! Real crashes: a pipeline run in a process of its own crashes at each of the
//! engine's durability steps, or is killed with its spawned connectors, then runs again, and its
//! destination holds every row once.
//!
//! The harness is the `crash_run` example, which `cargo test` builds with the crate's examples; a
//! run naming this target alone uses whichever harness was built last.

#![forbid(unsafe_code)]
#![expect(
    clippy::disallowed_methods,
    reason = "the harness runs in processes of its own, on the real clock"
)]

mod kills;
mod scenarios;

use std::path::{Path, PathBuf};
use std::process::{Command, ExitStatus, Stdio};

use scenarios::{Landing, Scenario, Telling};
use serde_json::Value;

/// How often a run passes a point, and so the hits the sweep crashes it at.
#[derive(Clone, Copy)]
enum Hits {
    /// Once a commit: its first hit, and its third where a run makes three commits.
    Commit,
    /// Once a commit, at the destination's own commit: every hit the run reaches, so the commits
    /// where a truncate lands, and every other, crash too.
    Landing,
    /// Once a run: as a commit completes its stream.
    Once,
}

/// More commits than any swept run makes.
const MOST_COMMITS: u64 = 100;

/// Which runs pass a point.
#[derive(Clone, Copy)]
enum Passed {
    /// Every run.
    Always,
    /// Runs whose stream completes: a full read, publishing what it read.
    Completing,
}

/// Where a point sits in its commit: what a run crashed there has landed, and told its source.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Window {
    /// Before the commit lands: the commits before the hit's landed.
    Unlanded,
    /// Once the commit landed, before its source is told of it.
    Untold,
    /// Once the source was told of the landed commit.
    Told,
}

/// A crash point: its name, how often a run passes it, which runs do, and where it sits.
struct Point {
    name: &'static str,
    hits: Hits,
    passed: Passed,
    window: Window,
}

const fn point(name: &'static str, hits: Hits, passed: Passed, window: Window) -> Point {
    Point {
        name,
        hits,
        passed,
        window,
    }
}

/// Every durability step a fresh run passes, in the order a commit does.
const POINTS: [Point; 8] = [
    point(
        "engine.flush.before",
        Hits::Commit,
        Passed::Always,
        Window::Unlanded,
    ),
    point(
        "engine.flush.after",
        Hits::Commit,
        Passed::Always,
        Window::Unlanded,
    ),
    point(
        "engine.complete.before",
        Hits::Once,
        Passed::Completing,
        Window::Unlanded,
    ),
    point(
        "engine.commit.before",
        Hits::Landing,
        Passed::Always,
        Window::Unlanded,
    ),
    point(
        "engine.commit.after",
        Hits::Landing,
        Passed::Always,
        Window::Untold,
    ),
    point(
        "engine.complete.after",
        Hits::Once,
        Passed::Completing,
        Window::Untold,
    ),
    point(
        "engine.ack.before",
        Hits::Commit,
        Passed::Always,
        Window::Untold,
    ),
    point(
        "engine.ack.after",
        Hits::Commit,
        Passed::Always,
        Window::Told,
    ),
];

/// Where the point named `name` sits in its commit.
fn window(name: &str) -> Window {
    POINTS
        .iter()
        .find(|point| point.name == name)
        .map_or_else(|| panic!("no crash point {name}"), |point| point.window)
}

/// The harness binary, built beside this test.
fn harness() -> PathBuf {
    let here = std::env::current_exe().expect("the test knows where it runs");
    let deps = here.parent().expect("tests run in a directory");
    deps.parent()
        .expect("the directory has a parent")
        .join("examples")
        .join("crash_run")
}

/// What a harness run told of the commits that landed.
#[derive(Debug, Default)]
pub(crate) struct Told {
    /// How many it told.
    pub(crate) commits: u64,
    /// The rows they published.
    pub(crate) rows: u64,
    /// Whether one swapped a replace's generation in.
    pub(crate) swapped: bool,
    /// How many of them published no rows.
    pub(crate) empty: u64,
}

impl Told {
    /// What `lines`, those a harness run told, say of its commits.
    pub(crate) fn of(lines: &[String]) -> Self {
        let mut told = Self::default();
        for line in lines {
            let Some(commit) = line.strip_prefix("commit ") else {
                continue;
            };
            let words: Vec<&str> = commit.split(' ').collect();
            let [_, "rows", rows, rest @ ..] = words.as_slice() else {
                panic!("a commit is told with its rows: {line}");
            };
            let rows = rows.parse::<u64>().expect("a count of rows");
            told.commits += 1;
            told.rows += rows;
            told.empty += u64::from(rows == 0);
            told.swapped |= rest == ["swapped"];
        }
        told
    }
}

/// How a harness run ended: its exit, the lines it told, and what it wrote to its errors.
struct Ran {
    status: ExitStatus,
    lines: Vec<String>,
    stderr: String,
}

impl Ran {
    /// The run's report, where it ran to its end.
    fn report(&self) -> Option<Value> {
        let last = self.lines.last()?;
        serde_json::from_str(last).ok()
    }

    /// A count the run's report gives, where it ran to its end.
    fn reported(&self, count: &str) -> Option<u64> {
        self.report().and_then(|report| report[count].as_u64())
    }
}

/// Runs the harness on `config`, crashing where `failpoints` says.
fn run(config: &Path, failpoints: Option<&str>) -> Ran {
    let mut command = Command::new(harness());
    command.arg(config).env_remove("FAILPOINTS");
    if let Some(failpoints) = failpoints {
        command.env("FAILPOINTS", failpoints);
    }
    command.stdout(Stdio::piped()).stderr(Stdio::piped());
    // In a group of its own, killed when this test's process ends however it ends.
    let harness = rdlt_testkit::process::guarded(&mut command).expect("the harness starts");
    let output = harness.wait_with_output().expect("the harness runs");
    let lines = String::from_utf8_lossy(&output.stdout)
        .lines()
        .map(str::to_owned)
        .collect();
    Ran {
        status: output.status,
        lines,
        stderr: String::from_utf8_lossy(&output.stderr).into_owned(),
    }
}

/// Runs cleanly in `dir` what `scenario` loads before the runs it crashes, where it loads
/// anything: a table its first run then replaces.
fn prepare(scenario: &Scenario, dir: &Path) {
    let Some(config) = scenario.write_first(dir) else {
        return;
    };
    let ran = run(&config, None);
    assert!(
        ran.status.success(),
        "{}: the run before ended {}: {}",
        scenario.name,
        ran.status,
        ran.stderr
    );
}

/// Whether `status` is a crash: the process aborted.
fn crashed(status: ExitStatus) -> bool {
    use std::os::unix::process::ExitStatusExt as _;
    status.signal() == Some(6)
}

/// Runs `scenario` crashing at `point`, passed once a run as its stream completes, then cleanly;
/// checks what the crashed run left, and what the run again loaded.
///
/// A run crashed there has told the commit completing its stream landed only once the point is
/// past it.
fn crashes(scenario: &Scenario, point: &str) {
    let dir = tempfile::tempdir().expect("a temporary directory");
    prepare(scenario, dir.path());
    let config = scenario.write(dir.path());
    let case = format!("{point} at hit 1");
    let ran = run(&config, Some(&failpoint(point, 1)));
    assert!(
        crashed(ran.status),
        "{} {case}: the point did not crash the run: {}",
        scenario.name,
        ran.status
    );
    let told = Told::of(&ran.lines);
    assert_eq!(
        told.swapped,
        window(point) != Window::Unlanded,
        "{} {case}: the crashed run told otherwise of the commit completing its stream: {:?}",
        scenario.name,
        ran.lines
    );
    scenario.crashed(dir.path(), &told, Landing::Told, &case);
    again(scenario, dir.path(), &config, &case);
}

/// Runs `scenario` in `dir` cleanly after its crashes, and checks what it loaded.
///
/// The run takes one attempt: nothing it calls fails, and the destination holds what the crashed
/// run's last commit left, which its open reads.
fn again(scenario: &Scenario, dir: &Path, config: &Path, case: &str) {
    let ran = run(config, None);
    assert!(
        ran.status.success(),
        "{} {case}: the run again ended {}: {}",
        scenario.name,
        ran.status,
        ran.stderr
    );
    let attempted = ran.reported("attempted");
    assert_eq!(
        attempted,
        Some(1),
        "{} {case}: the run again took more than an attempt: {:?}",
        scenario.name,
        ran.lines
    );
    scenario.verify(dir, case);
}

/// Crashes a run of `scenario` at the `hit`th time it passes `point`, once a commit, checks it
/// crashed there, then runs it cleanly and checks what it loaded; whether the run got there, as it
/// must unless it made fewer commits than `hit`.
///
/// A run crashed there has told as many commits landed as the point's window holds, and its
/// source was told the last of them only once the telling is behind the point: an abort elsewhere,
/// or a point moved out of its window, fails the case.
fn at_commit(scenario: &Scenario, point: &str, hit: u64) -> bool {
    let dir = tempfile::tempdir().expect("a temporary directory");
    prepare(scenario, dir.path());
    let config = scenario.write(dir.path());
    let case = format!("{point} at hit {hit}");
    let ran = run(&config, Some(&failpoint(point, hit)));
    if ran.status.success() {
        let commits = ran
            .reported("commits")
            .expect("a run to its end reports its commits");
        assert!(
            commits < hit,
            "{} {case}: the run made {commits} commits and did not crash",
            scenario.name
        );
        return false;
    }
    assert!(
        crashed(ran.status),
        "{} {case}: the run ended {}: {}",
        scenario.name,
        ran.status,
        ran.stderr
    );
    let window = window(point);
    let landed = match window {
        Window::Unlanded => hit - 1,
        Window::Untold | Window::Told => hit,
    };
    let told = Told::of(&ran.lines);
    assert_eq!(
        told.commits, landed,
        "{} {case}: the crashed run told other commits landed than the point's window holds: {:?}",
        scenario.name, ran.lines
    );
    scenario.crashed(dir.path(), &told, Landing::Told, &case);
    if window != Window::Unlanded {
        let telling = match window {
            Window::Told => Telling::After,
            Window::Unlanded | Window::Untold => Telling::Before,
        };
        scenario.told(dir.path(), (&told, telling), &case);
    }
    again(scenario, dir.path(), &config, &case);
    true
}

/// Crashes `scenario` at each commit its runs make at `point`, until a run ends before it reaches
/// the hit, and answers how many runs it crashed.
///
/// Every hit a run reaches must crash it.
fn every_commit(scenario: &Scenario, point: &str) -> u64 {
    let reached = (1..=MOST_COMMITS).take_while(|hit| at_commit(scenario, point, *hit));
    let crashed = u64::try_from(reached.count()).expect("a count");
    assert!(
        crashed < MOST_COMMITS,
        "{}: {point} crashed {MOST_COMMITS} commits and the run never ended",
        scenario.name
    );
    crashed
}

/// The failpoint crashing a run at the `hit`th time it passes `point`.
fn failpoint(point: &str, hit: u64) -> String {
    match hit {
        1 => format!("{point}=return"),
        hit => format!("{point}={}*off->return", hit - 1),
    }
}

/// Crashes `scenario` at every point its runs pass, at the hits each is passed.
fn sweep(scenario: &Scenario) {
    let passed = POINTS.iter().filter(|point| match point.passed {
        Passed::Always => true,
        Passed::Completing => scenario.completes,
    });
    for point in passed {
        match point.hits {
            Hits::Once => crashes(scenario, point.name),
            Hits::Commit => {
                let first = at_commit(scenario, point.name, 1);
                assert!(first, "{}: {} crashed no run", scenario.name, point.name);
                at_commit(scenario, point.name, 3);
            }
            Hits::Landing => {
                every_commit(scenario, point.name);
            }
        }
    }
}

#[test]
fn a_log_that_forgets_loads_every_message_once_through_every_crash() {
    sweep(&scenarios::forgetting_log());
}

#[test]
fn a_change_stream_that_forgets_merges_every_change_through_every_crash() {
    sweep(&scenarios::forgetting_changes());
}

#[test]
fn a_full_read_replaces_its_table_once_through_every_crash() {
    sweep(&scenarios::replaced());
}

#[test]
fn a_history_keeps_each_version_once_through_every_crash() {
    sweep(&scenarios::kept_history());
}

#[test]
fn a_log_is_told_every_position_through_a_crash_either_side_of_telling_it() {
    // A crash between a commit landing and its telling: the next run starts at the committed
    // cursor, which a source that forgets serves from as one that reads again does. Every
    // commit a run reaches crashes, its last included, as the commits vary with timing.
    for scenario in [scenarios::replayable_log(), scenarios::forgetting_log()] {
        for point in ["engine.ack.before", "engine.ack.after"] {
            let crashed = every_commit(&scenario, point);
            assert!(
                crashed > 1,
                "{}: {point} crashed {crashed} runs",
                scenario.name
            );
        }
    }
}

#[test]
fn a_partition_that_ends_done_is_told_the_position_a_crash_kept_from_its_source() {
    let scenario = scenarios::log_ending_done();
    let dir = tempfile::tempdir().expect("a temporary directory");
    let ran = run(&scenario.write(dir.path()), None);
    assert!(
        ran.status.success(),
        "{}: a clean run ended {}: {}",
        scenario.name,
        ran.status,
        ran.stderr
    );
    // The commit before the last records the checkpoint, and the last the partition done.
    let checkpoint = ran
        .reported("commits")
        .expect("a run to its end reports its commits")
        - 1;
    for point in ["engine.ack.before", "engine.ack.after"] {
        let crashed = at_commit(&scenario, point, checkpoint);
        assert!(crashed, "{}: {point} crashed no run", scenario.name);
    }
}

#[test]
fn a_killed_run_s_log_holds_at_most_a_commit_more_than_the_run_told() {
    let scenario = scenarios::forgetting_log();
    let dir = tempfile::tempdir().expect("a temporary directory");
    let ran = run(&scenario.write(dir.path()), None);
    assert!(ran.status.success(), "a clean run ended {}", ran.status);
    let commits: Vec<usize> = (0..ran.lines.len())
        .filter(|line| ran.lines[*line].starts_with("commit "))
        .collect();
    assert!(commits.len() > 2, "the run told {:?}", ran.lines);
    // The lines the run would have told had it never told the commits `untold`.
    let told_but = |untold: &[usize]| {
        let lines = ran.lines.iter().enumerate();
        let told = lines.filter(|(line, _)| !untold.contains(line));
        Told::of(&told.map(|(_, line)| line.clone()).collect::<Vec<_>>())
    };
    for &commit in &commits {
        let told = told_but(&[commit]);
        scenario.crashed(dir.path(), &told, Landing::ToldOrOneMore, "a commit untold");
    }
    // Two commits untold, each of the sixteen rows a commit falls due at or more.
    let told = told_but(&commits[..2]);
    let checked = std::panic::AssertUnwindSafe(|| {
        scenario.crashed(
            dir.path(),
            &told,
            Landing::ToldOrOneMore,
            "two commits untold",
        );
    });
    assert!(
        std::panic::catch_unwind(checked).is_err(),
        "rows of two commits the run never told passed"
    );
}
