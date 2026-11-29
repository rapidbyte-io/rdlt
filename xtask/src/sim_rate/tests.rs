use std::process::ExitCode;

use super::{rate, run};

const SEED: &str = r#"{"outcome":"passed","seed":0,"wall_ms":210.5}"#;

#[test]
fn the_rate_is_the_summary_s() {
    let timings = format!(
        "{SEED}\n{}\n",
        r#"{"elapsed_ms":80.0,"failed":0,"seeds":1,"seeds_per_s":12.5,"threads":4}"#
    );
    assert!((rate(&timings).unwrap() - 12.5).abs() < f64::EPSILON);
}

#[test]
fn a_sweep_without_a_summary_with_failures_or_without_seeds_has_no_rate() {
    let cases = [
        String::new(),
        format!("{SEED}\n"),
        format!("{SEED}\n{}", r#"{"failed":1,"seeds":1,"seeds_per_s":12.5}"#),
        r#"{"failed":0,"seeds":0,"seeds_per_s":0.0}"#.to_owned(),
        "not json".to_owned(),
    ];
    for timings in cases {
        assert!(rate(&timings).is_err(), "{timings:?}");
    }
}

#[test]
fn a_sweep_passes_at_its_floor_and_above_and_fails_below() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("exactly_once.jsonl");
    let summary = r#"{"elapsed_ms":80.0,"failed":0,"seeds":1,"seeds_per_s":2.5,"threads":4}"#;
    std::fs::write(&path, format!("{SEED}\n{summary}\n")).unwrap();
    let cases = [
        (2.0, ExitCode::SUCCESS),
        (2.5, ExitCode::SUCCESS),
        (2.51, ExitCode::FAILURE),
    ];
    for (floor, expected) in cases {
        assert_eq!(run(&path, floor).unwrap(), expected, "a floor of {floor}");
    }
}
