use std::collections::BTreeSet;

use rdlt_connector::wire::INVALID_MESSAGE;
use rdlt_engine::{Code, ErrorKind, Origin, codes};
use rdlt_host::CONNECTOR_LOST;

use super::{Disrupted, Failure, refused, unexplained, unfaulted, violation};
use crate::oracle::refusals::Prediction;
use crate::oracle::scenario::Scenario;
use crate::world::INJECTED_PANIC;

/// A failure of `stream` the engine found, of `kind` and coded `code`.
fn engine(kind: ErrorKind, code: Option<Code>, stream: &str) -> Failure {
    Failure {
        kind,
        origin: Origin::Engine,
        code,
        connector_code: None,
        stream: Some(stream.to_owned()),
        text: format!("{kind:?} {code:?} in {stream}"),
    }
}

/// A failure of `stream` a connector on `origin`'s side, or its host, raised, of `kind` and
/// carrying `code`.
fn connector(kind: ErrorKind, origin: Origin, code: Option<&str>, stream: &str) -> Failure {
    Failure {
        kind,
        origin,
        code: None,
        connector_code: code.map(ToOwned::to_owned),
        stream: Some(stream.to_owned()),
        text: format!("{kind:?} {origin:?} {code:?} in {stream}"),
    }
}

#[test]
fn a_run_without_faults_may_meet_only_the_refusals_the_model_predicts() {
    let prediction = Prediction {
        may: BTreeSet::from([("s0".to_owned(), codes::SCHEMA_FROZEN)]),
        must: BTreeSet::new(),
    };
    let refusal = engine(ErrorKind::Schema, Some(codes::SCHEMA_FROZEN), "s0");
    let internal = engine(ErrorKind::Internal, None, "s1");
    assert!(unexplained(std::slice::from_ref(&refusal), &prediction).is_none());
    // Another pipeline's failure beside a predicted refusal is still a finding.
    let failures = [refusal, internal];
    let found = unexplained(&failures, &prediction).map(|failure| failure.text.as_str());
    assert_eq!(found, Some(failures[1].text.as_str()));
}

#[test]
fn a_connector_naming_the_engine_s_refusal_is_no_refusal() {
    let prediction = Prediction {
        may: BTreeSet::from([("s0".to_owned(), codes::SCHEMA_FROZEN)]),
        must: BTreeSet::new(),
    };
    let forged = connector(
        ErrorKind::Schema,
        Origin::Destination,
        Some(codes::SCHEMA_FROZEN.as_str()),
        "s0",
    );
    let failures = [forged];
    let found = unexplained(&failures, &prediction).map(|failure| failure.text.as_str());
    assert_eq!(found, Some(failures[0].text.as_str()));
}

#[test]
fn a_refusal_of_a_stream_s_reads_is_met_only_where_predicted_and_of_its_kind() {
    let prediction = Prediction {
        may: BTreeSet::from([("s0".to_owned(), codes::CURSOR_MISSING)]),
        must: BTreeSet::new(),
    };
    let met = engine(ErrorKind::Config, Some(codes::CURSOR_MISSING), "s0");
    let refusal = refused(std::slice::from_ref(&met), &prediction).expect("predicted");
    assert_eq!(refusal, Some(("s0".to_owned(), codes::CURSOR_MISSING)));
    // Neither a refusal of a stream the model does not name, nor one of another kind, is met.
    let elsewhere = engine(ErrorKind::Source, Some(codes::CHECKPOINT_MISSING), "s1");
    assert!(refused(&[met, elsewhere], &prediction).is_err());
    let miskinded = engine(ErrorKind::Source, Some(codes::CURSOR_MISSING), "s0");
    assert!(refused(std::slice::from_ref(&miskinded), &prediction).is_err());
    assert!(unexplained(&[miskinded], &prediction).is_some());
}

#[test]
fn a_run_that_breaks_the_wire_protocol_is_a_finding_whatever_the_faults() {
    let lost = connector(
        ErrorKind::Source,
        Origin::Source,
        Some(CONNECTOR_LOST),
        "s0",
    );
    let injected = connector(ErrorKind::Destination, Origin::Destination, None, "s0");
    assert!(violation(&[lost.clone(), injected.clone()]).is_none());
    let broken = connector(
        ErrorKind::Destination,
        Origin::Destination,
        Some(INVALID_MESSAGE),
        "s1",
    );
    let failures = [lost, broken, injected];
    let found = violation(&failures).map(|failure| failure.text.as_str());
    assert_eq!(found, Some(failures[1].text.as_str()));
}

#[test]
fn a_run_with_faults_may_fail_only_with_what_a_fault_or_a_disruption_causes() {
    let both = Disrupted {
        stopped: true,
        fenced: true,
    };
    let faulted = [
        connector(ErrorKind::Destination, Origin::Destination, None, "s0"),
        connector(
            ErrorKind::Source,
            Origin::Source,
            Some(CONNECTOR_LOST),
            "s0",
        ),
        engine(ErrorKind::Source, Some(codes::DEADLINE_EXCEEDED), "s0"),
        engine(
            ErrorKind::Memory,
            Some(codes::MEMORY_BUDGET_WAIT_EXCEEDED),
            "s0",
        ),
        engine(ErrorKind::Cancelled, None, "s0"),
        connector(ErrorKind::Fenced, Origin::Destination, None, "s0"),
        Failure {
            text: format!("an attempt panicked: {INJECTED_PANIC} Open"),
            ..engine(ErrorKind::Internal, None, "s0")
        },
        // A refusal is the model's to judge.
        engine(ErrorKind::Config, Some(codes::CURSOR_MISSING), "s0"),
    ];
    assert!(unfaulted(&faulted, both).is_none());
    for unfaulted_by_any in [
        engine(ErrorKind::Config, Some(codes::PARTITIONS_TOO_FEW), "s1"),
        engine(ErrorKind::Internal, None, "s1"),
        engine(ErrorKind::Destination, Some(codes::RECEIPT_MISMATCH), "s1"),
        engine(ErrorKind::Transform, None, "s1"),
    ] {
        let mut failures = faulted.to_vec();
        failures.push(unfaulted_by_any);
        let found = unfaulted(&failures, both).map(|failure| failure.text.as_str());
        assert_eq!(found, Some(failures[faulted.len()].text.as_str()));
    }
}

#[test]
fn a_position_a_source_started_again_answers_unsent_is_a_fault_s_doing() {
    // The engine ends the attempt itself, once the source a kill started again answers that it
    // never sent a position the attempt's last commit recorded.
    let unsent = engine(ErrorKind::Source, Some(codes::POSITION_UNSENT), "s0");
    let disrupted = Disrupted {
        stopped: false,
        fenced: false,
    };
    assert!(unfaulted(std::slice::from_ref(&unsent), disrupted).is_none());
}

#[test]
fn a_stop_or_a_fence_is_excused_only_where_the_scenario_stops_or_fences_the_runs() {
    let stopped = engine(ErrorKind::Cancelled, None, "s0");
    // A fence is a destination's error.
    let fenced = connector(ErrorKind::Fenced, Origin::Destination, None, "s0");
    let stop = Disrupted {
        stopped: true,
        fenced: false,
    };
    let race = Disrupted {
        stopped: false,
        fenced: true,
    };
    assert!(unfaulted(std::slice::from_ref(&stopped), stop).is_none());
    assert!(unfaulted(std::slice::from_ref(&fenced), race).is_none());
    // Neither a plain run's nor a stopped run's fence, nor a plain run's or a raced run's stop.
    for (failure, disrupted) in [
        (&stopped, Disrupted::default()),
        (&stopped, race),
        (&fenced, Disrupted::default()),
        (&fenced, stop),
    ] {
        let found = unfaulted(std::slice::from_ref(failure), disrupted);
        assert!(found.is_some(), "{failure:?} excused for {disrupted:?}");
    }
    // A plain run meets neither, but where a reset races it; a racing run fences it.
    assert_eq!(Disrupted::of(Scenario::Plain, false), Disrupted::default());
    assert_eq!(Disrupted::of(Scenario::Plain, true), race);
    let concurrent = Scenario::Concurrent(std::time::Duration::ZERO);
    assert_eq!(Disrupted::of(concurrent, false), race);
}
