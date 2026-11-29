use std::collections::BTreeSet;

use super::{
    Counted, Counts, VALGRIND, Verdict, accepted, allocations, benched, change, listed_cases,
    passes, per_iteration, table, totals, unknown, valgrind_version, verdict,
};

const CALLGRIND: &str = "version: 1\ncreator: callgrind-3.25.1\npid: 7\n\
    cmd:  allocations passthrough/null_sink 3\npart: 1\n\npositions: line\nevents: Ir\n\
    summary: 153006793\n\nfl=(1) ???\nfn=(1) 0x0000000000001100\n0 3\n\ntotals: 153006793\n";

fn counts(instructions: u64, allocations: u64) -> Counts {
    Counts {
        instructions,
        allocations,
    }
}

fn counted(case: &str, base: Option<Counts>, head: Option<Counts>) -> Counted {
    Counted {
        case: case.to_owned(),
        base,
        head,
    }
}

#[test]
fn the_total_is_the_first_count_of_the_totals_line() {
    assert_eq!(totals(CALLGRIND).unwrap(), 153_006_793);
    assert_eq!(totals("totals: 12 4 5\n").unwrap(), 12);
}

#[test]
fn callgrind_output_without_a_total_is_an_error() {
    for text in ["summary: 12\n", "totals:\n", "totals: twelve\n"] {
        assert!(totals(text).is_err(), "{text:?}");
    }
}

#[test]
fn the_cases_are_the_listed_tests_whose_names_hold_a_slash() {
    let list = "shred: test\npassthrough: test\npassthrough/null_sink: test\n\
        shred/nested: test\njson/check: test\n";
    assert_eq!(
        listed_cases(list),
        ["passthrough/null_sink", "shred/nested", "json/check"]
    );
}

#[test]
fn a_list_of_benches_alone_has_no_cases() {
    let list = "shred: test\npassthrough: test\nlowering: test\nnormalized: test\nwide: test\n";
    assert!(listed_cases(list).is_empty());
    assert!(listed_cases("").is_empty());
}

#[test]
fn the_allocations_are_the_count_the_run_printed() {
    assert_eq!(allocations("allocations 3436\n").unwrap(), 3436);
    for output in ["", "allocations\n", "allocations many\n"] {
        assert!(allocations(output).is_err(), "{output:?}");
    }
}

#[test]
fn per_iteration_is_the_difference_over_the_iterations_between() {
    assert_eq!(per_iteration(144_139_217, 153_006_793).unwrap(), 4_433_788);
    assert_eq!(per_iteration(10, 10).unwrap(), 0);
    assert!(per_iteration(11, 10).is_err());
}

#[test]
fn change_is_a_percentage_of_the_base() {
    let cases = [
        (100, 102, 2.0),
        (100, 98, -2.0),
        (55_313_777, 56_610_340, 2.344),
        (0, 0, 0.0),
    ];
    for (base, head, expected) in cases {
        assert!(
            (change(base, head) - expected).abs() < 0.001,
            "{base} -> {head}"
        );
    }
    assert!(change(0, 1).is_infinite());
}

#[test]
fn each_count_comes_to_its_verdict() {
    let none = BTreeSet::new();
    let accepting: BTreeSet<String> = ["shred/nested".to_owned()].into();
    let case = |base, head| counted("shred/nested", base, head);
    let cases = [
        (
            case(Some(counts(100, 50)), Some(counts(102, 51))),
            &none,
            Verdict::Within,
        ),
        (
            case(Some(counts(100, 50)), Some(counts(90, 10))),
            &none,
            Verdict::Within,
        ),
        (
            case(Some(counts(100, 50)), Some(counts(103, 50))),
            &none,
            Verdict::Grew,
        ),
        (
            case(Some(counts(100, 50)), Some(counts(100, 52))),
            &none,
            Verdict::Grew,
        ),
        (
            case(Some(counts(100, 0)), Some(counts(100, 1))),
            &none,
            Verdict::Grew,
        ),
        (
            case(Some(counts(100, 40)), Some(counts(100, 41))),
            &none,
            Verdict::Grew,
        ),
        (
            case(Some(counts(100, 50)), Some(counts(103, 50))),
            &accepting,
            Verdict::Accepted,
        ),
        (
            case(Some(counts(100, 50)), Some(counts(101, 50))),
            &accepting,
            Verdict::Within,
        ),
        (case(None, Some(counts(100, 50))), &none, Verdict::New),
        (case(Some(counts(100, 50)), None), &none, Verdict::Gone),
        (
            case(None, Some(counts(100, 50))),
            &accepting,
            Verdict::Accepted,
        ),
        (
            case(Some(counts(100, 50)), None),
            &accepting,
            Verdict::Accepted,
        ),
    ];
    for (counted, accepted, expected) in cases {
        assert_eq!(verdict(&counted, 2.0, accepted), expected, "{counted:?}");
    }
}

#[test]
fn a_case_one_side_alone_has_fails_the_run_unless_a_trailer_names_it() {
    let kept = counted("json/check", Some(counts(7, 1)), Some(counts(7, 1)));
    let renamed = [
        kept.clone(),
        counted("shred/nested", Some(counts(100, 50)), None),
        counted("shred/nested_records", None, Some(counts(130, 50))),
    ];
    let removed = [
        kept.clone(),
        counted("shred/nested", Some(counts(100, 50)), None),
    ];
    let added = [
        kept.clone(),
        counted("shred/nested", None, Some(counts(100, 50))),
    ];
    let none = BTreeSet::new();
    let named = |cases: &[&str]| -> BTreeSet<String> {
        cases.iter().map(|case| (*case).to_owned()).collect()
    };
    assert!(passes(std::slice::from_ref(&kept), 2.0, &none).unwrap());
    for counted in [&renamed[..], &removed, &added] {
        assert!(!passes(counted, 2.0, &none).unwrap(), "{counted:?}");
    }
    // A rename is accepted only where a trailer names both of its names.
    let both = named(&["shred/nested", "shred/nested_records"]);
    assert!(passes(&renamed, 2.0, &both).unwrap());
    assert!(!passes(&renamed, 2.0, &named(&["shred/nested"])).unwrap());
    assert!(!passes(&renamed, 2.0, &named(&["shred/nested_records"])).unwrap());
    assert!(passes(&removed, 2.0, &named(&["shred/nested"])).unwrap());
    assert!(passes(&added, 2.0, &named(&["shred/nested"])).unwrap());
}

#[test]
fn a_tree_whose_benchmarks_list_no_case_fails_whatever_the_trailers() {
    let gone = [
        counted("shred/nested", Some(counts(100, 50)), None),
        counted("json/check", Some(counts(7, 1)), None),
    ];
    let every: BTreeSet<String> = ["shred/nested".to_owned(), "json/check".to_owned()].into();
    assert!(passes(&gone, 2.0, &every).is_err());
    assert!(passes(&[], 2.0, &BTreeSet::new()).is_err());
}

#[test]
fn only_a_grown_or_one_sided_case_fails() {
    let failing = [Verdict::Grew, Verdict::New, Verdict::Gone];
    let passing = [Verdict::Within, Verdict::Accepted];
    assert!(failing.iter().all(|verdict| verdict.fails()));
    assert!(passing.iter().all(|verdict| !verdict.fails()));
}

#[test]
fn trailers_name_one_case_a_line() {
    let named = accepted("normalize/keyless/nested\n\n  json/check \n\n");
    assert_eq!(
        named,
        BTreeSet::from([
            "normalize/keyless/nested".to_owned(),
            "json/check".to_owned()
        ])
    );
    assert!(accepted("\n\n").is_empty());
}

#[test]
fn a_trailer_naming_no_case_is_found() {
    let cases = [
        counted(
            "passthrough/null_sink",
            Some(counts(1, 1)),
            Some(counts(1, 1)),
        ),
        counted("json/check", None, Some(counts(1, 1))),
    ];
    let named: BTreeSet<String> =
        ["passthrough/null_sink".to_owned(), "json/chek".to_owned()].into();
    assert_eq!(unknown(&named, &cases), Some("json/chek"));
    let named: BTreeSet<String> =
        ["passthrough/null_sink".to_owned(), "json/check".to_owned()].into();
    assert_eq!(unknown(&named, &cases), None);
}

#[test]
fn the_table_gives_each_case_its_counts_changes_and_verdict() {
    let cases = [
        counted(
            "ipc/roundtrip",
            Some(counts(200, 10)),
            Some(counts(200, 10)),
        ),
        counted(
            "passthrough/null_sink",
            Some(counts(100, 40)),
            Some(counts(166, 40)),
        ),
        counted("json/check", None, Some(counts(7, 1))),
    ];
    assert_eq!(
        table(&cases, 2.0, &BTreeSet::new()),
        "| Case | Instructions | Change | Allocations | Change | Verdict |\n\
         |---|---:|---:|---:|---:|---|\n\
         | `ipc/roundtrip` | 200 → 200 | +0.00% | 10 → 10 | +0.00% | within |\n\
         | `passthrough/null_sink` | 100 → 166 | +66.00% | 40 → 40 | +0.00% | more than 2% above the base |\n\
         | `json/check` | 7 | - | 1 | - | new, and no trailer names it |\n"
    );
}

#[test]
fn valgrind_versions_read_as_major_and_minor() {
    let versions = [
        ("valgrind-3.25.1\n", (3, 25)),
        ("valgrind-3.22.0", (3, 22)),
        ("valgrind-3.26.0.GIT", (3, 26)),
    ];
    for (printed, expected) in versions {
        assert_eq!(valgrind_version(printed).unwrap(), expected, "{printed:?}");
    }
    for printed in ["", "3.22.0", "valgrind-3", "valgrind-three.1"] {
        assert!(valgrind_version(printed).is_err(), "{printed:?}");
    }
    assert!((3, 21) < VALGRIND && (3, 22) >= VALGRIND);
}

#[test]
fn the_benchmarks_counted_are_those_a_tree_holds() {
    assert_eq!(benched(|package| package == "rdlt-engine"), ["rdlt-engine"]);
    assert_eq!(benched(|_| true), ["rdlt-engine", "rdlt-sql"]);
}
