use std::collections::BTreeSet;

use super::{Crate, crates, outside, touched};

fn krate(name: &str, builds_on: &[&str]) -> Crate {
    Crate {
        name: name.to_owned(),
        dir: format!("crates/{name}/"),
        builds_on: builds_on.iter().map(|on| (*on).to_owned()).collect(),
    }
}

fn dirs(names: &[&str]) -> BTreeSet<String> {
    names.iter().map(|name| format!("crates/{name}/")).collect()
}

fn owned(touched: &BTreeSet<&str>) -> BTreeSet<String> {
    touched.iter().map(|dir| (*dir).to_owned()).collect()
}

#[test]
fn a_change_touches_its_crate_and_every_crate_built_on_it_directly_or_not() {
    let crates = [
        krate("wire", &[]),
        krate("connector", &["wire"]),
        krate("engine", &["connector", "wire"]),
        krate("host", &["connector"]),
        krate("cli", &["host"]),
        krate("wire-tools", &[]),
    ];
    let cases: [(&[&str], &[&str]); 6] = [
        (
            &["crates/wire/src/limits.rs"],
            &["wire", "connector", "engine", "host", "cli"],
        ),
        (
            &["crates/connector/src/cost.rs"],
            &["connector", "engine", "host", "cli"],
        ),
        (&["crates/engine/src/budget.rs"], &["engine"]),
        (&["crates/wire-tools/src/lib.rs"], &["wire-tools"]),
        (&["docs/adr/0052.md", "justfile"], &[]),
        (
            &["crates/engine/Cargo.toml", "crates/host/src/lib.rs"],
            &["engine", "host", "cli"],
        ),
    ];
    for (changed, expected) in cases {
        assert_eq!(
            owned(&touched(&crates, changed)),
            dirs(expected),
            "{changed:?}"
        );
    }
}

#[test]
fn the_workspace_s_crates_build_on_their_dependencies_but_not_their_dev_dependencies() {
    let crates = crates(&crate::workspace_root()).unwrap();
    let wire = owned(&touched(&crates, &["crates/rdlt-wire/src/limits.rs"]));
    for proved in [
        "crates/rdlt-wire/",
        "crates/rdlt-connector/",
        "crates/rdlt-engine/",
    ] {
        assert!(wire.contains(proved), "{proved}: {wire:?}");
    }
    // The engine's tests build on the test kit; its proofs do not.
    let kit = owned(&touched(&crates, &["crates/rdlt-testkit/src/lib.rs"]));
    assert!(!kit.contains("crates/rdlt-engine/"), "{kit:?}");
    assert!(kit.contains("crates/rdlt-testkit/"), "{kit:?}");
}

#[test]
fn a_crate_that_holds_proofs_outside_the_workspace_is_named() {
    let crates = [krate("wire", &[]), krate("engine", &["wire"])];
    let proving = ["crates/wire/".to_owned(), "crates/engine/".to_owned()];
    assert!(outside(&crates, &proving).is_empty());
    let stray = [proving[0].clone(), "crates/old-wire/".to_owned()];
    assert_eq!(outside(&crates, &stray), ["crates/old-wire/"]);
}
