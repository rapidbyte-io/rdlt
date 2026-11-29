use std::sync::Arc;

use proptest::prelude::*;
use rdlt_connector::limits::MAX_TABLE_PATH_KEY_BYTES;

use super::{keys, nameable, segment};

#[test]
fn a_level_joins_its_keys_by_dots_and_escapes_those_they_hold() {
    let cases: [(&[&str], &str); 5] = [
        (&["items"], "items"),
        (&["a", "b"], "a.b"),
        (&["a.b"], "a\\.b"),
        (&["a\\", "b"], "a\\\\.b"),
        (&["a__b", "c"], "a__b.c"),
    ];
    for (path, expected) in cases {
        assert_eq!(&*segment(path), expected, "{path:?}");
        assert_eq!(keys(expected), path, "{expected}");
    }
}

#[test]
fn a_level_of_one_key_needing_no_escape_is_that_key_shared() {
    let key: Arc<str> = Arc::from("items");
    assert!(Arc::ptr_eq(&segment(&[Arc::clone(&key)]), &key));
    let dotted: Arc<str> = Arc::from("a.b");
    assert_eq!(&*segment(&[dotted]), "a\\.b");
    let escaping: Arc<str> = Arc::from("a\\b");
    assert_eq!(&*segment(&[escaping]), "a\\\\b");
}

#[test]
fn a_table_is_named_after_a_level_only_where_each_key_it_names_fits_a_table_paths_key() {
    let long = "k".repeat(MAX_TABLE_PATH_KEY_BYTES);
    let longer = "k".repeat(MAX_TABLE_PATH_KEY_BYTES + 1);
    let cases: [(&[&str], bool); 6] = [
        (&["a", "b"], true),
        (&[&long, &long], true),
        (&[""], false),
        (&["o", ""], false),
        (&[&longer], false),
        (&["a", &longer], false),
    ];
    for (path, named) in cases {
        assert_eq!(nameable(&segment(path)), named, "{path:?}");
    }
}

proptest! {
    #[test]
    fn a_level_names_the_one_column_path_it_was_made_of(
        path in prop::collection::vec("[ab.\\\\_]{0,4}", 1..4),
        other in prop::collection::vec("[ab.\\\\_]{0,4}", 1..4),
    ) {
        prop_assert_eq!(keys(&segment(&path)), path.clone());
        prop_assert_eq!(segment(&path) == segment(&other), path == other);
    }
}
