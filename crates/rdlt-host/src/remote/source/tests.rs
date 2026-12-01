use rdlt_connector::wire::Invalid;
use rdlt_connector::{Cursor, PartitionId};

use super::unsent;

fn reported(ids: &[&str]) -> Vec<(PartitionId, Cursor)> {
    let cursor = Cursor::new(1, b"1").unwrap();
    ids.iter()
        .map(|id| (PartitionId::parse(*id).unwrap(), cursor.clone()))
        .collect()
}

fn named(ids: &[&str]) -> Vec<String> {
    ids.iter().map(|id| (*id).to_owned()).collect()
}

#[test]
fn an_answer_names_partitions_of_its_report_each_once() {
    let report = reported(&["a", "b", "c"]);
    let answered = unsent(&report, named(&["c", "a"])).unwrap();
    let ids: Vec<&str> = answered.iter().map(PartitionId::as_str).collect();
    assert_eq!(ids, ["a", "c"]);
    assert!(unsent(&report, Vec::new()).unwrap().is_empty());
    assert!(matches!(
        unsent(&report, named(&["d"])),
        Err(Invalid::Unknown(_))
    ));
    assert!(matches!(
        unsent(&report, named(&["a", "a"])),
        Err(Invalid::Duplicate(_))
    ));
}
