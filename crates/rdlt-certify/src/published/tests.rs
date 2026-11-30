use std::io;

use rdlt_connector::testing::Probe as _;
use rdlt_connector::{SchemaVersion, TablePath, TableRef};

use super::{read_back, within};
use crate::connect::described;
use crate::limits::{PUBLISHED_BYTES, PUBLISHED_ROWS};
use crate::target::Target;

#[test]
fn a_table_is_read_back_up_to_its_limits_and_no_further() {
    for limit in [PUBLISHED_BYTES, PUBLISHED_ROWS, 1, 0] {
        assert_eq!(within(0, limit, limit), Some(limit));
        assert_eq!(within(limit, 0, limit), Some(limit));
        assert_eq!(within(limit, 1, limit), None);
        assert_eq!(within(0, limit + 1, limit), None);
    }
    assert_eq!(
        within(PUBLISHED_BYTES - 10, 10, PUBLISHED_BYTES),
        Some(PUBLISHED_BYTES)
    );
    assert_eq!(within(PUBLISHED_BYTES - 10, 11, PUBLISHED_BYTES), None);
    assert_eq!(within(usize::MAX, 1, usize::MAX), None);
}

#[tokio::test]
async fn a_read_back_that_cannot_reach_its_destination_says_why_in_each_read() {
    let target = Target::connected(|| {
        Box::pin(async { Err(io::Error::other("the endpoint turned the call away")) })
    });
    let probe = read_back(&target, &serde_json::json!({}))
        .await
        .expect("a handshake that fails still gives a probe");
    let table = TableRef {
        path: TablePath::new(["events"]).expect("a valid path"),
        name: "events".into(),
        version: SchemaVersion(1),
        generation: None,
        merge: None,
    };
    let Err(error) = probe.published(&table).await else {
        panic!("a read-back of an unreached destination fails");
    };
    let shown = described(&error);
    assert!(
        shown.contains("the endpoint turned the call away"),
        "{shown}"
    );
}
