use std::collections::BTreeMap;
use std::sync::{Arc, LazyLock};
use std::time::UNIX_EPOCH;

use arrow_array::{Int64Array, RecordBatch};
use bytes::Bytes;
use parking_lot::Mutex;
use schemars::JsonSchema;
use serde::Deserialize;
use serde_json::json;

use super::{
    DestinationConnector, OpenContext, Opened, Session, TableChange, TableRef, TableWriter,
    WriteStats, destination_factory,
};
use crate::capabilities::Capabilities;
use crate::commit::{CommitKey, CommitMeta, Receipt, SegmentSet};
use crate::error::{ConnectorError, Result};
use crate::id::{Epoch, PipelineId, SchemaVersion, SegmentId, TablePath};
use crate::schema::TableSchema;
use crate::spec::ConnectContext;
use crate::state::StateRecord;
use crate::types::{Field, LogicalType};

type Journal = Arc<Mutex<Vec<String>>>;

static JOURNALS: LazyLock<Mutex<BTreeMap<String, Journal>>> = LazyLock::new(Mutex::default);

fn journal(name: &str) -> Journal {
    Arc::clone(JOURNALS.lock().entry(name.to_owned()).or_default())
}

#[derive(Deserialize, JsonSchema)]
struct RecorderConfig {
    journal: String,
    #[serde(default)]
    fail_discard: bool,
}

struct Recorder {
    journal: Journal,
    fail_discard: bool,
}

struct RecorderSession {
    journal: Journal,
    fail_discard: bool,
}

struct RecorderWriter(Journal);

impl DestinationConnector for Recorder {
    const ID: &'static str = "io.test.recorder";
    const VERSION: &'static str = "0.1.0";
    type Config = RecorderConfig;
    type Session = RecorderSession;

    fn capabilities(&self) -> Capabilities {
        Capabilities::minimal()
    }

    async fn connect(config: RecorderConfig, _context: &ConnectContext) -> Result<Self> {
        Ok(Self {
            journal: journal(&config.journal),
            fail_discard: config.fail_discard,
        })
    }

    async fn check(&self) -> Result<()> {
        self.journal.lock().push("check".to_owned());
        Ok(())
    }

    async fn open(&self, context: &OpenContext) -> Result<Opened<RecorderSession>> {
        self.journal
            .lock()
            .push(format!("open {}", context.pipeline));
        let state = vec![StateRecord {
            key: "k".to_owned(),
            value: Bytes::from_static(b"v"),
        }];
        Ok(Opened {
            session: RecorderSession {
                journal: Arc::clone(&self.journal),
                fail_discard: self.fail_discard,
            },
            epoch: Epoch(3),
            landed: None,
            state,
            owned: Vec::new(),
        })
    }
}

impl Session for RecorderSession {
    type Writer = RecorderWriter;

    async fn apply_schema(&mut self, change: &TableChange) -> Result<()> {
        let TableChange::Create { table, .. } = change else {
            return Err(ConnectorError::internal("only creates are expected"));
        };
        self.journal.lock().push(format!("create {}", table.name));
        Ok(())
    }

    async fn writer(&mut self, table: &TableRef) -> Result<RecorderWriter> {
        self.journal
            .lock()
            .push(format!("table writer {}", table.name));
        Ok(RecorderWriter(Arc::clone(&self.journal)))
    }

    async fn discard_staged(&mut self) -> Result<()> {
        self.journal.lock().push("discard".to_owned());
        if self.fail_discard {
            return Err(
                ConnectorError::internal("staging is unreachable").with_code("discard_failed")
            );
        }
        Ok(())
    }

    async fn commit(&mut self, meta: &CommitMeta) -> Result<Receipt> {
        self.journal.lock().push(format!("commit {}", meta.key.seq));
        Ok(Receipt {
            key: meta.key,
            committed_at: UNIX_EPOCH,
            rows: 1,
            bytes: 8,
        })
    }

    async fn close(self) -> Result<()> {
        self.journal.lock().push("close".to_owned());
        Ok(())
    }
}

impl TableWriter for RecorderWriter {
    async fn write(&mut self, segment: SegmentId, batch: RecordBatch) -> Result<()> {
        self.0
            .lock()
            .push(format!("write {segment} {}", batch.num_rows()));
        Ok(())
    }

    async fn flush(&mut self) -> Result<WriteStats> {
        self.0.lock().push("flush".to_owned());
        Ok(WriteStats { rows: 1, bytes: 8 })
    }
}

fn context() -> OpenContext {
    OpenContext {
        pipeline: PipelineId::parse("orders").unwrap(),
    }
}

fn table() -> TableRef {
    TableRef {
        path: TablePath::new(["orders"]).unwrap(),
        name: "orders".into(),
        version: SchemaVersion(1),
        generation: None,
        merge: None,
    }
}

#[tokio::test]
async fn open_discards_staging_before_the_engine_sees_the_session() {
    let destination = destination_factory::<Recorder>()
        .connect(json!({ "journal": "open" }), ConnectContext::new())
        .await
        .unwrap();
    let opened = destination.open(&context()).await.unwrap();
    assert_eq!(
        format!("{opened:?}"),
        "OpenedSession { epoch: Epoch(3), landed: None, state: 1, owned: 0, .. }"
    );
    assert_eq!(opened.epoch, Epoch(3));
    assert_eq!(opened.state.len(), 1);
    assert_eq!(*journal("open").lock(), ["open orders", "discard"]);
}

#[tokio::test]
async fn sessions_forward_every_call() {
    let destination = destination_factory::<Recorder>()
        .connect(json!({ "journal": "forward" }), ConnectContext::new())
        .await
        .unwrap();
    destination.check().await.unwrap();
    let mut session = destination.open(&context()).await.unwrap().session;
    let schema = TableSchema::new(vec![Field::new("id", LogicalType::Int64, false)]).unwrap();
    session
        .apply_schema(&TableChange::Create {
            table: table(),
            schema,
        })
        .await
        .unwrap();
    let mut writer = session.writer(&table()).await.unwrap();
    let batch =
        RecordBatch::try_from_iter([("id", Arc::new(Int64Array::from(vec![7])) as _)]).unwrap();
    writer.write(SegmentId(4), batch).await.unwrap();
    assert_eq!(
        writer.flush().await.unwrap(),
        WriteStats { rows: 1, bytes: 8 }
    );
    let meta = CommitMeta {
        key: CommitKey {
            epoch: Epoch(3),
            seq: 1,
        },
        after: None,
        segments: SegmentSet::from_iter([SegmentId(4)]),
        abandoned: SegmentSet::new(),
        state_delta: Vec::new(),
        finish_generations: Vec::new(),
        child_tables: Vec::new(),
        drop_tables: Vec::new(),
    };
    assert_eq!(session.commit(&meta).await.unwrap().rows, 1);
    session.close().await.unwrap();
    assert_eq!(
        *journal("forward").lock(),
        [
            "check",
            "open orders",
            "discard",
            "create orders",
            "table writer orders",
            "write 4 1",
            "flush",
            "commit 1",
            "close"
        ]
    );
}

#[tokio::test]
async fn a_failed_discard_closes_the_session_and_reports_the_discard_error() {
    let destination = destination_factory::<Recorder>()
        .connect(
            json!({ "journal": "discard_fails", "fail_discard": true }),
            ConnectContext::new(),
        )
        .await
        .unwrap();
    let error = destination.open(&context()).await.unwrap_err();
    assert_eq!(error.code(), Some("discard_failed"));
    assert_eq!(
        *journal("discard_fails").lock(),
        ["open orders", "discard", "close"]
    );
}

#[tokio::test]
async fn the_factory_publishes_identity_and_capabilities() {
    let factory = destination_factory::<Recorder>();
    assert_eq!(factory.spec().id.as_str(), "io.test.recorder");
    assert_eq!(factory.spec().config_schema["required"], json!(["journal"]));
    let destination = factory
        .connect(json!({ "journal": "caps" }), ConnectContext::new())
        .await
        .unwrap();
    assert_eq!(destination.capabilities(), &Capabilities::minimal());
    let missing = factory
        .connect(json!({}), ConnectContext::new())
        .await
        .err()
        .unwrap();
    assert_eq!(missing.code(), Some("config_invalid"));
}

#[test]
fn a_destinations_factory_debugs_as_its_role_and_id() {
    let factory = crate::factory::RoleFactory::Destination(destination_factory::<Recorder>());
    assert_eq!(
        format!("{factory:?}"),
        "Destination(ConnectorId(\"io.test.recorder\"))"
    );
}

#[test]
fn a_table_ref_lacking_any_member_it_writes_is_refused() {
    use super::{ChangeColumns, Deletion, HistoryColumns, MergeKey, RootKey};
    use crate::id::GenerationId;
    use rdlt_testkit::required::every_member_required;
    let history = HistoryColumns {
        valid_from: "from".into(),
        valid_to: "to".into(),
        is_current: "current".into(),
        row_hash: "hash".into(),
    };
    let full = TableRef {
        path: TablePath::new(["orders", "items"]).unwrap(),
        name: "orders__items".into(),
        version: SchemaVersion(3),
        generation: Some(GenerationId(2)),
        merge: Some(MergeKey {
            columns: vec!["id".into()],
            seq: "seq".into(),
            root: Some(RootKey {
                table: "orders".into(),
                id: "id".into(),
                seq: "root_seq".into(),
            }),
            changes: Some(ChangeColumns {
                op: "op".into(),
                unchanged: Some("unchanged".into()),
                deletion: Deletion::Soft { at: "at".into() },
            }),
            history: Some(history),
        }),
    };
    let mut bare = full.clone();
    bare.generation = None;
    if let Some(key) = bare.merge.as_mut() {
        key.root = None;
        key.changes = Some(ChangeColumns {
            op: "op".into(),
            unchanged: None,
            deletion: Deletion::Hard,
        });
        key.history = None;
    }
    let unkeyed = TableRef {
        merge: None,
        ..bare.clone()
    };
    for table in [full, bare, unkeyed] {
        every_member_required::<TableRef>(&serde_json::to_value(&table).unwrap());
    }
}

mod described {
    use serde_json::json;

    use super::{Recorder, context, journal};
    use crate::capabilities::Capabilities;
    use crate::destination_factory_from;
    use crate::id::{ConnectorId, Epoch};
    use crate::spec::{BoxFuture, ConnectContext, ConnectorSpec};

    fn spec() -> ConnectorSpec {
        ConnectorSpec {
            id: ConnectorId::parse("io.example.described").expect("a valid id"),
            version: "2.0.0".to_owned(),
            config_schema: json!({ "type": "object" }),
        }
    }

    /// What connects the recorder writing to `journal`, from the whole configuration.
    fn connect(
        journal: &'static str,
    ) -> impl Fn(serde_json::Value, ConnectContext) -> BoxFuture<'static, crate::Result<Recorder>>
    + Send
    + Sync
    + 'static {
        move |config, _context| {
            Box::pin(async move {
                assert_eq!(config, json!({ "given": true }), "the whole configuration");
                Ok(Recorder {
                    journal: super::journal(journal),
                    fail_discard: false,
                })
            })
        }
    }

    #[tokio::test]
    async fn a_described_destination_answers_its_spec_and_opens_its_connector_s_session() {
        let factory = destination_factory_from(spec(), connect("described"));
        assert_eq!(factory.spec(), &spec());
        assert!(!factory.reads_back());
        let destination = factory
            .connect(json!({ "given": true }), ConnectContext::new())
            .await
            .expect("it connects");
        assert_eq!(destination.capabilities(), &Capabilities::minimal());
        let opened = destination.open(&context()).await.expect("it opens");
        assert_eq!(opened.epoch, Epoch(3));
        assert_eq!(*journal("described").lock(), ["open orders", "discard"]);
    }

    #[cfg(feature = "certify")]
    mod readable {
        use std::sync::Arc;

        use arrow_array::{Int64Array, RecordBatch};
        use serde_json::json;

        use super::super::{Recorder, journal, table};
        use super::{connect, spec};
        use crate::capabilities::Capabilities;
        use crate::destination::{PublishedRows, ReadBack, TableRef};
        use crate::readable_destination_factory_from;
        use crate::spec::ConnectContext;

        impl ReadBack for Recorder {
            async fn published(&self, table: &TableRef, rows: PublishedRows) -> crate::Result<()> {
                self.journal
                    .lock()
                    .push(format!("published {}", table.name));
                let ids = Arc::new(Int64Array::from(vec![1, 2]));
                let batch = RecordBatch::try_from_iter([("id", ids as _)]).expect("a valid batch");
                rows.send(batch).await
            }
        }

        #[tokio::test]
        async fn a_described_readable_destination_reads_back_through_its_connector() {
            let factory = readable_destination_factory_from(spec(), connect("described_read"));
            assert_eq!(factory.spec(), &spec());
            assert!(factory.reads_back());
            let (destination, reader) = factory
                .connect_reading(json!({ "given": true }), ConnectContext::new())
                .await
                .expect("it connects reading");
            assert_eq!(destination.capabilities(), &Capabilities::minimal());
            let read = PublishedRows::gather(reader.as_ref(), &table()).await;
            let rows: usize = read
                .expect("it reads back")
                .iter()
                .map(RecordBatch::num_rows)
                .sum();
            assert_eq!(rows, 2);
            destination.check().await.expect("it checks");
            let connected = factory
                .connect(json!({ "given": true }), ConnectContext::new())
                .await
                .expect("it connects");
            connected.check().await.expect("it checks");
            assert_eq!(
                *journal("described_read").lock(),
                ["published orders", "check", "check"]
            );
        }
    }
}
