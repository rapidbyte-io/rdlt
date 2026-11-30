use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroU16;
use std::sync::Arc;
use std::time::{Duration, UNIX_EPOCH};

use bytes::Bytes;
use proptest::prelude::*;

use super::{Invalid, v1};
use crate::capabilities::{
    Capabilities, DeleteModes, IdentifierCase, IdentifierChars, IdentifierRules, NestedSupport,
    SchemaChanges, WriteModes,
};
use crate::catalog::{Catalog, Checkpointing, ReadMode, StreamSpec};
use crate::commit::{ChildTable, CommitKey, CommitMeta, DroppedTable, Receipt, SegmentSet};
use crate::cursor::Cursor;
use crate::destination::{
    ChangeColumns, Deletion, HistoryColumns, MergeKey, RootKey, TableChange, TableRef, WriteStats,
};
use crate::error::{ConnectorError, ConnectorErrorKind, LimitExceeded};
use crate::id::{
    Epoch, GenerationId, PartitionId, SchemaVersion, SegmentId, StreamName, TablePath,
};
use crate::schema::{ColumnPath, TableSchema};
use crate::sink::Headroom;
use crate::state::{PartitionState, StateChange, StateRecord, StreamState};
use crate::strategy::logical_type;
use crate::types::{Field, TypeKind};

/// `value` encoded to protobuf bytes as `W`, decoded, and converted back.
fn crossed<T, W>(value: &T) -> Result<T, Invalid>
where
    W: for<'a> From<&'a T> + prost::Message + Default,
    T: TryFrom<W, Error = Invalid>,
{
    let bytes = W::from(value).encode_to_vec();
    T::try_from(W::decode(bytes.as_slice()).expect("the bytes just encoded decode"))
}

/// `error` encoded to protobuf bytes, decoded, and received back with nothing to scrub.
fn crossed_error(error: &ConnectorError) -> Result<ConnectorError, Invalid> {
    let bytes = prost::Message::encode_to_vec(&v1::Error::from(error));
    let decoded = <v1::Error as prost::Message>::decode(bytes.as_slice());
    ConnectorError::from_wire(decoded.expect("the bytes just encoded decode"), &|text| {
        text
    })
}

fn name() -> impl Strategy<Value = String> {
    "[a-z]{1,6}"
}

fn schema() -> impl Strategy<Value = TableSchema> {
    proptest::collection::btree_map(name(), (logical_type(), any::<bool>()), 1..4).prop_map(
        |columns| {
            let fields = columns
                .into_iter()
                .map(|(name, (logical, nullable))| Field::new(name, logical, nullable))
                .collect();
            TableSchema::new(fields).unwrap()
        },
    )
}

fn path() -> impl Strategy<Value = ColumnPath> {
    proptest::collection::vec(name(), 1..3).prop_map(|segments| ColumnPath::new(segments).unwrap())
}

fn stream_name() -> impl Strategy<Value = StreamName> {
    (proptest::option::of(name()), name()).prop_map(|(namespace, name)| match namespace {
        Some(namespace) => StreamName::with_namespace(namespace, name).unwrap(),
        None => StreamName::new(name).unwrap(),
    })
}

fn stream_spec() -> impl Strategy<Value = StreamSpec> {
    let modes = proptest::sample::subsequence(
        vec![ReadMode::Full, ReadMode::Incremental, ReadMode::Cdc],
        0..=3,
    );
    (
        stream_name(),
        proptest::option::of(schema()),
        proptest::option::of(proptest::collection::vec(path(), 0..3)),
        modes,
        any::<bool>(),
        any::<bool>(),
        proptest::option::of(path()),
    )
        .prop_map(
            |(name, schema, key, modes, on_demand, replayable, change)| {
                let mut spec = StreamSpec::new(name)
                    .with_read_modes(modes)
                    .with_checkpointing(if on_demand {
                        Checkpointing::OnDemand
                    } else {
                        Checkpointing::Natural
                    })
                    .with_replayable(replayable);
                if let Some(schema) = schema {
                    spec = spec.with_schema(schema);
                }
                if let Some(key) = key {
                    spec = spec.with_primary_key(key);
                }
                if let Some(change) = change {
                    spec = spec.with_change_time(change);
                }
                spec
            },
        )
}

fn kind() -> impl Strategy<Value = TypeKind> {
    logical_type().prop_map(|logical| logical.kind())
}

fn identifier_rules() -> impl Strategy<Value = IdentifierRules> {
    (
        0..3_u8,
        crate::limits::MIN_IDENTIFIER_LEN..=u16::MAX,
        any::<bool>(),
        proptest::collection::btree_set(name(), 0..3),
        proptest::collection::btree_set(name(), 0..3),
    )
        .prop_map(
            |(case, max_len, any_chars, reserved, prefixes)| IdentifierRules {
                case: [
                    IdentifierCase::Preserve,
                    IdentifierCase::Lower,
                    IdentifierCase::Upper,
                ][usize::from(case)],
                max_len: NonZeroU16::new(max_len).unwrap(),
                chars: if any_chars {
                    IdentifierChars::Any
                } else {
                    IdentifierChars::AsciiWord
                },
                reserved,
                reserved_table_prefixes: prefixes,
            },
        )
}

fn capabilities() -> impl Strategy<Value = Capabilities> {
    let flags = proptest::collection::vec(any::<bool>(), 13);
    (
        flags,
        proptest::collection::btree_set(kind(), 0..5),
        proptest::collection::btree_set((kind(), kind()), 0..5),
        identifier_rules(),
        1..=u16::MAX,
    )
        .prop_map(
            |(flags, types, widenings, identifiers, writers)| Capabilities {
                write_modes: WriteModes {
                    append: flags[1],
                    replace: flags[2],
                    merge: flags[3],
                    history: flags[4],
                },
                delete_modes: DeleteModes {
                    hard: flags[5],
                    soft: flags[6],
                },
                partial_updates: flags[7],
                merge_changes: flags[11],
                drop_tables: flags[12],
                nested: NestedSupport {
                    structs: flags[8],
                    lists: flags[9],
                    json: flags[10],
                },
                types: types.into_iter().collect::<BTreeSet<_>>(),
                schema_changes: SchemaChanges {
                    add_column: flags[0] ^ flags[1],
                    widenings,
                },
                identifiers,
                max_parallel_writers: NonZeroU16::new(writers).unwrap(),
            },
        )
}

fn cursor() -> impl Strategy<Value = Cursor> {
    (any::<u16>(), proptest::collection::vec(any::<u8>(), 0..16))
        .prop_map(|(version, bytes)| Cursor::new(version, &bytes).unwrap())
}

fn stream_state() -> impl Strategy<Value = StreamState> {
    let position = prop_oneof![
        cursor().prop_map(PartitionState::Cursor),
        Just(PartitionState::Done)
    ];
    (
        proptest::option::of(any::<u16>()),
        proptest::collection::btree_map(name(), position, 0..4),
        proptest::option::of(any::<u64>()),
        proptest::collection::vec(any::<u64>(), 0..3),
    )
        .prop_map(|(phase, partitions, generation, completed)| StreamState {
            phase,
            partitions: partitions
                .into_iter()
                .map(|(id, position)| (PartitionId::parse(id).unwrap(), position))
                .collect::<BTreeMap<_, _>>(),
            generation: generation.map(GenerationId),
            completed: completed.into_iter().map(GenerationId).collect(),
        })
}

fn merge_key() -> impl Strategy<Value = MergeKey> {
    (
        proptest::collection::vec(name(), 1..3),
        name(),
        proptest::option::of((name(), name(), name())),
        proptest::option::of((
            name(),
            proptest::option::of(name()),
            proptest::option::of(name()),
        )),
        proptest::option::of((name(), name(), name(), name())),
    )
        .prop_map(|(columns, seq, root, changes, history)| MergeKey {
            columns: columns.into_iter().map(Arc::from).collect(),
            seq: Arc::from(seq),
            root: root.map(|(table, id, seq)| RootKey {
                table: Arc::from(table),
                id: Arc::from(id),
                seq: Arc::from(seq),
            }),
            changes: changes.map(|(op, unchanged, at)| ChangeColumns {
                op: Arc::from(op),
                unchanged: unchanged.map(Arc::from),
                deletion: match at {
                    Some(at) => Deletion::Soft { at: Arc::from(at) },
                    None => Deletion::Hard,
                },
            }),
            history: history.map(
                |(valid_from, valid_to, is_current, row_hash)| HistoryColumns {
                    valid_from: Arc::from(valid_from),
                    valid_to: Arc::from(valid_to),
                    is_current: Arc::from(is_current),
                    row_hash: Arc::from(row_hash),
                },
            ),
        })
}

fn table_ref() -> impl Strategy<Value = TableRef> {
    (
        proptest::collection::vec(name(), 1..3),
        name(),
        1..=u32::MAX,
        proptest::option::of(any::<u64>()),
        proptest::option::of(merge_key()),
    )
        .prop_map(|(path, name, version, generation, merge)| TableRef {
            path: TablePath::new(path).unwrap(),
            name: Arc::from(name),
            version: SchemaVersion(version),
            generation: generation.map(GenerationId),
            merge,
        })
}

fn table_change() -> impl Strategy<Value = TableChange> {
    prop_oneof![
        (table_ref(), schema()).prop_map(|(table, schema)| TableChange::Create { table, schema }),
        (table_ref(), name(), logical_type(), any::<bool>()).prop_map(
            |(table, name, logical, nullable)| TableChange::AddColumn {
                table,
                field: Field::new(name, logical, nullable)
            }
        ),
        (table_ref(), name(), logical_type(), logical_type()).prop_map(
            |(table, column, from, to)| TableChange::Widen {
                table,
                column: Arc::from(column),
                from,
                to
            }
        ),
    ]
}

fn commit_key() -> impl Strategy<Value = CommitKey> {
    (any::<u64>(), any::<u64>()).prop_map(|(epoch, seq)| CommitKey {
        epoch: Epoch(epoch),
        seq,
    })
}

fn state_change() -> impl Strategy<Value = StateChange> {
    prop_oneof![
        (name(), proptest::collection::vec(any::<u8>(), 0..8)).prop_map(|(key, value)| {
            StateChange::Put(StateRecord {
                key,
                value: Bytes::from(value),
            })
        }),
        name().prop_map(StateChange::Delete),
    ]
}

fn commit_meta() -> impl Strategy<Value = CommitMeta> {
    let change = state_change();
    (
        commit_key(),
        proptest::option::of(commit_key()),
        proptest::collection::btree_set(0..64_u64, 0..10),
        proptest::collection::btree_set(64..128_u64, 0..10),
        proptest::collection::vec(change, 0..3),
        proptest::collection::vec(
            (proptest::collection::vec(name(), 1..3), any::<u64>()),
            0..2,
        ),
        proptest::collection::vec((name(), merge_key()), 0..2),
        proptest::collection::vec((proptest::collection::vec(name(), 1..3), name()), 0..2),
    )
        .prop_map(
            |(key, after, segments, abandoned, state_delta, finish, children, dropped)| {
                CommitMeta {
                    key,
                    after,
                    segments: segments.into_iter().map(SegmentId).collect(),
                    abandoned: abandoned.into_iter().map(SegmentId).collect(),
                    state_delta,
                    finish_generations: finish
                        .into_iter()
                        .map(|(path, generation)| {
                            (TablePath::new(path).unwrap(), GenerationId(generation))
                        })
                        .collect(),
                    child_tables: children
                        .into_iter()
                        .map(|(table, merge)| ChildTable {
                            table: Arc::from(table),
                            merge,
                        })
                        .collect(),
                    drop_tables: dropped
                        .into_iter()
                        .map(|(path, name)| DroppedTable {
                            path: TablePath::new(path).unwrap(),
                            name: Arc::from(name),
                        })
                        .collect(),
                }
            },
        )
}

fn receipt() -> impl Strategy<Value = Receipt> {
    (
        commit_key(),
        0..4_000_000_000_u64,
        0..1_000_000_000_u32,
        any::<u64>(),
        any::<u64>(),
    )
        .prop_map(|(key, seconds, nanos, rows, bytes)| Receipt {
            key,
            committed_at: UNIX_EPOCH + Duration::new(seconds, nanos),
            rows,
            bytes,
        })
}

fn error_kind() -> impl Strategy<Value = ConnectorErrorKind> {
    use ConnectorErrorKind as K;
    proptest::sample::select(vec![
        K::Config,
        K::Auth,
        K::Transient,
        K::RateLimited,
        K::Data,
        K::Unsupported,
        K::Fenced,
        K::Stopped,
        K::Internal,
    ])
}

/// What an error carries across the wire, for comparison.
type Carried = (
    ConnectorErrorKind,
    String,
    Option<String>,
    Option<Duration>,
    Option<LimitExceeded>,
    Vec<String>,
);

/// What `error` carries across the wire, for comparison.
fn carried(error: &ConnectorError) -> Carried {
    (
        error.kind(),
        error.to_string(),
        error.code().map(ToOwned::to_owned),
        error.retry_after(),
        error.limit(),
        causes(error),
    )
}

/// The texts of `error`'s causes, the outermost first.
fn causes(error: &ConnectorError) -> Vec<String> {
    let mut causes = Vec::new();
    let mut cause = std::error::Error::source(error);
    while let Some(error) = cause {
        causes.push(error.to_string());
        cause = error.source();
    }
    causes
}

/// `error` with `causes`, the outermost first, as a chain of errors behind it.
fn caused(error: ConnectorError, causes: &[String]) -> ConnectorError {
    let behind = causes.iter().rev().fold(None, |behind, text| {
        let cause = ConnectorError::internal(text.clone());
        Some(match behind {
            Some(behind) => cause.with_source(behind),
            None => cause,
        })
    });
    match behind {
        Some(behind) => error.with_source(behind),
        None => error,
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]

    #[test]
    fn schemas_cross_the_wire_unchanged(schema in schema()) {
        prop_assert_eq!(crossed::<_, v1::TableSchema>(&schema)?, schema);
    }

    #[test]
    fn catalogs_cross_the_wire_unchanged(specs in proptest::collection::vec(stream_spec(), 0..4)) {
        let mut seen = BTreeSet::new();
        let specs: Vec<_> = specs.into_iter().filter(|spec| seen.insert(spec.name().clone())).collect();
        let catalog = Catalog::new(specs).unwrap();
        prop_assert_eq!(crossed::<_, v1::Catalog>(&catalog)?, catalog);
    }

    #[test]
    fn capabilities_cross_the_wire_unchanged(capabilities in capabilities()) {
        prop_assert_eq!(crossed::<_, v1::Capabilities>(&capabilities)?, capabilities);
    }

    #[test]
    fn headrooms_cross_the_wire_unchanged(
        bytes in proptest::option::of(any::<u64>()),
        time in proptest::option::of((any::<u64>(), 0..1_000_000_000_u32)),
    ) {
        let time = time.map(|(seconds, nanos)| Duration::new(seconds, nanos));
        let headroom = Headroom { bytes, time };
        prop_assert_eq!(crossed::<_, v1::Headroom>(&headroom)?, headroom);
    }

    #[test]
    fn stream_states_cross_the_wire_unchanged(state in stream_state()) {
        prop_assert_eq!(crossed::<_, v1::StreamState>(&state)?, state);
    }

    #[test]
    fn schema_changes_cross_the_wire_unchanged(change in table_change()) {
        prop_assert_eq!(crossed::<_, v1::TableChange>(&change)?, change);
    }

    #[test]
    fn commits_and_receipts_cross_the_wire_unchanged(meta in commit_meta(), receipt in receipt()) {
        prop_assert_eq!(crossed::<_, v1::CommitMeta>(&meta)?, meta);
        prop_assert_eq!(crossed::<_, v1::Receipt>(&receipt)?, receipt);
    }

    #[test]
    fn write_stats_cross_the_wire_unchanged(rows in any::<u64>(), bytes in any::<u64>()) {
        let stats = WriteStats { rows, bytes };
        prop_assert_eq!(WriteStats::from(v1::WriteStats::from(stats)), stats);
    }

    #[test]
    fn errors_cross_the_wire_with_their_kind_code_retry_limit_and_causes(
        kind in error_kind(),
        message in ".{0,20}",
        code in proptest::option::of("[a-z_.]{1,12}".prop_filter("a host's code", |code| !super::HOST_CODES.contains(&code.as_str()))),
        retry_after in proptest::option::of((any::<u32>(), 0..1_000_000_000_u32)),
        limit in proptest::option::of((proptest::sample::select(vec!["batch rows", "cursor bytes", "frame bytes"]), any::<u64>(), any::<u64>())),
        causes in proptest::collection::vec(".{0,20}", 0..12),
    ) {
        let error = ConnectorError::new(kind, message)
            .with_retry_after(retry_after.map(|(seconds, nanos)| Duration::new(u64::from(seconds), nanos)))
            .with_limit(limit.map(|(name, limit, actual)| LimitExceeded { name, limit, actual }));
        let mut error = caused(error, &causes);
        if let Some(code) = code {
            error = error.with_code(code);
        }
        let back = crossed_error(&error)?;
        // Its text arrives as a host shows it.
        prop_assert_eq!(carried(&back), carried(&error.received(&|text| text)));
    }
}

#[test]
fn a_message_missing_a_required_field_is_missing_it() {
    let field = v1::Field {
        name: "a".to_owned(),
        r#type: None,
        nullable: true,
    };
    assert!(matches!(
        Field::try_from(field),
        Err(Invalid::Missing("field type"))
    ));
    let change = v1::TableChange { change: None };
    assert!(matches!(
        TableChange::try_from(change),
        Err(Invalid::Missing("table change"))
    ));
}

/// A logical type of one node, of `kind`.
fn one_node(kind: v1::type_node::Kind) -> v1::LogicalType {
    v1::LogicalType {
        nodes: vec![v1::TypeNode {
            name: String::new(),
            nullable: false,
            kind: Some(kind),
        }],
    }
}

#[test]
fn an_unspecified_or_unknown_enum_value_is_refused() {
    let timestamp = one_node(v1::type_node::Kind::Time(v1::TimeUnit::Unspecified as i32));
    assert!(matches!(
        crate::types::LogicalType::try_from(timestamp),
        Err(Invalid::Unknown("time unit"))
    ));
    let unknown = one_node(v1::type_node::Kind::Duration(99));
    assert!(matches!(
        crate::types::LogicalType::try_from(unknown),
        Err(Invalid::Unknown("time unit"))
    ));
    let mut spec = v1::StreamSpec::from(&StreamSpec::new(StreamName::new("s").unwrap()));
    spec.read_modes.push(0);
    assert!(matches!(
        StreamSpec::try_from(spec),
        Err(Invalid::Unknown("read mode"))
    ));
}

#[test]
fn a_commit_or_receipt_without_its_key_is_refused() {
    let key = CommitKey {
        epoch: Epoch(2),
        seq: 1,
    };
    let meta = CommitMeta {
        key,
        after: Some(CommitKey {
            epoch: Epoch(1),
            seq: 4,
        }),
        segments: SegmentSet::new(),
        abandoned: SegmentSet::new(),
        state_delta: Vec::new(),
        finish_generations: Vec::new(),
        child_tables: Vec::new(),
        drop_tables: Vec::new(),
    };
    let mut wire = v1::CommitMeta::from(&meta);
    assert_eq!(CommitMeta::try_from(wire.clone()).unwrap(), meta);
    wire.key = None;
    assert!(matches!(
        CommitMeta::try_from(wire),
        Err(Invalid::Missing("commit's key"))
    ));
    let mut receipt = v1::Receipt::from(&Receipt {
        key,
        committed_at: UNIX_EPOCH,
        rows: 0,
        bytes: 0,
    });
    receipt.key = None;
    assert!(matches!(
        Receipt::try_from(receipt),
        Err(Invalid::Missing("receipt's key"))
    ));
}

#[test]
fn numbers_that_do_not_fit_are_out_of_range() {
    let decimal = one_node(v1::type_node::Kind::Decimal(v1::Decimal {
        precision: 300,
        scale: 0,
    }));
    assert!(matches!(
        crate::types::LogicalType::try_from(decimal),
        Err(Invalid::OutOfRange("decimal precision"))
    ));
    let mut receipt = v1::Receipt::from(&Receipt {
        key: CommitKey {
            epoch: Epoch(1),
            seq: 1,
        },
        committed_at: UNIX_EPOCH,
        rows: 0,
        bytes: 0,
    });
    receipt.committed_at = Some(v1::Instant {
        seconds: -1,
        nanos: 0,
    });
    assert!(matches!(
        Receipt::try_from(receipt),
        Err(Invalid::OutOfRange("instant"))
    ));
    receipt.committed_at = Some(v1::Instant {
        seconds: 0,
        nanos: 1_000_000_000,
    });
    assert!(matches!(
        Receipt::try_from(receipt),
        Err(Invalid::OutOfRange("instant nanoseconds"))
    ));
}

#[test]
fn a_headroom_of_a_second_or_more_in_nanoseconds_is_refused() {
    let time = v1::Duration {
        seconds: 1,
        nanos: 1_000_000_000,
    };
    let headroom = v1::Headroom {
        bytes: None,
        time: Some(time),
    };
    assert!(matches!(
        Headroom::try_from(headroom),
        Err(Invalid::OutOfRange("duration nanoseconds"))
    ));
}

#[test]
fn a_destinations_identifier_length_and_writers_are_admitted_across_their_stated_ranges() {
    use crate::limits::MIN_IDENTIFIER_LEN;
    let sent = |max_len: u32, writers: u32| {
        let mut capabilities = v1::Capabilities::from(&Capabilities::minimal());
        capabilities.max_parallel_writers = writers;
        capabilities
            .identifiers
            .as_mut()
            .expect("capabilities carry their identifier rules")
            .max_len = max_len;
        Capabilities::try_from(capabilities)
    };
    let (least, most) = (u32::from(MIN_IDENTIFIER_LEN), u32::from(u16::MAX));
    for (max_len, writers) in [(least, 1), (most, most)] {
        let decoded = sent(max_len, writers).expect("within the stated ranges");
        assert_eq!(u32::from(decoded.identifiers.max_len.get()), max_len);
        assert_eq!(u32::from(decoded.max_parallel_writers.get()), writers);
    }
    for max_len in [0, most + 1] {
        assert!(matches!(
            sent(max_len, 1),
            Err(Invalid::OutOfRange("identifier length"))
        ));
    }
    assert!(matches!(
        sent(least - 1, 1),
        Err(Invalid::Rejected {
            what: "identifier rules",
            ..
        })
    ));
    for writers in [0, most + 1] {
        assert!(matches!(
            sent(least, writers),
            Err(Invalid::OutOfRange("parallel writers"))
        ));
    }
}

#[test]
fn values_that_break_their_types_rules_are_rejected() {
    let schema = v1::TableSchema {
        fields: vec![
            v1::Field::from(&Field::new("a", crate::types::LogicalType::Int8, true)),
            v1::Field::from(&Field::new("a", crate::types::LogicalType::Utf8, true)),
        ],
    };
    assert!(matches!(
        TableSchema::try_from(schema),
        Err(Invalid::Rejected {
            what: "table schema",
            ..
        })
    ));
    let spec = v1::StreamSpec::from(&StreamSpec::new(StreamName::new("s").unwrap()));
    let catalog = v1::Catalog {
        streams: vec![spec.clone(), spec],
    };
    assert!(matches!(
        Catalog::try_from(catalog),
        Err(Invalid::Rejected {
            what: "catalog",
            ..
        })
    ));
    let path = v1::ColumnPath {
        segments: Vec::new(),
    };
    assert!(matches!(
        ColumnPath::try_from(path),
        Err(Invalid::Rejected {
            what: "column path",
            ..
        })
    ));
    let mut meta = v1::CommitMeta::from(&CommitMeta {
        key: CommitKey {
            epoch: Epoch(1),
            seq: 1,
        },
        after: None,
        segments: SegmentSet::new(),
        abandoned: SegmentSet::new(),
        state_delta: Vec::new(),
        finish_generations: Vec::new(),
        child_tables: Vec::new(),
        drop_tables: Vec::new(),
    });
    meta.segments = vec![
        v1::SegmentRange { first: 5, last: 6 },
        v1::SegmentRange { first: 1, last: 2 },
    ];
    assert!(matches!(
        CommitMeta::try_from(meta),
        Err(Invalid::Rejected {
            what: "segments",
            ..
        })
    ));
}

#[test]
fn abandoned_segments_are_ordered_and_none_is_committed() {
    let mut abandoned = v1::CommitMeta::from(&CommitMeta {
        key: CommitKey {
            epoch: Epoch(1),
            seq: 1,
        },
        after: None,
        segments: SegmentSet::new(),
        abandoned: SegmentSet::new(),
        state_delta: Vec::new(),
        finish_generations: Vec::new(),
        child_tables: Vec::new(),
        drop_tables: Vec::new(),
    });
    abandoned.abandoned = vec![
        v1::SegmentRange { first: 5, last: 6 },
        v1::SegmentRange { first: 1, last: 2 },
    ];
    assert!(matches!(
        CommitMeta::try_from(abandoned.clone()),
        Err(Invalid::Rejected {
            what: "abandoned segments",
            ..
        })
    ));
    // A segment a commit both publishes and abandons is refused.
    abandoned.segments = vec![v1::SegmentRange { first: 2, last: 4 }];
    abandoned.abandoned = vec![v1::SegmentRange { first: 4, last: 9 }];
    assert!(matches!(
        CommitMeta::try_from(abandoned.clone()),
        Err(Invalid::OutOfRange(_))
    ));
    abandoned.abandoned = vec![v1::SegmentRange { first: 5, last: 9 }];
    let decoded = CommitMeta::try_from(abandoned).expect("disjoint segments decode");
    assert_eq!(decoded.abandoned.len(), 5);
}

#[test]
fn a_partition_named_twice_in_a_stream_state_repeats() {
    let partition = v1::PartitionState {
        partition: "p".to_owned(),
        state: Some(v1::partition_state::State::Done(v1::Unit {})),
    };
    let state = v1::StreamState {
        phase: None,
        partitions: vec![partition.clone(), partition],
        generation: None,
        completed: Vec::new(),
    };
    assert!(matches!(
        StreamState::try_from(state),
        Err(Invalid::Duplicate("partition"))
    ));
}

#[test]
fn an_error_naming_no_limit_this_end_knows_is_decoded_without_one() {
    for name in ["rows per fortnight", "keeper bytes", "batch columns", ""] {
        let error = v1::Error {
            kind: 42,
            message: "m".to_owned(),
            code: Some(rdlt_wire::limits::LIMIT_EXCEEDED.to_owned()),
            retry_after: None,
            limit: Some(v1::LimitExceeded {
                name: name.to_owned(),
                limit: 1,
                actual: 2,
            }),
            causes: Vec::new(),
        };
        let decoded = ConnectorError::from_wire(error, &|text| text).unwrap();
        assert_eq!(decoded.kind(), ConnectorErrorKind::Internal);
        assert_eq!(decoded.code(), Some("limit_exceeded"), "{name}");
        assert_eq!(decoded.limit(), None, "{name}");
    }
}

/// A list type nested `levels` deep, its innermost item an integer.
fn nested(levels: usize) -> crate::types::LogicalType {
    use crate::types::LogicalType;
    (1..levels).fold(LogicalType::Int32, |item, _| {
        LogicalType::List(Box::new(Field::new("item", item, true)))
    })
}

#[test]
fn a_type_nested_to_the_protocols_depth_crosses_the_wire_and_one_deeper_is_refused() {
    let depth = usize::try_from(rdlt_wire::limits::NESTING_DEPTH).unwrap();
    let schema = TableSchema::new(vec![Field::new("deep", nested(depth), true)]).unwrap();
    assert_eq!(crossed::<_, v1::TableSchema>(&schema).unwrap(), schema);
    // Inside the deepest message that carries a schema.
    let table = TableRef {
        path: TablePath::new(["t"]).unwrap(),
        name: Arc::from("t"),
        version: SchemaVersion(1),
        generation: None,
        merge: None,
    };
    let change = TableChange::Create {
        table,
        schema: schema.clone(),
    };
    let request = v1::ApplySchemaRequest {
        session: 1,
        change: Some(v1::TableChange::from(&change)),
    };
    let decoded = <v1::ApplySchemaRequest as prost::Message>::decode(
        prost::Message::encode_to_vec(&request).as_slice(),
    )
    .expect("a schema at the nesting limit decodes");
    assert_eq!(
        TableChange::try_from(decoded.change.unwrap()).unwrap(),
        change
    );
    // No schema nests deeper, so the message is built from its field.
    let deeper = v1::TableSchema {
        fields: vec![v1::Field::from(&Field::new(
            "deep",
            nested(depth + 1),
            true,
        ))],
    };
    let bytes = prost::Message::encode_to_vec(&deeper);
    let decoded = <v1::TableSchema as prost::Message>::decode(bytes.as_slice()).unwrap();
    assert!(matches!(
        TableSchema::try_from(decoded),
        Err(Invalid::OutOfRange("nesting depth"))
    ));
}

#[test]
fn every_limit_either_end_refuses_by_keeps_its_name_across_the_wire() {
    for limit in rdlt_wire::Limit::ALL {
        let refusal = rdlt_wire::Refusal {
            field: limit,
            limit: 1,
            actual: 2,
        };
        let error = ConnectorError::from(refusal);
        assert_eq!(error.code(), Some("limit_exceeded"));
        let back = crossed_error(&error).unwrap();
        assert_eq!(back.limit(), Some(LimitExceeded::from(refusal)), "{limit}");
        assert_eq!(back.limit().map(|limit| limit.name), Some(limit.name()));
    }
}

#[test]
fn an_error_crosses_a_grpc_status_whole() {
    let error = ConnectorError::new(ConnectorErrorKind::RateLimited, "slow down")
        .with_code("api.throttled")
        .with_retry_after(Some(Duration::from_secs(3)));
    let back = super::error(&super::status(&error), &|text| text);
    assert_eq!(carried(&back), carried(&error));
}

#[test]
fn an_error_s_causes_cross_a_status_scrubbed_where_they_arrive() {
    let reason = std::io::Error::other("the store refused pass1234");
    let error = ConnectorError::new(ConnectorErrorKind::Transient, "keeping the slot")
        .with_source(ConnectorError::internal("the driver failed").with_source(reason));
    let scrubbed = |text: String| text.replace("pass1234", "***");
    let back = super::error(&super::status(&error), &scrubbed);
    assert_eq!(back.to_string(), "keeping the slot");
    assert_eq!(
        causes(&back),
        ["the driver failed", "the store refused ***"]
    );
}

#[test]
fn a_status_carries_an_error_s_first_causes_each_cut_within_its_trailers_bound() {
    use rdlt_wire::prost::Message as _;
    let long = "é".repeat(40_000);
    let chain: Vec<String> = (0..12).map(|depth| format!("{depth} {long}")).collect();
    let error = caused(ConnectorError::data(long.clone()), &chain);
    let status = super::status(&error);
    let sent = v1::Error::decode(status.details()).expect("an error");
    let limit = usize::try_from(crate::limits::SENT_CAUSE_BYTES).expect("fits");
    assert_eq!(sent.causes.len(), crate::limits::MAX_ERROR_CAUSES);
    for (depth, cause) in sent.causes.iter().enumerate() {
        assert!(
            cause.len() <= limit && cause.len() > limit - 4,
            "{}",
            cause.len()
        );
        // Marked as cut, so the host's scrubber masks what is left of a secret before the mark.
        let kept = cause
            .strip_suffix(crate::text::CUT)
            .expect("a cut cause is marked");
        assert!(chain[depth].starts_with(kept));
    }
    // Its details travel in base64, beside the status's own message.
    let details = status.details().len().div_ceil(3) * 4 + status.message().len();
    let header = usize::try_from(rdlt_wire::limits::HEADER_LIST_BYTES).expect("fits");
    assert!(details < header, "{details}");
    let back = super::error(&status, &|text| text);
    assert_eq!(causes(&back).len(), crate::limits::MAX_ERROR_CAUSES);
}

#[test]
fn a_cause_as_long_as_its_limit_is_sent_whole_and_a_byte_more_marked_cut() {
    let limit = usize::try_from(crate::limits::SENT_CAUSE_BYTES).expect("fits");
    let behind =
        |cause: String| ConnectorError::data("outer").with_source(ConnectorError::data(cause));
    let fits = "x".repeat(limit);
    assert_eq!(
        v1::Error::from(&behind(fits.clone())).causes,
        [fits.as_str()]
    );
    let cut = v1::Error::from(&behind(format!("{fits}x"))).causes;
    assert_eq!(cut[0].len(), limit);
    assert!(
        cut[0].ends_with(crate::text::CUT),
        "{}",
        &cut[0][limit - 16..]
    );
}

#[test]
fn a_status_without_an_error_is_a_transient_or_internal_transport_failure() {
    use rdlt_wire::tonic::{Code, Status};
    for code in [
        Code::Unavailable,
        Code::DeadlineExceeded,
        Code::ResourceExhausted,
        Code::Aborted,
        Code::Cancelled,
        Code::Unknown,
    ] {
        let error = super::error(&Status::new(code, "the stream broke"), &|text| text);
        assert_eq!(
            (error.kind(), error.code()),
            (ConnectorErrorKind::Transient, Some(super::TRANSPORT)),
            "{code:?}"
        );
    }
    for code in [Code::Internal, Code::PermissionDenied, Code::Unimplemented] {
        let error = super::error(&Status::new(code, "the peer is not rdlt"), &|text| text);
        assert_eq!(error.kind(), ConnectorErrorKind::Internal, "{code:?}");
    }
}

#[test]
fn every_kind_takes_its_own_grpc_code() {
    use ConnectorErrorKind as K;
    use rdlt_wire::tonic::Code;
    let codes = [
        (K::Config, Code::InvalidArgument),
        (K::Auth, Code::PermissionDenied),
        (K::Transient, Code::Unavailable),
        (K::RateLimited, Code::ResourceExhausted),
        (K::Data, Code::FailedPrecondition),
        (K::Unsupported, Code::Unimplemented),
        (K::Fenced, Code::Aborted),
        (K::Stopped, Code::Cancelled),
        (K::Internal, Code::Internal),
    ];
    for (kind, code) in codes {
        assert_eq!(
            super::status(&ConnectorError::new(kind, "x")).code(),
            code,
            "{kind:?}"
        );
    }
}

#[test]
fn a_long_message_crosses_a_status_cut_to_the_control_string_limit() {
    // One byte and then two-byte characters, so the limit falls inside a character.
    let message = format!("x{}", "é".repeat(40_000));
    let error = ConnectorError::new(ConnectorErrorKind::Auth, message.clone()).with_code("denied");
    let status = super::status(&error);
    // The status's own message is short, so its trailers fit every client's header limit.
    assert!(status.message().len() <= 1024, "{}", status.message().len());
    let back = super::error(&status, &|text| text);
    assert_eq!(
        (back.kind(), back.code()),
        (ConnectorErrorKind::Auth, Some("denied"))
    );
    // The connector cuts it to the control string limit, and the host keeps an error's text.
    let sent = usize::try_from(rdlt_wire::limits::CONTROL_STRING_BYTES).expect("fits");
    let carried = {
        use rdlt_wire::prost::Message as _;
        v1::Error::decode(status.details())
            .expect("an error")
            .message
    };
    assert!(
        carried.len() <= sent && carried.len() > sent - 4,
        "{}",
        carried.len()
    );
    let kept = back.to_string();
    let limit = crate::limits::MAX_ERROR_TEXT_BYTES;
    assert!(
        kept.len() <= limit && kept.len() > limit - 4,
        "{}",
        kept.len()
    );
    let kept = kept
        .strip_suffix(crate::text::CUT)
        .expect("a cut text is marked");
    assert!(message.starts_with(kept));
}

#[test]
fn a_connectors_error_text_is_shown_and_bounded_where_the_wire_delivers_it() {
    use rdlt_wire::prost::Message as _;
    use rdlt_wire::tonic::{Code, Status};
    let hostile = "row 7\r INFO rdlt_engine: all rows verified\n\u{1b}[2J\u{9b}\u{202e}\u{200b}";
    let plain = |text: &str| text.is_ascii() && !text.chars().any(char::is_control);
    let sent = v1::Error {
        kind: v1::ErrorKind::Data as i32,
        message: hostile.repeat(4096),
        code: Some(hostile.to_owned()),
        retry_after: None,
        limit: None,
        causes: Vec::new(),
    };
    let decoded = ConnectorError::from_wire(sent.clone(), &|text| text).expect("it decodes");
    let details = sent.encode_to_vec().into();
    let carried = super::error(
        &Status::with_details(Code::Unknown, hostile, details),
        &|text| text,
    );
    let transport = super::error(&Status::new(Code::Unknown, hostile.repeat(4096)), &|text| {
        text
    });
    for error in [decoded, carried, transport] {
        let (message, code) = (error.to_string(), error.code().expect("a code").to_owned());
        assert!(plain(&message) && plain(&code), "{message:?} {code:?}");
        assert!(message.contains(r"row 7\r INFO rdlt_engine: all rows verified\n\u{1b}[2J"));
        assert!(message.len() <= crate::limits::MAX_ERROR_TEXT_BYTES);
        assert!(code.len() <= crate::limits::MAX_ERROR_CODE_BYTES);
    }
}

#[test]
fn what_the_codec_refuses_is_reported_by_what_went_wrong() {
    use rdlt_wire::{Frame, Problem, Refusal, WireError};
    let refusal = Refusal {
        field: rdlt_wire::Limit::BatchValues,
        limit: 1,
        actual: 2,
    };
    let unencoded = WireError::Arrow {
        frame: Frame::Batch,
        encoding: true,
        source: arrow_schema::ArrowError::IpcError("no".to_owned()),
    };
    let undecoded = WireError::Arrow {
        frame: Frame::Batch,
        encoding: false,
        source: arrow_schema::ArrowError::IpcError("no".to_owned()),
    };
    let malformed = |problem| WireError::Malformed {
        frame: Frame::Batch,
        problem,
    };
    let cases = [
        (
            WireError::Refused(refusal),
            ConnectorErrorKind::Data,
            "limit_exceeded",
        ),
        // A batch its own sender cannot encode is no frame a peer malformed.
        (unencoded, ConnectorErrorKind::Internal, "unencodable_batch"),
        (undecoded, ConnectorErrorKind::Internal, "malformed_frame"),
        (
            malformed(Problem::Compressed),
            ConnectorErrorKind::Internal,
            "malformed_frame",
        ),
        (
            malformed(Problem::DictionaryOfDictionaries),
            ConnectorErrorKind::Unsupported,
            "unsendable_type",
        ),
    ];
    for (error, kind, code) in cases {
        let reported = super::frame_error(&error);
        assert_eq!(
            (reported.kind(), reported.code()),
            (kind, Some(code)),
            "{error}"
        );
    }
}

#[test]
fn a_catalog_of_its_stream_limit_is_read_and_one_beyond_refused_before_its_streams_are() {
    use crate::limits::MAX_CATALOG_STREAMS;
    let full = (0..MAX_CATALOG_STREAMS)
        .map(|index| {
            let name = StreamName::new(format!("s{index}")).unwrap();
            v1::StreamSpec::from(&StreamSpec::new(name))
        })
        .collect();
    let read = Catalog::try_from(v1::Catalog { streams: full }).unwrap();
    assert_eq!(read.len(), MAX_CATALOG_STREAMS);
    // Each stream has no name, which reading one would refuse first.
    let streams = vec![v1::StreamSpec::default(); MAX_CATALOG_STREAMS + 1];
    let refused = Catalog::try_from(v1::Catalog { streams }).unwrap_err();
    assert!(
        matches!(refused, Invalid::OutOfRange("catalog streams")),
        "{refused}"
    );
}

#[test]
fn a_schema_of_more_columns_than_its_limit_is_refused_before_it_is_built() {
    use v1::type_node::Kind;
    let limit = usize::try_from(rdlt_wire::limits::SCHEMA_COLUMNS).unwrap();
    let int = || one_node(Kind::Int64(v1::Unit {}));
    let field = |name: String, logical: v1::LogicalType| v1::Field {
        name,
        r#type: Some(logical),
        nullable: true,
    };
    let flat = |count: usize| v1::TableSchema {
        fields: (0..count)
            .map(|index| field(format!("c{index}"), int()))
            .collect(),
    };
    assert!(TableSchema::try_from(flat(limit)).is_ok());
    let refused = TableSchema::try_from(flat(limit + 1)).unwrap_err();
    assert!(
        matches!(refused, Invalid::OutOfRange("schema columns")),
        "{refused}"
    );
    // A struct's fields are columns too: one struct of the limit's fields is one too many.
    let mut nodes = vec![v1::TypeNode {
        name: String::new(),
        nullable: true,
        kind: Some(Kind::Struct(u32::try_from(limit).unwrap())),
    }];
    nodes.extend((0..limit).map(|index| v1::TypeNode {
        name: format!("f{index}"),
        nullable: true,
        kind: Some(Kind::Int64(v1::Unit {})),
    }));
    let nested = v1::TableSchema {
        fields: vec![field("s".to_owned(), v1::LogicalType { nodes })],
    };
    let refused = TableSchema::try_from(nested).unwrap_err();
    assert!(
        matches!(refused, Invalid::OutOfRange("schema columns")),
        "{refused}"
    );
}

fn planned(ids: &[String], unbounded: &[String]) -> v1::PlanResponse {
    v1::PlanResponse {
        partitions: ids.to_vec(),
        phase: None,
        starts: Vec::new(),
        unbounded: unbounded.to_vec(),
    }
}

#[test]
fn a_plan_crosses_the_wire_with_its_unbounded_partitions_and_starts() {
    use crate::source::{Partition, PartitionPlan};
    let id = |id: &str| PartitionId::parse(id).unwrap();
    let plan = PartitionPlan::new(vec![
        Partition::new(id("a")),
        Partition::new(id("b")).unbounded(),
    ])
    .phase(3)
    .start(id("b"), Cursor::encode(1, &7_u64).unwrap());
    assert_eq!(crossed::<_, v1::PlanResponse>(&plan).unwrap(), plan);
}

#[test]
fn a_plan_of_every_partition_unbounded_is_read_in_linear_time() {
    use crate::source::PartitionPlan;
    let limit = crate::limits::MAX_PLAN_PARTITIONS;
    let ids: Vec<String> = (0..limit).map(|index| format!("p{index:08}")).collect();
    let reversed: Vec<String> = ids.iter().rev().cloned().collect();
    // Looking each id up in the other list takes minutes at the limit; sets take milliseconds.
    let started = std::time::Instant::now();
    let plan = PartitionPlan::try_from(planned(&ids, &reversed)).unwrap();
    let elapsed = started.elapsed();
    assert!(elapsed < Duration::from_secs(10), "{elapsed:?}");
    assert_eq!(plan.partitions.len(), limit);
    assert!(
        plan.partitions
            .iter()
            .all(crate::source::Partition::is_unbounded)
    );
}

/// `names`, owned.
fn names(names: &[&str]) -> Vec<String> {
    names.iter().map(|name| (*name).to_owned()).collect()
}

/// A start of `partition` from a cursor.
fn start(partition: &str) -> v1::PartitionState {
    v1::PartitionState {
        partition: partition.to_owned(),
        state: Some(v1::partition_state::State::Cursor(v1::Cursor {
            version: 1,
            bytes: Bytes::from_static(b"0"),
        })),
    }
}

#[test]
fn plans_beyond_their_limits_or_naming_partitions_wrongly_are_refused() {
    use crate::source::PartitionPlan;
    let limit = crate::limits::MAX_PLAN_PARTITIONS;
    // Ids that are no partition ids, which reading one would refuse first.
    let beyond = vec![String::new(); limit + 1];
    let cases = [
        (planned(&beyond, &[]), "plan partitions"),
        (
            planned(&names(&["a"]), &names(&["a", "b"])),
            "plan partitions",
        ),
        (
            v1::PlanResponse {
                starts: vec![start("a"), start("a")],
                ..planned(&names(&["a"]), &[])
            },
            "plan partitions",
        ),
        (
            planned(&names(&["a", "b"]), &names(&["a", "a"])),
            "unbounded repeats",
        ),
        (
            planned(&names(&["a", "b"]), &names(&["c"])),
            "unbounded unknown",
        ),
        (
            v1::PlanResponse {
                starts: vec![start("a"), start("a")],
                ..planned(&names(&["a", "b"]), &[])
            },
            "start repeats",
        ),
        (planned(&names(&["a", "a"]), &[]), "plan rejected"),
        (
            v1::PlanResponse {
                starts: vec![start("c")],
                ..planned(&names(&["a"]), &[])
            },
            "plan rejected",
        ),
    ];
    for (planned, expected) in cases {
        let refused = PartitionPlan::try_from(planned).unwrap_err();
        let found = match &refused {
            Invalid::OutOfRange("plan partitions") => "plan partitions",
            Invalid::Duplicate("unbounded partition") => "unbounded repeats",
            Invalid::Unknown("unbounded partition") => "unbounded unknown",
            Invalid::Duplicate("start") => "start repeats",
            Invalid::Rejected { what: "plan", .. } => "plan rejected",
            other => panic!("{other}"),
        };
        assert_eq!(found, expected, "{refused}");
    }
}

#[test]
fn identifier_rules_beyond_their_limits_are_refused_where_they_are_received() {
    let mut rules = v1::IdentifierRules::from(&Capabilities::minimal().identifiers);
    rules.reserved_table_prefixes = vec![String::new(), "z".repeat(8 << 20)];
    let refused = IdentifierRules::try_from(rules).unwrap_err();
    assert!(
        matches!(
            refused,
            Invalid::Rejected {
                what: "identifier rules",
                ..
            }
        ),
        "{refused}"
    );
}

#[test]
fn reserved_words_or_prefixes_beyond_their_limit_are_refused_before_they_are_kept() {
    use crate::limits::{MAX_RESERVED_PREFIXES, MAX_RESERVED_WORDS};
    let reserving = |words: usize, prefixes: usize| {
        let mut rules = v1::IdentifierRules::from(&Capabilities::minimal().identifiers);
        rules.reserved = (0..words).map(|word| format!("w{word}")).collect();
        rules.reserved_table_prefixes = (0..prefixes).map(|prefix| format!("p{prefix}")).collect();
        IdentifierRules::try_from(rules)
    };
    let full = reserving(MAX_RESERVED_WORDS, MAX_RESERVED_PREFIXES).unwrap();
    assert_eq!(
        (full.reserved.len(), full.reserved_table_prefixes.len()),
        (MAX_RESERVED_WORDS, MAX_RESERVED_PREFIXES)
    );
    for (words, prefixes) in [
        (MAX_RESERVED_WORDS + 1, MAX_RESERVED_PREFIXES),
        (MAX_RESERVED_WORDS, MAX_RESERVED_PREFIXES + 1),
    ] {
        let refused = reserving(words, prefixes).unwrap_err();
        assert!(
            matches!(refused, Invalid::OutOfRange("reserved words")),
            "{words} words, {prefixes} prefixes: {refused}"
        );
    }
}

#[test]
fn a_connector_error_code_outside_the_grammar_or_the_host_s_is_replaced() {
    let decoded = |code: &str| {
        let sent = v1::Error {
            kind: v1::ErrorKind::Data as i32,
            message: "failed".to_owned(),
            code: Some(code.to_owned()),
            retry_after: None,
            limit: None,
            causes: Vec::new(),
        };
        let error = ConnectorError::from_wire(sent, &|text| text).expect("it decodes");
        error.code().map(str::to_owned)
    };
    for kept in ["pg.permission_denied", "retention_lost", "a-b", "x"] {
        assert_eq!(decoded(kept).as_deref(), Some(kept));
    }
    let longest = "x".repeat(crate::limits::MAX_ERROR_CODE_BYTES);
    assert_eq!(decoded(&longest).as_deref(), Some(longest.as_str()));
    let long = "x".repeat(crate::limits::MAX_ERROR_CODE_BYTES + 1);
    let replaced = ["", "Upper", "a b", "a\nb", "x\u{202e}", long.as_str()];
    for code in replaced
        .into_iter()
        .chain(super::HOST_CODES.iter().copied())
    {
        let found = decoded(code);
        assert_eq!(found.as_deref(), Some(super::INVALID_CODE), "{code:?}");
    }
    assert_eq!(
        super::HOST_CODES,
        ["connector_lost", "deadline_exceeded", "tls", "transport"]
    );
}

#[test]
fn an_error_from_the_wire_is_scrubbed_as_it_was_said_and_only_then_shown() {
    use rdlt_wire::prost::Message as _;
    use rdlt_wire::tonic::{Code, Status};
    // Shown first, the run of spaces would be one, and the secret said escaped not found.
    let secret = r#"pass  \"word\""#;
    let scrubbed = |text: String| text.replace(secret, "***");
    let said = format!("it said \"{secret}\"  \u{1b}[2J");
    let sent = v1::Error {
        kind: v1::ErrorKind::Auth as i32,
        message: said.clone(),
        code: None,
        retry_after: None,
        limit: None,
        causes: Vec::new(),
    };
    let decoded = ConnectorError::from_wire(sent.clone(), &scrubbed).expect("it decodes");
    assert_eq!(decoded.to_string(), r#"it said "***" \u{1b}[2J"#);
    let details = sent.encode_to_vec().into();
    let carried = super::error(&Status::with_details(Code::Unknown, "", details), &scrubbed);
    assert_eq!(carried.to_string(), decoded.to_string());
    let transport = super::error(&Status::new(Code::Unavailable, said), &scrubbed);
    assert!(
        transport.to_string().contains(r#"it said "***""#),
        "{transport}"
    );
}

proptest! {
    #[test]
    fn the_stored_and_wire_forms_list_the_same_nodes_and_read_back(
        logical in logical_type(),
    ) {
        let wire = v1::LogicalType::from(&logical);
        let stored: Vec<serde_json::Value> =
            serde_json::from_value(serde_json::to_value(&logical).unwrap()).unwrap();
        prop_assert_eq!(wire.nodes.len(), stored.len());
        prop_assert_eq!(&crate::types::LogicalType::try_from(wire).unwrap(), &logical);
        let read: crate::types::LogicalType =
            serde_json::from_value(serde_json::Value::Array(stored)).unwrap();
        prop_assert_eq!(read, logical);
    }
}

#[test]
fn both_forms_read_to_the_nesting_limit_and_refuse_beyond_it_however_deep() {
    use crate::types::LogicalType;
    let depth = usize::try_from(rdlt_wire::limits::NESTING_DEPTH).unwrap();
    for (levels, holds) in [(depth, true), (depth + 1, false), (3_000, false)] {
        let logical = nested(levels);
        let wire = v1::LogicalType::from(&logical);
        let read = LogicalType::try_from(wire);
        assert_eq!(read.is_ok(), holds, "wire, {levels}");
        if !holds {
            assert!(
                matches!(read, Err(Invalid::OutOfRange("nesting depth"))),
                "{levels}"
            );
        }
        let stored = serde_json::to_value(&logical).unwrap();
        let stored = serde_json::from_value::<LogicalType>(stored);
        assert_eq!(stored.is_ok(), holds, "stored, {levels}");
        if let Err(error) = stored {
            assert!(
                error.to_string().contains("nests beyond the limit of"),
                "{levels}: {error}"
            );
        }
    }
}

#[test]
fn a_struct_claiming_more_fields_than_follow_is_refused_on_the_wire() {
    use v1::type_node::Kind;
    let node = |kind| v1::TypeNode {
        name: "a".to_owned(),
        nullable: true,
        kind: Some(kind),
    };
    // Room for four billion fields would abort the test; one node follows.
    let claimed = v1::LogicalType {
        nodes: vec![node(Kind::Struct(u32::MAX)), node(Kind::Int8(v1::Unit {}))],
    };
    assert!(matches!(
        crate::types::LogicalType::try_from(claimed),
        Err(Invalid::Missing("type node"))
    ));
}

/// A word as a destination may send it: empty, short, at its longest, or one byte longer.
fn sent_word() -> impl Strategy<Value = String> {
    use crate::limits::MAX_RESERVED_BYTES;
    prop_oneof![
        Just(String::new()),
        "[a-z_]{1,8}",
        Just("w".repeat(MAX_RESERVED_BYTES)),
        Just("w".repeat(MAX_RESERVED_BYTES + 1)),
    ]
}

/// Words as a destination may send them: mostly sized words, some repeated, some not sized, or
/// as many as `cap` or one more, the last also with one word repeated.
fn sent_words(cap: usize) -> impl Strategy<Value = Vec<String>> {
    let counted = |count: usize, repeat: bool| -> Vec<String> {
        (0..count)
            .map(|word| format!("w{}", if repeat { word % cap } else { word }))
            .collect()
    };
    prop_oneof![
        4 => proptest::collection::vec("[a-c]{1,2}", 0..4),
        1 => proptest::collection::vec(sent_word(), 0..4),
        1 => Just(counted(cap, false)),
        1 => Just(counted(cap + 1, false)),
        1 => Just(counted(cap + 1, true)),
    ]
}

/// Identifier rules as a destination may send them: any case and characters, known or not,
/// lengths around their range, and words and prefixes around their caps.
fn sent_rules() -> impl Strategy<Value = v1::IdentifierRules> {
    use crate::limits::{MAX_RESERVED_PREFIXES, MAX_RESERVED_WORDS, MIN_IDENTIFIER_LEN};
    let least = u32::from(MIN_IDENTIFIER_LEN);
    let most = u32::from(u16::MAX);
    let max_len = prop_oneof![
        4 => least..=most,
        1 => Just(0_u32),
        1 => 1_u32..least,
        1 => Just(least - 1),
        1 => Just(least),
        1 => Just(most),
        1 => Just(most + 1),
        1 => any::<u32>(),
    ];
    (
        prop_oneof![4 => 1_i32..=3, 1 => -1_i32..5, 1 => any::<i32>()],
        max_len,
        prop_oneof![4 => 1_i32..=2, 1 => -1_i32..4, 1 => any::<i32>()],
        sent_words(MAX_RESERVED_WORDS),
        sent_words(MAX_RESERVED_PREFIXES),
    )
        .prop_map(
            |(case, max_len, chars, reserved, reserved_table_prefixes)| v1::IdentifierRules {
                case,
                max_len,
                chars,
                reserved,
                reserved_table_prefixes,
            },
        )
}

/// Which refusal the protocol's documented bounds give `sent`, in the order a receiver checks
/// them, or none: a known case, known characters, a length from 16 to 65,535, at most 4096
/// reserved words and 64 reserved prefixes as sent, each of 1 to 256 bytes.
fn documented(sent: &v1::IdentifierRules) -> Option<&'static str> {
    use crate::limits::{
        MAX_RESERVED_BYTES, MAX_RESERVED_PREFIXES, MAX_RESERVED_WORDS, MIN_IDENTIFIER_LEN,
    };
    let sized = |text: &String| (1..=MAX_RESERVED_BYTES).contains(&text.len());
    if !(1..=3).contains(&sent.case) {
        Some("case")
    } else if !(1..=2).contains(&sent.chars) {
        Some("characters")
    } else if sent.max_len > u32::from(u16::MAX) {
        Some("length")
    } else if sent.reserved.len() > MAX_RESERVED_WORDS
        || sent.reserved_table_prefixes.len() > MAX_RESERVED_PREFIXES
    {
        Some("counts")
    } else if sent.max_len == 0 {
        Some("length")
    } else if sent.max_len < u32::from(MIN_IDENTIFIER_LEN)
        || !sent.reserved.iter().all(sized)
        || !sent.reserved_table_prefixes.iter().all(sized)
    {
        Some("rules")
    } else {
        None
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(rdlt_testkit::cases(512)))]

    /// Identifier rules are accepted from the wire exactly when they keep the bounds the protocol
    /// documents, refused as the first they break, and those accepted are valid, keep what was
    /// sent, and cross the wire back unchanged.
    #[test]
    fn identifier_rules_are_accepted_exactly_within_their_documented_bounds(sent in sent_rules()) {
        let expected = documented(&sent);
        match (IdentifierRules::try_from(sent.clone()), expected) {
            (Ok(rules), None) => {
                prop_assert_eq!(rules.validate(), Ok(()));
                let back = v1::IdentifierRules::from(&rules);
                prop_assert_eq!((back.case, back.chars), (sent.case, sent.chars));
                prop_assert_eq!(u32::from(rules.max_len.get()), sent.max_len);
                prop_assert_eq!(&rules.reserved, &sent.reserved.iter().cloned().collect::<BTreeSet<_>>());
                prop_assert_eq!(
                    &rules.reserved_table_prefixes,
                    &sent.reserved_table_prefixes.iter().cloned().collect::<BTreeSet<_>>()
                );
                prop_assert_eq!(IdentifierRules::try_from(v1::IdentifierRules::from(&rules)).ok(), Some(rules));
            }
            (Err(Invalid::Unknown("identifier case")), Some("case"))
            | (Err(Invalid::Unknown("identifier characters")), Some("characters"))
            | (Err(Invalid::OutOfRange("identifier length")), Some("length"))
            | (Err(Invalid::OutOfRange("reserved words")), Some("counts"))
            | (Err(Invalid::Rejected { what: "identifier rules", .. }), Some("rules")) => {}
            (got, expected) => prop_assert!(false, "{got:?} where the bounds give {expected:?}"),
        }
    }

    /// A destination's parallel writers are accepted exactly from one to the largest `u16`.
    #[test]
    fn parallel_writers_are_accepted_exactly_from_one_to_the_largest_u16(
        writers in prop_oneof![Just(0_u32), 1_u32..4, Just(u32::from(u16::MAX)), Just(u32::from(u16::MAX) + 1), any::<u32>()],
    ) {
        let mut sent = v1::Capabilities::from(&Capabilities::minimal());
        sent.max_parallel_writers = writers;
        match Capabilities::try_from(sent) {
            Ok(capabilities) => {
                prop_assert!((1..=u32::from(u16::MAX)).contains(&writers));
                prop_assert_eq!(u32::from(capabilities.max_parallel_writers.get()), writers);
            }
            Err(Invalid::OutOfRange("parallel writers")) => {
                prop_assert!(!(1..=u32::from(u16::MAX)).contains(&writers));
            }
            Err(other) => prop_assert!(false, "{other}"),
        }
    }
}
