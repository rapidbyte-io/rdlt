use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::{Duration, UNIX_EPOCH};

use arrow_array::TimestampMicrosecondArray;
use arrow_array::cast::AsArray;
use arrow_array::types::{Int8Type, Int64Type, TimestampMicrosecondType};
use arrow_array::{
    Array, ArrayRef, FixedSizeBinaryArray, Float32Array, Float64Array, Int8Array, Int16Array,
    Int32Array, Int64Array, ListArray, RecordBatch, StringArray, StructArray,
};
use arrow_schema::{DataType, Field as ArrowField, TimeUnit};
use proptest::prelude::*;
use rdlt_connector::{
    Capabilities, ChangeOp, ColumnKey, ColumnPath, DELETED_AT_COLUMN, DecimalType, Field,
    GenerationId, LogicalType, OP_COLUMN, SEQ_COLUMN, SchemaChanges, SchemaVersion, SegmentId,
    StreamName, TablePath, TableRef, TableSchema, TypeKind,
};

mod decimals;
mod discards;
mod keys;
mod laws;
mod limits;
mod merged_json;
mod staged_flush;
mod unwidened;
mod widenings;

use super::convert::{convert, json};
use super::lower::{ChangeLayout, LineageColumns, MetaNames};
use super::lowering::{LoweringPlan, Prepared, Stamp};
use super::model::Model;
use super::resolve::{Change, Incoming, Resolution, Resolver, Route, Settings};
use super::{ChangeRows, TableView};
use crate::error::{Code, ErrorKind, codes};
use crate::naming::Naming;
use crate::plan::StreamPlan;
use crate::policy::{Nested, OnUnsupported, SchemaPolicy, SchemaSettings};

fn capabilities() -> Capabilities {
    let mut capabilities = Capabilities::minimal();
    capabilities.schema_changes = SchemaChanges::all();
    capabilities
}

fn plan() -> StreamPlan {
    StreamPlan::new(StreamName::new("s").unwrap())
}

fn resolver(capabilities: Capabilities, stream: StreamPlan, key: &[&str]) -> Resolver {
    Resolver {
        stream: StreamName::new("s").unwrap(),
        settings: Settings {
            pipeline: SchemaSettings::default(),
            stream,
            key: key.iter().map(|column| ColumnPath::from(*column)).collect(),
            owner: None,
        },
        naming: Naming::new(capabilities.identifiers.clone()),
        capabilities: Arc::new(capabilities),
        meta: MetaNames {
            load_epoch: "_rdlt_load_epoch".into(),
            loaded_at: "_rdlt_loaded_at".into(),
            seq: (!key.is_empty()).then(|| "_rdlt_seq".into()),
            id: None,
            parent: None,
            changes: None,
            history: None,
        },
        root: None,
        columns: u64::MAX,
        unwidened: BTreeSet::new(),
    }
}

fn schema(fields: &[(&str, LogicalType)]) -> Incoming {
    Incoming::declared(
        TableSchema::new(
            fields
                .iter()
                .map(|(name, logical)| Field::new(*name, logical.clone(), true))
                .collect(),
        )
        .unwrap(),
    )
}

/// The model state records for stream `s`'s table `t`.
fn from_state(state: Option<&rdlt_connector::TableState>) -> Result<Model, crate::error::Error> {
    let table = TablePath::new(["t"]).unwrap();
    Model::from_state(state, &StreamName::new("s").unwrap(), &table)
}

/// The model once `resolver` creates the table from `fields`.
fn created(resolver: &Resolver, fields: &[(&str, LogicalType)]) -> Model {
    resolver
        .resolve(&Model::default(), &schema(fields))
        .unwrap()
        .model
}

fn columns(model: &Model) -> Vec<(String, LogicalType)> {
    model
        .columns
        .iter()
        .map(|field| (field.name().to_owned(), field.logical_type().clone()))
        .collect()
}

fn decimal(precision: u8, scale: u8) -> LogicalType {
    LogicalType::Decimal(DecimalType::new(precision, scale).unwrap())
}

#[test]
fn a_new_table_takes_every_column_of_its_first_batch() {
    let resolver = resolver(capabilities(), plan(), &[]);
    let first = schema(&[("Id", LogicalType::Int64), ("name", LogicalType::Utf8)]);
    let resolution = resolver.resolve(&Model::default(), &first).unwrap();
    assert_eq!(resolution.routes, [Route::Column(0), Route::Column(1)]);
    assert_eq!(resolution.changes.len(), 2);
    assert_eq!(resolution.model.version, 1);
    assert_eq!(
        columns(&resolution.model),
        [
            ("Id".to_owned(), LogicalType::Int64),
            ("name".to_owned(), LogicalType::Utf8)
        ]
    );
    assert_eq!(
        resolution.model.names.get(&ColumnPath::from("Id").into()),
        Some("Id")
    );
}

#[test]
fn a_batch_that_fits_its_table_changes_nothing() {
    let resolver = resolver(capabilities(), plan(), &[]);
    let model = created(
        &resolver,
        &[("id", LogicalType::Int64), ("note", LogicalType::Utf8)],
    );
    let narrower = schema(&[("note", LogicalType::Null), ("id", LogicalType::Int32)]);
    let resolution = resolver.resolve(&model, &narrower).unwrap();
    assert!(resolution.changes.is_empty());
    assert_eq!(resolution.routes, [Route::Column(1), Route::Column(0)]);
    assert_eq!(resolution.model, model);
}

#[test]
fn new_columns_are_added_and_wider_types_widen_their_column() {
    let resolver = resolver(capabilities(), plan(), &[]);
    let model = created(&resolver, &[("id", LogicalType::Int32)]);
    let wider = schema(&[("id", LogicalType::Int64), ("extra", LogicalType::Utf8)]);
    let resolution = resolver.resolve(&model, &wider).unwrap();
    assert_eq!(resolution.routes, [Route::Column(0), Route::Column(1)]);
    assert_eq!(
        resolution.changes,
        [
            Change::Widen {
                column: 0,
                from: LogicalType::Int32
            },
            Change::Add {
                key: ColumnPath::from("extra").into()
            }
        ]
    );
    assert_eq!(resolution.model.version, 2);
    assert_eq!(
        columns(&resolution.model),
        [
            ("id".to_owned(), LogicalType::Int64),
            ("extra".to_owned(), LogicalType::Utf8)
        ]
    );
}

#[test]
fn changes_the_destination_cannot_apply_go_to_variant_columns() {
    let mut fixed = Capabilities::minimal();
    fixed.schema_changes = SchemaChanges {
        add_column: true,
        widenings: BTreeSet::new(),
    };
    fixed.types.insert(TypeKind::Json);
    let resolver = resolver(fixed, plan(), &[]);
    let model = created(&resolver, &[("amount", LogicalType::Int32)]);
    let wider = resolver
        .resolve(&model, &schema(&[("amount", LogicalType::Int64)]))
        .unwrap();
    assert_eq!(wider.routes, [Route::Column(1)]);
    assert_eq!(
        columns(&wider.model)[1],
        ("amount__int64".to_owned(), LogicalType::Int64)
    );
    let text = resolver
        .resolve(&wider.model, &schema(&[("amount", LogicalType::Utf8)]))
        .unwrap();
    assert_eq!(text.routes, [Route::Column(2)]);
    assert_eq!(
        columns(&text.model)[2],
        ("amount__json".to_owned(), LogicalType::Json)
    );
    let key = ColumnKey::Variant {
        column: ColumnPath::from("amount"),
        kind: TypeKind::Json,
    };
    assert_eq!(text.model.names.get(&key), Some("amount__json"));
    let small = resolver
        .resolve(&text.model, &schema(&[("amount", LogicalType::Int8)]))
        .unwrap();
    assert!(
        small.changes.is_empty(),
        "values the original holds stay in it"
    );
    assert_eq!(small.routes, [Route::Column(0)]);
}

#[test]
fn incompatible_values_go_to_the_json_variant() {
    let resolver = resolver(capabilities(), plan(), &[]);
    let model = created(&resolver, &[("amount", LogicalType::Int64)]);
    let resolution = resolver
        .resolve(&model, &schema(&[("amount", LogicalType::Utf8)]))
        .unwrap();
    assert_eq!(resolution.routes, [Route::Column(1)]);
    assert_eq!(
        columns(&resolution.model)[1],
        ("amount__json".to_owned(), LogicalType::Json)
    );
}

#[test]
fn policies_refuse_or_discard_changes() {
    let incoming = schema(&[("id", LogicalType::Utf8), ("extra", LogicalType::Int64)]);
    let cases: [(SchemaSettings, Result<[Route; 2], Code>); 4] = [
        (
            SchemaSettings::new().policy(SchemaPolicy::Freeze),
            Err(codes::SCHEMA_FROZEN),
        ),
        (
            SchemaSettings::new().policy(SchemaPolicy::DiscardRow),
            Ok([Route::DiscardRows, Route::DiscardRows]),
        ),
        (
            SchemaSettings::new().policy(SchemaPolicy::DiscardValue),
            Ok([Route::DiscardValues, Route::DiscardValues]),
        ),
        (
            SchemaSettings::new().on_unsupported(OnUnsupported::Refuse),
            Err(codes::SCHEMA_CHANGE_UNSUPPORTED),
        ),
    ];
    for (settings, expected) in cases {
        let resolver = resolver(capabilities(), plan().schema(settings), &[]);
        let model = created(&resolver, &[("id", LogicalType::Int64)]);
        match (resolver.resolve(&model, &incoming), expected) {
            (Ok(resolution), Ok(routes)) => {
                assert_eq!(resolution.routes, routes);
                assert!(resolution.changes.is_empty());
            }
            (Err(error), Err(code)) => {
                assert_eq!(error.kind(), ErrorKind::Schema);
                assert_eq!(error.code(), Some(code));
            }
            (result, expected) => panic!("{settings:?}: {result:?}, expected {expected:?}"),
        }
    }
}

#[test]
fn a_frozen_table_still_takes_values_its_columns_hold() {
    let settings = SchemaSettings::new().policy(SchemaPolicy::Freeze);
    let resolver = resolver(capabilities(), plan().schema(settings), &[]);
    let model = created(&resolver, &[("id", LogicalType::Int64)]);
    let resolution = resolver
        .resolve(&model, &schema(&[("id", LogicalType::Int16)]))
        .unwrap();
    assert_eq!(resolution.routes, [Route::Column(0)]);
}

/// A struct of `fields`, each of which may be null.
fn structure(fields: &[(&str, LogicalType)]) -> LogicalType {
    let fields = fields
        .iter()
        .map(|(name, logical)| Field::new(*name, logical.clone(), true))
        .collect();
    LogicalType::Struct(rdlt_connector::Fields::new(fields).unwrap())
}

fn list_of(item: &str, logical: LogicalType) -> LogicalType {
    LogicalType::List(Box::new(Field::new(item, logical, true)))
}

#[test]
fn a_column_holds_structs_in_any_field_order_lacking_or_null_and_lists_however_named() {
    use LogicalType as T;
    let address = structure(&[("zip", T::Utf8), ("city", T::Utf8)]);
    let tags = list_of("element", T::Int64);
    let declared = [("address", address.clone()), ("tags", tags.clone())];
    let modeled = [
        ("address", structure(&[("city", T::Utf8), ("zip", T::Utf8)])),
        ("tags", list_of("item", T::Int64)),
    ]
    .map(|(name, logical)| (name.to_owned(), logical));
    let arriving = [
        ("address", structure(&[("zip", T::Utf8), ("city", T::Utf8)])),
        ("address", structure(&[("city", T::Utf8), ("zip", T::Utf8)])),
        ("address", structure(&[("city", T::Utf8)])),
        ("address", structure(&[("zip", T::Utf8), ("city", T::Null)])),
        ("tags", list_of("item", T::Int32)),
    ];
    let policies = [
        SchemaPolicy::Freeze,
        SchemaPolicy::DiscardRow,
        SchemaPolicy::DiscardValue,
        SchemaPolicy::Evolve,
    ];
    for (policy, hinted) in policies
        .into_iter()
        .flat_map(|policy| [(policy, false), (policy, true)])
    {
        let mut stream = plan().schema(SchemaSettings::new().policy(policy));
        if hinted {
            stream = stream
                .hint("address", address.clone())
                .hint("tags", tags.clone());
        }
        let resolver = resolver(capabilities(), stream, &[]);
        let model = created(&resolver, &declared);
        assert_eq!(columns(&model), modeled, "{policy:?}, hinted {hinted}");
        for (name, logical) in &arriving {
            let resolution = resolver
                .resolve(&model, &schema(&[(*name, logical.clone())]))
                .unwrap();
            let own = usize::from(*name == "tags");
            assert_eq!(
                resolution.routes,
                [Route::Column(own)],
                "{policy:?} {logical}"
            );
            assert!(resolution.changes.is_empty(), "{policy:?} {logical}");
        }
    }
}

#[test]
fn a_struct_holds_in_any_field_order_the_fields_a_widen_gave_it() {
    use LogicalType as T;
    let resolver = resolver(capabilities(), plan(), &[]);
    let model = created(&resolver, &[("s", structure(&[("a", T::Int64)]))]);
    let inner = structure(&[("z", T::Int64), ("y", T::Int64)]);
    let wider = schema(&[("s", structure(&[("a", T::Int64), ("m", inner)]))]);
    let model = resolver.resolve(&model, &wider).unwrap().model;
    let lacking = structure(&[("m", structure(&[("y", T::Int64)]))]);
    let resolution = resolver
        .resolve(&model, &schema(&[("s", lacking)]))
        .unwrap();
    assert_eq!(resolution.routes, [Route::Column(0)]);
    assert!(resolution.changes.is_empty());
}

#[test]
fn a_column_policy_overrides_the_stream_policy() {
    let stream = plan()
        .schema(SchemaSettings::new().policy(SchemaPolicy::Freeze))
        .column("loose", SchemaSettings::new().policy(SchemaPolicy::Evolve));
    let resolver = resolver(capabilities(), stream, &[]);
    let model = created(&resolver, &[("id", LogicalType::Int64)]);
    let resolution = resolver
        .resolve(&model, &schema(&[("loose", LogicalType::Utf8)]))
        .unwrap();
    assert_eq!(resolution.routes, [Route::Column(1)]);
}

#[test]
fn a_hint_pins_its_column_type() {
    let stream = plan().hint("amount", decimal(18, 2));
    let resolver = resolver(capabilities(), stream, &[]);
    let model = created(&resolver, &[("amount", LogicalType::Int32)]);
    assert_eq!(columns(&model)[0], ("amount".to_owned(), decimal(18, 2)));
    let wider = resolver
        .resolve(&model, &schema(&[("amount", decimal(30, 2))]))
        .unwrap();
    assert_eq!(
        wider.routes,
        [Route::Column(1)],
        "a hinted column never widens"
    );
    assert_eq!(
        columns(&wider.model)[1],
        ("amount__decimal".to_owned(), decimal(30, 2))
    );
}

#[test]
fn key_columns_never_take_variants() {
    let resolver = resolver(capabilities(), plan(), &["id"]);
    let model = created(&resolver, &[("id", LogicalType::Int32)]);
    let widened = resolver
        .resolve(&model, &schema(&[("id", LogicalType::Int64)]))
        .unwrap();
    assert_eq!(widened.routes, [Route::Column(0)]);
    let error = resolver
        .resolve(&widened.model, &schema(&[("id", LogicalType::Utf8)]))
        .unwrap_err();
    assert_eq!(error.code(), Some(codes::MERGE_KEY_CHANGED));
    assert!(!model.columns[0].is_nullable(), "key columns hold no nulls");
}

#[test]
fn a_frozen_merge_key_is_refused_rather_than_widened() {
    let frozen = plan().schema(SchemaSettings::new().policy(SchemaPolicy::Freeze));
    let resolver = resolver(capabilities(), frozen, &["id"]);
    let model = created(&resolver, &[("id", LogicalType::Int32)]);
    let narrower = resolver
        .resolve(&model, &schema(&[("id", LogicalType::Int16)]))
        .unwrap();
    assert_eq!(narrower.routes, [Route::Column(0)], "a narrower key fits");
    let error = resolver
        .resolve(&model, &schema(&[("id", LogicalType::Int64)]))
        .unwrap_err();
    assert_eq!(error.code(), Some(codes::SCHEMA_FROZEN));
}

#[test]
fn columns_of_only_nulls_create_nothing() {
    let resolver = resolver(capabilities(), plan(), &[]);
    let model = created(
        &resolver,
        &[("id", LogicalType::Int64), ("unknown", LogicalType::Null)],
    );
    assert_eq!(model.columns.len(), 1);
    let resolution = resolver
        .resolve(&model, &schema(&[("unknown", LogicalType::Null)]))
        .unwrap();
    assert_eq!(resolution.routes, [Route::Skip]);
    assert!(resolution.changes.is_empty());
}

#[test]
fn added_names_do_not_depend_on_column_order() {
    let resolver = resolver(capabilities(), plan(), &[]);
    let model = created(&resolver, &[("id", LogicalType::Int64)]);
    let forward = schema(&[("A", LogicalType::Utf8), ("a", LogicalType::Utf8)]);
    let backward = schema(&[("a", LogicalType::Utf8), ("A", LogicalType::Utf8)]);
    let names = |resolution: Resolution| resolution.model.names;
    assert_eq!(
        names(resolver.resolve(&model, &forward).unwrap()),
        names(resolver.resolve(&model, &backward).unwrap())
    );
}

fn table(name: &str) -> TableRef {
    TableRef {
        path: TablePath::new([name]).unwrap(),
        name: name.into(),
        version: SchemaVersion(1),
        generation: Some(GenerationId(3)),
        merge: None,
    }
}

fn stamp() -> Stamp {
    Stamp {
        epoch: rdlt_connector::Epoch(3),
        loaded_at: UNIX_EPOCH + Duration::from_secs(1_000),
        received_at: UNIX_EPOCH + Duration::from_secs(1_000),
        segment: SegmentId(7),
        first_row: 10,
    }
}

/// The values of `batch`'s column `index`, a dictionary of one value per batch encoding values of
/// `values`: the load epoch and load start.
fn constant(batch: &RecordBatch, index: usize, values: &DataType) -> ArrayRef {
    let column = batch.column(index);
    assert_eq!(
        column.data_type(),
        &DataType::Dictionary(Box::new(DataType::Int8), Box::new(values.clone()))
    );
    let dictionary = column.as_dictionary::<Int8Type>();
    assert_eq!(
        dictionary.values().len(),
        1,
        "one value for the whole batch"
    );
    assert!(dictionary.keys().iter().all(|key| key == Some(0)));
    arrow_cast::cast(column, values).unwrap()
}

fn batch(columns: Vec<(&str, ArrayRef)>) -> RecordBatch {
    RecordBatch::try_from_iter(columns).unwrap()
}

/// Resolves and prepares `batch` for `model`, as a partition does.
fn prepared(resolver: &Resolver, model: &Model, batch: &RecordBatch) -> Prepared {
    let incoming = Incoming::declared(TableSchema::from_arrow(&batch.schema()).unwrap());
    let resolution = resolver.resolve(model, &incoming).unwrap();
    let view = Arc::new(TableView::new(&table("t"), resolution.model, resolver).unwrap());
    LoweringPlan::new(resolver.stream.clone(), view, incoming, resolution.routes)
        .prepare(batch.clone(), None, &stamp(), None)
        .unwrap()
}

#[test]
fn prepared_batches_convert_exactly_lower_to_the_destination_and_carry_metadata() {
    let resolver = resolver(capabilities(), plan(), &[]);
    let model = created(
        &resolver,
        &[("id", LogicalType::Int64), ("amount", decimal(10, 2))],
    );
    let tags =
        ListArray::from_iter_primitive::<Int64Type, _, _>([Some(vec![Some(1), Some(2)]), None]);
    let batch = batch(vec![
        ("id", Arc::new(Int32Array::from(vec![1, 2])) as _),
        (
            "amount",
            Arc::new(Int16Array::from(vec![Some(3), None])) as _,
        ),
        ("tags", Arc::new(tags) as _),
    ]);
    let prepared = prepared(&resolver, &model, &batch);
    let out = prepared.batch;
    let schema = out.schema();
    let names: Vec<&str> = schema
        .fields()
        .iter()
        .map(|field| field.name().as_str())
        .collect();
    assert_eq!(
        names,
        [
            "id",
            "amount",
            "tags",
            "_rdlt_load_epoch",
            "_rdlt_loaded_at"
        ]
    );
    assert_eq!(out.column(0).as_primitive::<Int64Type>().values(), &[1, 2]);
    assert_eq!(out.column(1).data_type(), &DataType::Decimal128(10, 2));
    let tags = out.column(2).as_string::<i32>();
    assert_eq!(
        tags.value(0),
        "[1,2]",
        "minimal destinations store lists as text"
    );
    assert!(tags.is_null(1));
    let epochs = constant(&out, 3, &DataType::Int64);
    assert_eq!(
        epochs.as_primitive::<Int64Type>().value(0),
        3,
        "the session's epoch, an integer every destination stores"
    );
    let loaded_at = constant(
        &out,
        4,
        &DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
    );
    assert_eq!(
        loaded_at
            .as_primitive::<TimestampMicrosecondType>()
            .values(),
        &[1_000_000_000; 2]
    );
    assert_eq!((prepared.discarded_rows, prepared.discarded_values), (0, 0));
}

#[test]
fn types_the_destination_lacks_land_as_text() {
    let mut plain = capabilities();
    plain.types.remove(&TypeKind::Timestamp);
    plain.types.remove(&TypeKind::Decimal);
    let resolver = resolver(plain, plan(), &[]);
    let at = TimestampMicrosecondArray::from(vec![1_500_000]).with_timezone("Europe/Warsaw");
    let amounts = arrow_array::Decimal128Array::from(vec![1234])
        .with_precision_and_scale(10, 2)
        .unwrap();
    let batch = batch(vec![
        ("at", Arc::new(at) as _),
        ("amount", Arc::new(amounts) as _),
    ]);
    let out = prepared(&resolver, &Model::default(), &batch).batch;
    assert_eq!(
        out.column(0).as_string::<i32>().value(0),
        "1970-01-01T01:00:01.500+01:00"
    );
    assert_eq!(out.column(1).as_string::<i32>().value(0), "12.34");
    let loaded_at = constant(&out, 3, &DataType::Utf8);
    let loaded_at = loaded_at.as_string::<i32>().value(0);
    assert!(loaded_at.starts_with("1970-01-01T00:16:40"), "{loaded_at}");
}

#[test]
fn nested_values_stay_native_where_the_destination_stores_them() {
    let mut native = capabilities();
    native.nested.structs = true;
    native.nested.lists = true;
    native.types.extend([TypeKind::Struct, TypeKind::List]);
    let child = ArrowField::new("n", DataType::Int64, true);
    let structs = StructArray::from(vec![(
        Arc::new(child),
        Arc::new(Int64Array::from(vec![4])) as ArrayRef,
    )]);
    let batch = batch(vec![("s", Arc::new(structs) as _)]);
    let natively = resolver(native.clone(), plan(), &[]);
    let out = prepared(&natively, &Model::default(), &batch).batch;
    assert!(matches!(out.column(0).data_type(), DataType::Struct(_)));
    assert_eq!(constant(&out, 1, &DataType::Int64).len(), 1);
    let as_json = plan().column("s", SchemaSettings::new().nested(Nested::Json));
    let as_json = resolver(native, as_json, &[]);
    let out = prepared(&as_json, &Model::default(), &batch).batch;
    assert_eq!(out.column(0).as_string::<i32>().value(0), r#"{"n":4}"#);
}

#[test]
fn discarded_rows_and_values_are_counted() {
    let settings = SchemaSettings::new().policy(SchemaPolicy::DiscardRow);
    let stream = plan().schema(settings).column(
        "drop",
        SchemaSettings::new().policy(SchemaPolicy::DiscardValue),
    );
    let resolver = resolver(capabilities(), stream, &[]);
    let model = created(&resolver, &[("id", LogicalType::Int64)]);
    let batch = batch(vec![
        ("id", Arc::new(Int64Array::from(vec![1, 2, 3])) as _),
        (
            "new",
            Arc::new(StringArray::from(vec![None, Some("x"), None])) as _,
        ),
        (
            "drop",
            Arc::new(Int64Array::from(vec![Some(1), Some(2), None])) as _,
        ),
    ]);
    let prepared = prepared(&resolver, &model, &batch);
    assert_eq!(prepared.batch.num_rows(), 2);
    assert_eq!(
        prepared
            .batch
            .column(0)
            .as_primitive::<Int64Type>()
            .values(),
        &[1, 3]
    );
    assert_eq!(prepared.discarded_rows, 1);
    assert_eq!(
        prepared.discarded_values, 1,
        "the value in a dropped row is not counted"
    );
}

#[test]
fn a_batch_whose_rows_are_all_discarded_prepares_empty() {
    let settings = SchemaSettings::new().policy(SchemaPolicy::DiscardRow);
    let resolver = resolver(capabilities(), plan().schema(settings), &[]);
    let model = created(&resolver, &[("id", LogicalType::Int64)]);
    let batch = batch(vec![
        ("id", Arc::new(Int64Array::from(vec![1, 2])) as _),
        ("new", Arc::new(StringArray::from(vec!["x", "y"])) as _),
    ]);
    let prepared = prepared(&resolver, &model, &batch);
    assert_eq!(prepared.batch.num_rows(), 0);
    assert_eq!(
        prepared.batch.num_columns(),
        3,
        "id and the metadata columns"
    );
    assert_eq!(prepared.discarded_rows, 2);
}

#[test]
fn merge_batches_keep_the_last_row_of_each_key_in_sequence_order() {
    let resolver = resolver(capabilities(), plan(), &["id"]);
    let model = created(
        &resolver,
        &[("id", LogicalType::Int64), ("v", LogicalType::Utf8)],
    );
    let batch = batch(vec![
        ("id", Arc::new(Int64Array::from(vec![1, 2, 1])) as _),
        ("v", Arc::new(StringArray::from(vec!["a", "b", "c"])) as _),
    ]);
    let out = prepared(&resolver, &model, &batch).batch;
    assert_eq!(out.column(0).as_primitive::<Int64Type>().values(), &[2, 1]);
    assert_eq!(out.column(1).as_string::<i32>().value(1), "c");
    let seq = out.column_by_name("_rdlt_seq").unwrap().as_binary::<i32>();
    let decode = |row: usize| {
        let bytes = seq.value(row);
        (
            u64::from_be_bytes(bytes[..8].try_into().unwrap()),
            u64::from_be_bytes(bytes[8..].try_into().unwrap()),
        )
    };
    assert_eq!([decode(0), decode(1)], [(7, 11), (7, 12)]);
}

/// Resolves and prepares `batch` for `model`, as a partition does, each incoming column dropping
/// a row holding a value its column cannot hold.
fn prepared_dropping(resolver: &Resolver, model: &Model, batch: &RecordBatch) -> Prepared {
    let incoming = Incoming::declared(TableSchema::from_arrow(&batch.schema()).unwrap());
    let resolution = resolver.resolve(model, &incoming).unwrap();
    let view = Arc::new(TableView::new(&table("t"), resolution.model, resolver).unwrap());
    let policies = vec![SchemaPolicy::DiscardRow; batch.num_columns()];
    LoweringPlan::new(resolver.stream.clone(), view, incoming, resolution.routes)
        .with_policies(policies)
        .prepare(batch.clone(), None, &stamp(), None)
        .unwrap()
}

/// The positions in its segment of each row of `out`, a merge table's rows, from its sequence
/// column, stored as bytes or as their hex text.
fn seq_offsets(out: &RecordBatch) -> Vec<u64> {
    let seq = out.column_by_name("_rdlt_seq").unwrap();
    (0..seq.len())
        .map(|row| match seq.data_type() {
            DataType::Utf8 => {
                u64::from_str_radix(&seq.as_string::<i32>().value(row)[16..], 16).unwrap()
            }
            _ => u64::from_be_bytes(seq.as_binary::<i32>().value(row)[8..].try_into().unwrap()),
        })
        .collect()
}

/// A merge whose `DiscardRow` policy drops a row keeps the last kept row of each key, each at its
/// position among the rows received.
#[test]
fn a_merge_after_a_dropped_row_keeps_each_key_s_last_kept_row_at_its_received_position() {
    use arrow_array::TimestampSecondArray;
    let resolver = resolver(capabilities(), plan(), &["id"]);
    let nanos = LogicalType::Timestamp(rdlt_connector::TimeUnit::Nanosecond, Some("UTC".into()));
    let model = created(&resolver, &[("id", LogicalType::Int64), ("at", nanos)]);
    // Row 2, key 1's second, holds an instant nanoseconds cannot hold, so its row drops.
    let at = TimestampSecondArray::from(vec![10, 20, i64::MAX, 40, 50]).with_timezone("UTC");
    let rows = batch(vec![
        ("id", Arc::new(Int64Array::from(vec![1, 2, 1, 2, 3])) as _),
        ("at", Arc::new(at) as _),
    ]);
    let prepared = prepared_dropping(&resolver, &model, &rows);
    let out = prepared.batch;
    assert_eq!(prepared.discarded_rows, 1);
    assert_eq!(
        out.column(0).as_primitive::<Int64Type>().values(),
        &[1, 2, 3]
    );
    // The stamp's first row is 10: rows 0, 3 and 4 of the batch received.
    assert_eq!(seq_offsets(&out), [10, 13, 14]);
}

#[test]
fn merge_batches_without_a_whole_key_are_refused() {
    let resolver = resolver(capabilities(), plan(), &["id"]);
    let model = created(
        &resolver,
        &[("id", LogicalType::Int64), ("v", LogicalType::Utf8)],
    );
    let cases = [
        (
            batch(vec![("v", Arc::new(StringArray::from(vec!["a"])) as _)]),
            codes::MERGE_KEY_MISSING,
        ),
        (
            batch(vec![(
                "id",
                Arc::new(Int64Array::from(vec![None, Some(1)])) as _,
            )]),
            codes::MERGE_KEY_NULL,
        ),
    ];
    for (batch, code) in cases {
        let incoming = Incoming::declared(TableSchema::from_arrow(&batch.schema()).unwrap());
        let resolution = resolver.resolve(&model, &incoming).unwrap();
        let view = Arc::new(TableView::new(&table("t"), resolution.model, &resolver).unwrap());
        let error = LoweringPlan::new(resolver.stream.clone(), view, incoming, resolution.routes)
            .prepare(batch.clone(), None, &stamp(), None)
            .unwrap_err();
        assert_eq!(error.code(), Some(code));
    }
}

#[test]
fn views_name_their_merge_key_and_version() {
    let resolver = resolver(capabilities(), plan(), &["id"]);
    let model = created(
        &resolver,
        &[("v", LogicalType::Utf8), ("id", LogicalType::Int64)],
    );
    let view = TableView::new(&table("t"), model, &resolver).unwrap();
    let merge = view.table.merge.clone().unwrap();
    assert_eq!(merge.columns, [Arc::from("id")]);
    assert_eq!(merge.seq.as_ref(), "_rdlt_seq");
    assert_eq!(view.key, [1]);
    assert_eq!(view.table.version, SchemaVersion(1));
    assert_eq!(view.table.generation, Some(GenerationId(3)));
}

#[test]
fn structs_widen_field_by_field_and_json_embeds_its_text() {
    let from = LogicalType::Struct(
        rdlt_connector::Fields::new(vec![Field::new("a", LogicalType::Int32, true)]).unwrap(),
    );
    let to = from.join(&LogicalType::Struct(
        rdlt_connector::Fields::new(vec![Field::new("b", LogicalType::Utf8, true)]).unwrap(),
    ));
    let child = ArrowField::new("a", DataType::Int32, true);
    let array: ArrayRef = Arc::new(StructArray::from(vec![(
        Arc::new(child),
        Arc::new(Int32Array::from(vec![5])) as ArrayRef,
    )]));
    let widened = convert(&array, &from, &to).unwrap();
    assert_eq!(widened.data_type(), &to.to_arrow());
    assert_eq!(
        json(&widened, &to).unwrap().as_string::<i32>().value(0),
        r#"{"a":5,"b":null}"#
    );
    let payload = LogicalType::Struct(
        rdlt_connector::Fields::new(vec![
            Field::new("j", LogicalType::Json, true),
            Field::new("u", LogicalType::Uuid, true),
        ])
        .unwrap(),
    );
    let DataType::Struct(fields) = payload.to_arrow() else {
        unreachable!("struct types are Arrow structs")
    };
    let nested: ArrayRef = Arc::new(StructArray::new(
        fields,
        vec![
            Arc::new(StringArray::from(vec![r#"{"k":[1]}"#])),
            Arc::new(FixedSizeBinaryArray::try_from_iter([[0_u8; 16]].into_iter()).unwrap()),
        ],
        None,
    ));
    assert_eq!(
        json(&nested, &payload).unwrap().as_string::<i32>().value(0),
        r#"{"j":{"k":[1]},"u":"00000000-0000-0000-0000-000000000000"}"#
    );
    let floats: ArrayRef = Arc::new(Float64Array::from(vec![1.5]));
    assert_eq!(
        json(&floats, &LogicalType::Float64)
            .unwrap()
            .as_string::<i32>()
            .value(0),
        "1.5"
    );
}

/// The keys a merge keeps and their rows' positions among the rows received, the slow way: the
/// last row of each key a policy keeps, in row order, of rows `(key, dropped)`.
fn fold(rows: &[(i64, bool)]) -> Vec<(i64, u64)> {
    let mut last: BTreeMap<i64, usize> = BTreeMap::new();
    for (row, (key, dropped)) in rows.iter().enumerate() {
        if !dropped {
            last.insert(*key, row);
        }
    }
    let mut kept: Vec<usize> = last.into_values().collect();
    kept.sort_unstable();
    kept.into_iter()
        .map(|row| (rows[row].0, row as u64))
        .collect()
}

proptest! {
    #[test]
    fn compaction_keeps_what_a_sort_and_fold_keeps(
        rows in proptest::collection::vec((0_i64..6, proptest::bool::weighted(0.2)), 1..40),
        as_text in proptest::bool::ANY,
    ) {
        let mut capabilities = capabilities();
        if as_text {
            // A destination storing every column as text, as the lowering bench's `Storage::Text`.
            capabilities.types = [TypeKind::Utf8].into();
        }
        let resolver = resolver(capabilities, plan(), &["id"]);
        let nanos =
            LogicalType::Timestamp(rdlt_connector::TimeUnit::Nanosecond, Some("UTC".into()));
        let model = created(&resolver, &[("id", LogicalType::Int64), ("at", nanos)]);
        let keys = Int64Array::from_iter_values(rows.iter().map(|row| row.0));
        // A row holding an instant nanoseconds cannot hold drops.
        let at = arrow_array::TimestampSecondArray::from_iter_values(
            rows.iter().map(|row| if row.1 { i64::MAX } else { 0 }),
        )
        .with_timezone("UTC");
        let batch = batch(vec![("id", Arc::new(keys) as _), ("at", Arc::new(at) as _)]);
        let out = prepared_dropping(&resolver, &model, &batch).batch;
        let kept: Vec<String> = if as_text {
            out.column(0).as_string::<i32>().iter().map(|key| key.unwrap().to_owned()).collect()
        } else {
            out.column(0).as_primitive::<Int64Type>().values().iter().map(i64::to_string).collect()
        };
        let expected = fold(&rows);
        let keys: Vec<String> = expected.iter().map(|(key, _)| key.to_string()).collect();
        prop_assert_eq!(kept, keys);
        let offsets: Vec<u64> = expected.iter().map(|(_, row)| 10 + row).collect();
        prop_assert_eq!(seq_offsets(&out), offsets);
    }
}

#[test]
fn models_come_from_committed_state() {
    use rdlt_connector::{NameMap, TableState};
    assert_eq!(from_state(None).unwrap(), Model::default());
    let resolver = resolver(capabilities(), plan(), &[]);
    let model = created(&resolver, &[("id", LogicalType::Int64)]);
    let state = TableState {
        schema: Some((SchemaVersion(model.version), model.schema())),
        physical: Some("t".into()),
        names: model.names.clone(),
        sequences: None,
        history: false,
        ..TableState::default()
    };
    assert_eq!(from_state(Some(&state)).unwrap(), model);
    let named_only = TableState {
        schema: None,
        ..state.clone()
    };
    let unnamed = from_state(Some(&named_only)).unwrap();
    assert!(!unnamed.created() && unnamed.columns.is_empty());
    assert_eq!(unnamed.names, model.names);
    let orphan = TableState {
        names: NameMap::default(),
        ..state
    };
    let error = from_state(Some(&orphan)).unwrap_err();
    assert_eq!(
        (error.kind(), error.code()),
        (ErrorKind::Destination, Some(codes::STATE_INVALID))
    );
}

#[test]
fn state_recording_a_type_out_of_canonical_form_is_refused() {
    use LogicalType as T;
    use rdlt_connector::TableState;
    let resolver = resolver(capabilities(), plan(), &[]);
    let model = created(&resolver, &[("meta", structure(&[("a", T::Int64)]))]);
    for recorded in [
        structure(&[("b", T::Int64), ("a", T::Int64)]),
        structure(&[("m", list_of("element", T::Int64))]),
    ] {
        let fields = vec![Field::new("meta", recorded.clone(), true)];
        let state = TableState {
            schema: Some((SchemaVersion(1), TableSchema::new(fields).unwrap())),
            names: model.names.clone(),
            ..TableState::default()
        };
        let error = from_state(Some(&state)).unwrap_err();
        assert_eq!(
            (error.kind(), error.code()),
            (ErrorKind::Destination, Some(codes::STATE_INVALID)),
            "{recorded}"
        );
        let canonical = vec![Field::new("meta", recorded.canonical(), true)];
        let state = TableState {
            schema: Some((SchemaVersion(1), TableSchema::new(canonical).unwrap())),
            ..state
        };
        assert!(from_state(Some(&state)).is_ok(), "{recorded}");
    }
}

#[test]
fn a_views_physical_schema_is_its_lowered_columns_then_metadata() {
    let resolver = resolver(capabilities(), plan(), &["id"]);
    let model = created(
        &resolver,
        &[("id", LogicalType::Int64), ("tags", LogicalType::Json)],
    );
    let view = TableView::new(&table("t"), model, &resolver).unwrap();
    let physical = view.physical_schema();
    let columns: Vec<(&str, &LogicalType, bool)> = physical
        .fields()
        .iter()
        .map(|field| (field.name(), field.logical_type(), field.is_nullable()))
        .collect();
    assert_eq!(
        columns,
        [
            ("id", &LogicalType::Int64, false),
            ("tags", &LogicalType::Utf8, true),
            ("_rdlt_load_epoch", &LogicalType::Int64, false),
            (
                "_rdlt_loaded_at",
                &LogicalType::Timestamp(rdlt_connector::TimeUnit::Microsecond, Some("UTC".into())),
                false
            ),
            ("_rdlt_seq", &LogicalType::Binary, false),
        ]
    );
}

#[test]
fn a_source_column_named_like_a_metadata_column_is_refused() {
    let resolver = resolver(capabilities(), plan(), &[]);
    let error = resolver
        .resolve(
            &Model::default(),
            &schema(&[("_rdlt_load_epoch", LogicalType::Int64)]),
        )
        .unwrap_err();
    assert_eq!(
        (error.kind(), error.code(), error.stream()),
        (
            ErrorKind::Schema,
            Some(codes::COLUMN_NAME_RESERVED),
            Some(&resolver.stream)
        )
    );
    let model = created(&resolver, &[("_rdlt_load", LogicalType::Int64)]);
    assert_eq!(model.columns[0].name(), "_rdlt_load");
}

#[test]
fn json_lowers_to_json_where_either_capability_declares_it() {
    use super::lower::lower;
    let mut none = Capabilities::minimal();
    none.types.remove(&TypeKind::Json);
    let mut typed = none.clone();
    typed.types.insert(TypeKind::Json);
    let mut nested = none.clone();
    nested.nested.json = true;
    for (capabilities, expected) in [
        (&none, LogicalType::Utf8),
        (&typed, LogicalType::Json),
        (&nested, LogicalType::Json),
    ] {
        assert_eq!(
            lower(&LogicalType::Json, Nested::Native, capabilities),
            expected
        );
    }
    let object = LogicalType::Struct(
        rdlt_connector::Fields::new(vec![Field::new("n", LogicalType::Int64, true)]).unwrap(),
    );
    let mut structs = typed.clone();
    structs.nested.structs = true;
    structs.types.insert(TypeKind::Struct);
    assert_eq!(lower(&object, Nested::Native, &structs), object);
    assert_eq!(lower(&object, Nested::Json, &structs), LogicalType::Json);
    assert_eq!(lower(&object, Nested::Native, &typed), LogicalType::Json);
}

#[test]
fn a_merge_table_created_without_its_key_column_refuses_batches() {
    let resolver = resolver(capabilities(), plan(), &["id"]);
    let model = created(&resolver, &[("v", LogicalType::Utf8)]);
    let batch = batch(vec![("v", Arc::new(StringArray::from(vec!["a"])) as _)]);
    let incoming = Incoming::declared(TableSchema::from_arrow(&batch.schema()).unwrap());
    let resolution = resolver.resolve(&model, &incoming).unwrap();
    let view = Arc::new(TableView::new(&table("t"), resolution.model, &resolver).unwrap());
    assert!(view.key.is_empty());
    let error = LoweringPlan::new(resolver.stream.clone(), view, incoming, resolution.routes)
        .prepare(batch.clone(), None, &stamp(), None)
        .unwrap_err();
    assert_eq!(error.code(), Some(codes::MERGE_KEY_MISSING));
}

#[test]
fn lists_of_structs_widen_item_by_item() {
    let item = |fields: Vec<Field>| {
        LogicalType::List(Box::new(Field::new(
            "item",
            LogicalType::Struct(rdlt_connector::Fields::new(fields).unwrap()),
            true,
        )))
    };
    let from = item(vec![Field::new("a", LogicalType::Int32, true)]);
    let to = item(vec![
        Field::new("a", LogicalType::Int64, true),
        Field::new("b", LogicalType::Utf8, true),
    ]);
    let DataType::List(item_field) = from.to_arrow() else {
        unreachable!("list types are Arrow lists")
    };
    let DataType::Struct(fields) = item_field.data_type().clone() else {
        unreachable!("the item is a struct")
    };
    let items = StructArray::new(fields, vec![Arc::new(Int32Array::from(vec![1, 2]))], None);
    let two = ListArray::from_iter_primitive::<Int64Type, _, _>([Some(vec![Some(0), Some(0)])]);
    let offsets = two.offsets().clone();
    let list: ArrayRef = Arc::new(ListArray::new(item_field, offsets, Arc::new(items), None));
    let widened = convert(&list, &from, &to).unwrap();
    assert_eq!(widened.data_type(), &to.to_arrow());
    assert_eq!(
        json(&widened, &to).unwrap().as_string::<i32>().value(0),
        r#"[{"a":1,"b":null},{"a":2,"b":null}]"#
    );
}

#[test]
fn large_text_normalizes_to_its_plain_type() {
    let resolver = resolver(capabilities(), plan(), &[]);
    let model = created(&resolver, &[("note", LogicalType::Utf8)]);
    let large = arrow_array::LargeStringArray::from(vec!["x"]);
    let batch = batch(vec![("note", Arc::new(large) as _)]);
    let out = prepared(&resolver, &model, &batch).batch;
    assert_eq!(out.column(0).data_type(), &DataType::Utf8);
    assert_eq!(out.column(0).as_string::<i32>().value(0), "x");
}

#[test]
fn an_existing_variant_widens_where_the_destination_can_and_else_values_go_to_json() {
    let decimal_only = |widens: bool| {
        let mut capabilities = Capabilities::minimal();
        capabilities.types.insert(TypeKind::Json);
        capabilities.schema_changes = SchemaChanges {
            add_column: true,
            widenings: if widens {
                BTreeSet::from([(TypeKind::Decimal, TypeKind::Decimal)])
            } else {
                BTreeSet::new()
            },
        };
        capabilities
    };
    for (widens, route, column) in [
        (true, 1, ("amount__decimal".to_owned(), decimal(20, 2))),
        (false, 2, ("amount__json".to_owned(), LogicalType::Json)),
    ] {
        let resolver = resolver(decimal_only(widens), plan(), &[]);
        let model = created(&resolver, &[("amount", LogicalType::Int8)]);
        let first = resolver
            .resolve(&model, &schema(&[("amount", decimal(10, 2))]))
            .unwrap();
        assert_eq!(
            columns(&first.model)[1],
            ("amount__decimal".to_owned(), decimal(10, 2))
        );
        let wider = resolver
            .resolve(&first.model, &schema(&[("amount", decimal(20, 2))]))
            .unwrap();
        assert_eq!(wider.routes, [Route::Column(route)], "widens: {widens}");
        assert_eq!(columns(&wider.model)[route], column, "widens: {widens}");
    }
}

#[test]
fn values_a_variant_holds_go_there_and_only_to_their_own_columns_variants() {
    let mut fixed = Capabilities::minimal();
    fixed.types.insert(TypeKind::Json);
    fixed.schema_changes.widenings.clear();
    let resolver = resolver(fixed, plan(), &[]);
    let model = created(
        &resolver,
        &[("a", LogicalType::Int32), ("b", LogicalType::Int32)],
    );
    let a_wide = resolver
        .resolve(&model, &schema(&[("a", LogicalType::Int64)]))
        .unwrap();
    assert_eq!(a_wide.routes, [Route::Column(2)]);
    let again = resolver
        .resolve(&a_wide.model, &schema(&[("a", LogicalType::Int64)]))
        .unwrap();
    assert!(again.changes.is_empty(), "a__int64 already holds them");
    assert_eq!(again.routes, [Route::Column(2)]);
    let b_wide = resolver
        .resolve(&a_wide.model, &schema(&[("b", LogicalType::Int64)]))
        .unwrap();
    assert_eq!(b_wide.routes, [Route::Column(3)], "never a's variant");
    assert_eq!(columns(&b_wide.model)[3].0, "b__int64");
}

#[test]
fn a_value_its_column_cannot_represent_fails_the_batch() {
    use arrow_array::TimestampSecondArray;
    let resolver = resolver(capabilities(), plan(), &[]);
    let nanos = LogicalType::Timestamp(rdlt_connector::TimeUnit::Nanosecond, None);
    let model = created(&resolver, &[("at", nanos)]);
    let year_3000 = TimestampSecondArray::from(vec![32_503_680_000]);
    let batch = batch(vec![("at", Arc::new(year_3000) as _)]);
    let incoming = Incoming::declared(TableSchema::from_arrow(&batch.schema()).unwrap());
    let resolution = resolver.resolve(&model, &incoming).unwrap();
    assert!(
        resolution.changes.is_empty(),
        "the column's type holds the batch's"
    );
    let view = Arc::new(TableView::new(&table("t"), resolution.model, &resolver).unwrap());
    let error = LoweringPlan::new(resolver.stream.clone(), view, incoming, resolution.routes)
        .prepare(batch.clone(), None, &stamp(), None)
        .unwrap_err();
    assert_eq!(
        (error.kind(), error.code()),
        (ErrorKind::Schema, Some(codes::VALUE_UNREPRESENTABLE))
    );
}

#[test]
fn constant_metadata_columns_are_built_once_and_sliced_per_batch() {
    let resolver = resolver(capabilities(), plan(), &[]);
    let ids = |rows: i64| {
        batch(vec![(
            "id",
            Arc::new(Int64Array::from_iter_values(0..rows)) as _,
        )])
    };
    let incoming = Incoming::declared(TableSchema::from_arrow(&ids(1).schema()).unwrap());
    let resolution = resolver.resolve(&Model::default(), &incoming).unwrap();
    let view = Arc::new(TableView::new(&table("t"), resolution.model, &resolver).unwrap());
    let lowering = LoweringPlan::new(resolver.stream.clone(), view, incoming, resolution.routes);
    // The keys of the load epoch column, and the buffer they sit in.
    let keys = |rows: i64, stamp: &Stamp| {
        let prepared = lowering
            .prepare(ids(rows), None, stamp, None)
            .unwrap()
            .batch;
        let column = prepared.column(1).as_dictionary::<Int8Type>().clone();
        assert_eq!(column.len(), usize::try_from(rows).unwrap());
        assert!(column.keys().iter().all(|key| key == Some(0)));
        column.keys().values().inner().as_ptr()
    };
    let stamp = stamp();
    let hundred = keys(100, &stamp);
    assert_eq!(keys(100, &stamp), hundred, "the same size reuses them");
    assert_eq!(keys(60, &stamp), hundred, "a smaller batch reuses them");
    assert_eq!(
        keys(4, &stamp),
        hundred,
        "a much smaller batch reuses them too"
    );
    assert_eq!(keys(100, &stamp), hundred, "and so does the size after it");
    assert_ne!(keys(101, &stamp), hundred, "a larger batch gets its own");
    let later = Stamp {
        epoch: rdlt_connector::Epoch(6),
        ..stamp
    };
    let forty_one = keys(41, &stamp);
    assert_ne!(keys(41, &later), forty_one, "another session gets its own");
    let prepared = lowering.prepare(ids(3), None, &later, None).unwrap().batch;
    let epochs = constant(&prepared, 1, &DataType::Int64);
    assert_eq!(epochs.as_primitive::<Int64Type>().value(2), 6);
}

/// `batch` with its metadata columns decoded to the values they encode.
fn decoded(batch: &RecordBatch) -> RecordBatch {
    let fields: Vec<_> = batch
        .schema()
        .fields()
        .iter()
        .map(|field| match field.data_type() {
            DataType::Dictionary(_, values) => {
                field.as_ref().clone().with_data_type(*values.clone())
            }
            _ => field.as_ref().clone(),
        })
        .collect();
    let columns = batch
        .columns()
        .iter()
        .zip(&fields)
        .map(|(column, field)| arrow_cast::cast(column, field.data_type()).unwrap())
        .collect();
    RecordBatch::try_new(Arc::new(arrow_schema::Schema::new(fields)), columns).unwrap()
}

proptest! {
    #[test]
    fn a_plan_reused_across_batches_lowers_each_as_a_fresh_plan_does(
        batches in proptest::collection::vec((1_i64..300, 0_u64..3, 0_u64..3), 1..12),
    ) {
        let resolver = resolver(capabilities(), plan(), &[]);
        let ids = |rows: i64| {
            batch(vec![("id", Arc::new(Int64Array::from_iter_values(0..rows)) as _)])
        };
        let incoming = Incoming::declared(TableSchema::from_arrow(&ids(1).schema()).unwrap());
        let resolution = resolver.resolve(&Model::default(), &incoming).unwrap();
        let view = Arc::new(TableView::new(&table("t"), resolution.model, &resolver).unwrap());
        let fresh = || {
            LoweringPlan::new(resolver.stream.clone(), Arc::clone(&view), incoming.clone(), resolution.routes.clone())
        };
        let reused = fresh();
        // The epoch and load start vary apart, so each is checked on its own.
        for (rows, epoch, start) in batches {
            let stamp = Stamp {
                epoch: rdlt_connector::Epoch(epoch),
                loaded_at: UNIX_EPOCH + Duration::from_secs(1_000 + start),
                ..stamp()
            };
            let batch = ids(rows);
            let lowered = decoded(&reused.prepare(batch.clone(), None, &stamp, None).unwrap().batch);
            prop_assert_eq!(&lowered, &decoded(&fresh().prepare(batch.clone(), None, &stamp, None).unwrap().batch));
            let epochs = lowered.column(1).as_primitive::<Int64Type>();
            let epoch = i64::try_from(stamp.epoch.0).unwrap();
            prop_assert!(epochs.iter().all(|stored| stored == Some(epoch)));
            let loaded_at = lowered.column(2).as_primitive::<TimestampMicrosecondType>();
            let micros = i64::try_from(stamp.loaded_at.duration_since(UNIX_EPOCH).unwrap().as_micros()).unwrap();
            prop_assert!(loaded_at.iter().all(|at| at == Some(micros)));
        }
    }
}

#[test]
fn a_first_batch_of_nulls_creates_its_table_without_their_column() {
    let nulls = schema(&[("unknown", LogicalType::Null)]);
    let mut normalized = resolver(capabilities(), plan(), &[]);
    normalized.meta.id = Some("_rdlt_id".into());
    for resolving in [resolver(capabilities(), plan(), &[]), normalized] {
        let first = resolving.resolve(&Model::default(), &nulls).unwrap();
        assert_eq!(first.model.version, 1, "its rows create the table");
        assert!(
            first.model.columns.is_empty(),
            "a column of nulls has no type"
        );
        assert_eq!(first.routes, [Route::Skip]);
        let again = resolving.resolve(&first.model, &nulls).unwrap();
        assert_eq!(again.model.version, 1, "a batch that fits changes nothing");
        let valued = schema(&[("unknown", LogicalType::Int64)]);
        let wider = resolving.resolve(&first.model, &valued).unwrap();
        assert_eq!(wider.model.version, 2, "a value of the column adds it");
        assert!(matches!(wider.changes[..], [Change::Add { .. }]));
    }
    // Rows of nothing but nulls hold no key, so they create no merge table.
    let merged = resolver(capabilities(), plan(), &["unknown"]);
    let keyless = merged.resolve(&Model::default(), &nulls).unwrap();
    assert!(!keyless.model.created());
}

#[test]
fn rows_of_no_column_create_their_table() {
    let plain = resolver(capabilities(), plan(), &[]);
    let first = plain.resolve(&Model::default(), &schema(&[])).unwrap();
    assert_eq!(first.model.version, 1, "the engine's columns hold its rows");
    assert!(first.model.columns.is_empty());
    let again = plain.resolve(&first.model, &schema(&[])).unwrap();
    assert_eq!(again.model.version, 1, "a batch that fits changes nothing");
    let wider = plain
        .resolve(&first.model, &schema(&[("a", LogicalType::Int64)]))
        .unwrap();
    assert_eq!(wider.model.version, 2);
    assert!(matches!(wider.changes[..], [Change::Add { .. }]));
}

#[test]
fn a_column_of_nulls_arriving_at_a_json_column_lowers_to_nulls() {
    let resolver = resolver(capabilities(), plan(), &[]);
    let model = created(&resolver, &[("doc", LogicalType::Json)]);
    let nulls = batch(vec![(
        "doc",
        arrow_array::new_null_array(&DataType::Null, 2),
    )]);
    let prepared = prepared(&resolver, &model, &nulls);
    assert_eq!(prepared.batch.num_rows(), 2);
    assert_eq!(prepared.batch.column(0).null_count(), 2);
}

#[test]
fn a_map_column_lowers_as_a_list_of_key_and_value_structs() {
    use arrow_array::builder::{Int64Builder, MapBuilder, StringBuilder};
    let mut builder = MapBuilder::new(None, StringBuilder::new(), Int64Builder::new());
    builder.keys().append_value("k");
    builder.values().append_value(7);
    builder.append(true).unwrap();
    builder.append(false).unwrap();
    let map: ArrayRef = Arc::new(builder.finish());
    let batch = batch(vec![("m", map)]);
    let incoming = Incoming::declared(TableSchema::from_arrow(&batch.schema()).unwrap());
    let mut native = capabilities();
    native.nested.structs = true;
    native.nested.lists = true;
    let resolver = resolver(native, plan(), &[]);
    let model = resolver
        .resolve(&Model::default(), &incoming)
        .unwrap()
        .model;
    let prepared = prepared(&resolver, &model, &batch);
    let lists = prepared.batch.column(0).as_list::<i32>();
    assert!(lists.is_null(1));
    let entries = lists.value(0);
    let entries = entries.as_struct();
    assert_eq!(entries.column(0).as_string::<i32>().value(0), "k");
    assert_eq!(entries.column(1).as_primitive::<Int64Type>().value(0), 7);
}

#[test]
fn json_inside_a_list_stays_json_when_the_list_becomes_text() {
    let item = Field::new("item", LogicalType::Json, true);
    let logical = LogicalType::List(Box::new(item.clone()));
    let values: ArrayRef = Arc::new(StringArray::from(vec!["null", "{\"a\":1}"]));
    let list: ArrayRef = Arc::new(ListArray::new(
        Arc::new(item.to_arrow()),
        arrow_buffer::OffsetBuffer::from_lengths([2]),
        values,
        None,
    ));
    let text = super::convert::text(&list, &logical).unwrap();
    assert_eq!(text.as_string::<i32>().value(0), "[null,{\"a\":1}]");
}

#[test]
fn values_only_a_dropped_row_held_in_a_dictionary_are_not_converted() {
    use arrow_array::{DictionaryArray, DurationMicrosecondArray, types::Int32Type};
    let dropping = plan().schema(SchemaSettings::new().policy(SchemaPolicy::DiscardRow));
    let resolver = resolver(capabilities(), dropping, &[]);
    let nanos = LogicalType::Duration(rdlt_connector::TimeUnit::Nanosecond);
    let model = created(&resolver, &[("d", nanos)]);
    // Row 0 carries a new column, so it is dropped; its duration overflows nanoseconds.
    let values: ArrayRef = Arc::new(DurationMicrosecondArray::from(vec![i64::MIN / 2, 1]));
    let keys = Int32Array::from(vec![0, 1]);
    let durations = DictionaryArray::<Int32Type>::try_new(keys, values).unwrap();
    let batch = batch(vec![
        ("d", Arc::new(durations) as ArrayRef),
        (
            "new",
            Arc::new(Int64Array::from(vec![Some(1), None])) as ArrayRef,
        ),
    ]);
    let prepared = prepared(&resolver, &model, &batch);
    assert_eq!(prepared.discarded_rows, 1);
    assert_eq!(prepared.batch.num_rows(), 1);
}

#[test]
fn non_finite_floats_are_named_in_json() {
    let floats: ArrayRef = Arc::new(Float64Array::from(vec![
        Some(f64::NAN),
        Some(f64::INFINITY),
        Some(f64::NEG_INFINITY),
        Some(1.5),
        None,
    ]));
    let rendered = json(&floats, &LogicalType::Float64).unwrap();
    let rendered = rendered.as_string::<i32>();
    let texts: Vec<Option<&str>> = rendered.iter().collect();
    assert_eq!(
        texts,
        [
            Some("\"NaN\""),
            Some("\"Infinity\""),
            Some("\"-Infinity\""),
            Some("1.5"),
            None
        ]
    );
}

#[test]
fn floats_are_written_to_json_as_the_shortest_text_of_the_double_they_are() {
    // The last is exactly 83220810649108.625, halfway between two shortest texts: it goes to the
    // even one.
    let doubles: ArrayRef = Arc::new(Float64Array::from(vec![
        2.714_928_365_531_52e19,
        0.1,
        1e300,
        83_220_810_649_108.62,
    ]));
    let rendered = json(&doubles, &LogicalType::Float64).unwrap();
    let texts: Vec<Option<&str>> = rendered.as_string::<i32>().iter().collect();
    assert_eq!(
        texts,
        [
            Some("2.71492836553152e+19"),
            Some("0.1"),
            Some("1e+300"),
            Some("83220810649108.62")
        ]
    );
    // A 32-bit float is the 64-bit float it widens to: its text reads back as that float.
    let singles: ArrayRef = Arc::new(Float32Array::from(vec![0.1_f32, 16_777_216.0]));
    let rendered = json(&singles, &LogicalType::Float32).unwrap();
    let texts: Vec<Option<&str>> = rendered.as_string::<i32>().iter().collect();
    assert_eq!(texts, [Some("0.10000000149011612"), Some("16777216.0")]);
}

#[test]
fn a_float_stored_as_text_is_written_as_the_double_it_widens_to() {
    // A column of them may widen in place to doubles, whose text its cells are then read as.
    let values = [
        0.1_f32,
        -1.5,
        0.0,
        -0.0,
        16_777_216.0,
        f32::MAX,
        f32::MIN,
        f32::MIN_POSITIVE,
        f32::from_bits(1),
        f32::NAN,
        f32::INFINITY,
        f32::NEG_INFINITY,
    ];
    let singles: ArrayRef = Arc::new(Float32Array::from(values.to_vec()));
    let doubles: ArrayRef = Arc::new(Float64Array::from(
        values.iter().copied().map(f64::from).collect::<Vec<_>>(),
    ));
    let single = super::convert::text(&singles, &LogicalType::Float32).unwrap();
    let double = super::convert::text(&doubles, &LogicalType::Float64).unwrap();
    assert_eq!(single.to_data(), double.to_data());
    assert_eq!(single.as_string::<i32>().value(0), "0.10000000149011612");
}

#[test]
fn a_wall_clock_time_keeps_its_count_from_the_epoch_whatever_zone_shows_it() {
    use arrow_array::TimestampSecondArray;
    use rdlt_connector::TimeUnit as Unit;
    // 2018-11-04 00:00 never happened in São Paulo; the zone shows the instant, never moves it.
    let naive: ArrayRef = Arc::new(TimestampSecondArray::from(vec![Some(1_541_289_600), None]));
    let zoned = LogicalType::Timestamp(Unit::Second, Some(Arc::from("America/Sao_Paulo")));
    let placed = convert(&naive, &LogicalType::Timestamp(Unit::Second, None), &zoned).unwrap();
    let placed = placed.as_primitive::<arrow_array::types::TimestampSecondType>();
    assert_eq!(placed.value(0), 1_541_289_600);
    assert!(placed.is_null(1));
}

#[test]
fn a_date64_beyond_the_days_a_date32_holds_converts_to_its_exact_timestamp() {
    use rdlt_connector::TimeUnit as Unit;
    let days = i64::from(i32::MAX) + 10;
    let dates: ArrayRef = Arc::new(arrow_array::Date64Array::from(vec![days * 86_400_000]));
    let seconds = LogicalType::Timestamp(Unit::Second, None);
    let placed = convert(&dates, &LogicalType::Date, &seconds).unwrap();
    let placed = placed.as_primitive::<arrow_array::types::TimestampSecondType>();
    assert!(placed.is_valid(0));
    assert_eq!(placed.value(0), days * 86_400);
}

#[test]
fn times_widen_exactly_and_a_time_no_finer_unit_holds_is_refused() {
    use arrow_array::{Time32SecondArray, Time64MicrosecondArray};
    use rdlt_connector::TimeUnit as Unit;
    let seconds: ArrayRef = Arc::new(Time32SecondArray::from(vec![Some(-5), Some(90_000), None]));
    let nanos = convert(
        &seconds,
        &LogicalType::Time(Unit::Second),
        &LogicalType::Time(Unit::Nanosecond),
    )
    .unwrap();
    let nanos = nanos.as_primitive::<arrow_array::types::Time64NanosecondType>();
    assert_eq!(
        nanos.iter().collect::<Vec<_>>(),
        [Some(-5_000_000_000), Some(90_000_000_000_000), None]
    );
    let far: ArrayRef = Arc::new(Time32SecondArray::from(vec![i32::MAX]));
    assert!(
        convert(
            &far,
            &LogicalType::Time(Unit::Second),
            &LogicalType::Time(Unit::Millisecond)
        )
        .is_err()
    );
    let far: ArrayRef = Arc::new(Time64MicrosecondArray::from(vec![i64::MAX / 100]));
    assert!(
        convert(
            &far,
            &LogicalType::Time(Unit::Microsecond),
            &LogicalType::Time(Unit::Nanosecond)
        )
        .is_err()
    );
}

#[test]
fn dates_a_date32_cannot_hold_are_written_to_json_as_dates() {
    let days = i64::from(i32::MAX) + 10;
    let dates: ArrayRef = Arc::new(arrow_array::Date64Array::from(vec![
        86_400_000,
        days * 86_400_000,
    ]));
    let rendered = json(&dates, &LogicalType::Date).unwrap();
    let rendered = rendered.as_string::<i32>();
    assert_eq!(rendered.value(0), "\"1970-01-02\"");
    assert_eq!(rendered.value(1), "\"+5881580-07-21\"");
}

#[test]
fn a_far_date_nested_in_a_list_converts_to_json_items() {
    let days = i64::from(i32::MAX) + 10;
    let dates: ArrayRef = Arc::new(arrow_array::Date64Array::from(vec![days * 86_400_000]));
    let structs = StructArray::from(vec![(
        Arc::new(ArrowField::new("d", DataType::Date64, true)),
        dates,
    )]);
    let item = Field::new(
        "item",
        LogicalType::Struct(
            rdlt_connector::Fields::new(vec![Field::new("d", LogicalType::Date, true)]).unwrap(),
        ),
        true,
    );
    let list: ArrayRef = Arc::new(ListArray::new(
        Arc::new(ArrowField::new("item", structs.data_type().clone(), true)),
        arrow_buffer::OffsetBuffer::from_lengths([1]),
        Arc::new(structs),
        None,
    ));
    let from = LogicalType::List(Box::new(item));
    let to = LogicalType::List(Box::new(Field::new("item", LogicalType::Json, true)));
    let converted = convert(&list, &from, &to).unwrap();
    let items = converted.as_list::<i32>().value(0);
    assert_eq!(
        items.as_string::<i32>().value(0),
        "{\"d\":\"+5881580-07-21\"}"
    );
}

#[test]
fn a_column_stored_as_another_type_names_its_logical_type_in_the_batch() {
    use arrow_array::Date32Array;
    let mut text_dates = capabilities();
    text_dates.types.remove(&TypeKind::Date);
    let resolver = resolver(text_dates, plan(), &[]);
    let model = created(
        &resolver,
        &[("day", LogicalType::Date), ("n", LogicalType::Int64)],
    );
    let batch = batch(vec![
        ("day", Arc::new(Date32Array::from(vec![1])) as ArrayRef),
        ("n", Arc::new(Int64Array::from(vec![2])) as ArrayRef),
    ]);
    let prepared = prepared(&resolver, &model, &batch);
    let schema = prepared.batch.schema();
    let named = |column: &str| {
        let field = schema.field_with_name(column).unwrap();
        field
            .metadata()
            .get(rdlt_connector::LOGICAL_TYPE_KEY)
            .cloned()
    };
    assert_eq!(
        schema.field_with_name("day").unwrap().data_type(),
        &DataType::Utf8
    );
    let logical: LogicalType = serde_json::from_str(&named("day").unwrap()).unwrap();
    assert_eq!(logical, LogicalType::Date);
    assert_eq!(named("n"), None, "a column stored as its type names none");
}

#[test]
fn a_metadata_column_stored_as_another_type_names_its_logical_type_too() {
    let mut text_times = capabilities();
    text_times.types.remove(&TypeKind::Timestamp);
    let resolver = resolver(text_times, plan(), &[]);
    let model = created(&resolver, &[("n", LogicalType::Int64)]);
    let batch = batch(vec![("n", Arc::new(Int64Array::from(vec![2])) as ArrayRef)]);
    let prepared = prepared(&resolver, &model, &batch);
    let schema = prepared.batch.schema();
    let loaded_at = schema.field_with_name("_rdlt_loaded_at").unwrap();
    let named = loaded_at
        .metadata()
        .get(rdlt_connector::LOGICAL_TYPE_KEY)
        .unwrap();
    let logical: LogicalType = serde_json::from_str(named).unwrap();
    assert_eq!(logical, super::lower::loaded_at_type());
}

/// Columns `fields`, those named in `rounded` holding an integer a float would round.
fn inexact(fields: &[(&str, LogicalType)], rounded: &[&str]) -> Incoming {
    schema(fields).rounding(
        rounded
            .iter()
            .map(|column| ColumnPath::from(*column))
            .collect(),
    )
}

/// Capabilities that widen integers of 64 bits to floats of 64 where `widens`.
fn int_to_float(widens: bool) -> Capabilities {
    let mut capabilities = capabilities();
    if widens {
        capabilities
            .schema_changes
            .widenings
            .insert((TypeKind::Int64, TypeKind::Float64));
    }
    capabilities
}

#[test]
fn a_float_column_takes_integers_a_float_holds_exactly_and_no_others() {
    let resolver = resolver(capabilities(), plan(), &[]);
    let model = created(&resolver, &[("amount", LogicalType::Float64)]);
    let exact = resolver
        .resolve(&model, &schema(&[("amount", LogicalType::Int64)]))
        .unwrap();
    assert_eq!(exact.routes, [Route::Column(0)]);
    assert!(exact.changes.is_empty(), "{:?}", exact.changes);
    let rounded = resolver
        .resolve(
            &model,
            &inexact(&[("amount", LogicalType::Int64)], &["amount"]),
        )
        .unwrap();
    assert_eq!(rounded.routes, [Route::Column(1)]);
    assert_eq!(
        columns(&rounded.model)[1],
        ("amount__json".to_owned(), LogicalType::Json)
    );
}

#[test]
fn floats_after_64_bit_integers_take_a_float_variant_whatever_the_integers() {
    // A float rounds integers beyond 2⁵³, so a column of integers never becomes one of floats in
    // place, even where the destination could widen it.
    for widens in [true, false] {
        let resolver = resolver(int_to_float(widens), plan(), &[]);
        for rounded in [&[][..], &["amount"][..]] {
            let integers = inexact(&[("amount", LogicalType::Int64)], rounded);
            let model = resolver
                .resolve(&Model::default(), &integers)
                .unwrap()
                .model;
            let floats = resolver
                .resolve(&model, &schema(&[("amount", LogicalType::Float64)]))
                .unwrap();
            let case = format!("widens {widens}, rounded {rounded:?}");
            assert_eq!(floats.routes, [Route::Column(1)], "{case}");
            assert_eq!(
                columns(&floats.model)[1],
                ("amount__float64".to_owned(), LogicalType::Float64),
                "{case}"
            );
        }
    }
}

#[test]
fn integers_a_float_would_round_change_nothing_in_a_column_of_integers() {
    let resolver = resolver(int_to_float(true), plan(), &[]);
    let model = created(&resolver, &[("amount", LogicalType::Int64)]);
    let rounded = resolver
        .resolve(
            &model,
            &inexact(&[("amount", LogicalType::Int64)], &["amount"]),
        )
        .unwrap();
    assert_eq!(rounded.routes, [Route::Column(0)]);
    assert!(rounded.changes.is_empty(), "{:?}", rounded.changes);
    assert_eq!(rounded.model, model);
}

#[test]
fn floats_go_to_a_variant_of_the_column_that_holds_them_where_one_exists() {
    let resolver = resolver(capabilities(), plan(), &[]);
    let model = created(&resolver, &[("amount", LogicalType::Int64)]);
    let text = resolver
        .resolve(&model, &schema(&[("amount", LogicalType::Utf8)]))
        .unwrap();
    assert_eq!(
        columns(&text.model)[1],
        ("amount__json".to_owned(), LogicalType::Json)
    );
    let floats = resolver
        .resolve(&text.model, &schema(&[("amount", LogicalType::Float64)]))
        .unwrap();
    assert_eq!(floats.routes, [Route::Column(1)]);
    assert!(floats.changes.is_empty(), "{:?}", floats.changes);
}

#[test]
fn json_at_a_column_of_integers_splits_over_it_and_its_json_variant() {
    use super::resolve::Rest;
    let resolver = resolver(capabilities(), plan(), &[]);
    let model = created(&resolver, &[("amount", LogicalType::Int64)]);
    let json = resolver
        .resolve(&model, &schema(&[("amount", LogicalType::Json)]))
        .unwrap();
    assert_eq!(
        json.routes,
        [Route::Split {
            own: 0,
            rest: Rest::Column(1)
        }]
    );
}

#[test]
fn rows_whose_json_its_own_column_does_not_hold_are_dropped_and_the_column_is_stored_as_read() {
    use super::resolve::Rest;
    use arrow_array::BooleanArray;
    use arrow_schema::Schema;
    let stream = plan().schema(SchemaSettings::new().policy(SchemaPolicy::DiscardRow));
    let resolver = resolver(capabilities(), stream, &[]);
    let model = created(&resolver, &[("amount", LogicalType::Int64)]);
    let incoming = schema(&[("amount", LogicalType::Json)]);
    let resolution = resolver.resolve(&model, &incoming).unwrap();
    assert_eq!(
        resolution.routes,
        [Route::Split {
            own: 0,
            rest: Rest::DiscardRows
        }]
    );
    let view = Arc::new(TableView::new(&table("t"), resolution.model, &resolver).unwrap());
    let lowering = LoweringPlan::new(resolver.stream.clone(), view, incoming, resolution.routes);
    let extension = [("ARROW:extension:name".to_owned(), "arrow.json".to_owned())];
    let amount = ArrowField::new("amount", DataType::Utf8, true).with_metadata(extension.into());
    let amounts = StringArray::from(vec![Some("1"), Some("\"x\""), None, Some("2")]);
    let batch =
        RecordBatch::try_new(Arc::new(Schema::new(vec![amount])), vec![Arc::new(amounts)]).unwrap();
    // The string is no integer: its row is dropped, the others kept, a null among them.
    assert_eq!(
        lowering.kept(&batch).unwrap(),
        Some(BooleanArray::from(vec![true, false, true, true]))
    );
    // The column of integers reads the JSON in part, which what lowering it takes counts.
    assert_eq!(
        *lowering.stored(),
        [Some(rdlt_connector::cost::Stored {
            column: LogicalType::Int64,
            text: false,
            read: true,
        })]
    );
}

#[test]
fn a_row_is_kept_only_where_neither_a_new_column_nor_a_split_column_drops_it() {
    use super::resolve::Rest;
    use arrow_array::BooleanArray;
    use arrow_schema::Schema;
    let stream = plan().schema(SchemaSettings::new().policy(SchemaPolicy::DiscardRow));
    let resolver = resolver(capabilities(), stream, &[]);
    let model = created(&resolver, &[("amount", LogicalType::Int64)]);
    let incoming = schema(&[("amount", LogicalType::Json), ("extra", LogicalType::Utf8)]);
    let resolution = resolver.resolve(&model, &incoming).unwrap();
    assert_eq!(
        resolution.routes,
        [
            Route::Split {
                own: 0,
                rest: Rest::DiscardRows
            },
            Route::DiscardRows
        ]
    );
    let view = Arc::new(TableView::new(&table("t"), resolution.model, &resolver).unwrap());
    let lowering = LoweringPlan::new(resolver.stream.clone(), view, incoming, resolution.routes);
    let extension = [("ARROW:extension:name".to_owned(), "arrow.json".to_owned())];
    let schema = Schema::new(vec![
        ArrowField::new("amount", DataType::Utf8, true).with_metadata(extension.into()),
        ArrowField::new("extra", DataType::Utf8, true),
    ]);
    // The second row's amount is no integer; the third holds a new column's value.
    let amounts = StringArray::from(vec![Some("1"), Some("\"x\""), Some("2"), Some("3")]);
    let extras = StringArray::from(vec![None, None, Some("e"), None]);
    let batch =
        RecordBatch::try_new(Arc::new(schema), vec![Arc::new(amounts), Arc::new(extras)]).unwrap();
    assert_eq!(
        lowering.kept(&batch).unwrap(),
        Some(BooleanArray::from(vec![true, false, false, true]))
    );
}

#[test]
fn a_column_of_nulls_arriving_at_a_typed_column_is_charged_as_the_nulls_it_fills() {
    use arrow_array::NullArray;
    let resolver = resolver(capabilities(), plan(), &[]);
    let model = created(
        &resolver,
        &[("id", LogicalType::Int64), ("amount", LogicalType::Int64)],
    );
    let batch = batch(vec![
        ("id", Arc::new(Int64Array::from(vec![1, 2])) as _),
        ("amount", Arc::new(NullArray::new(2)) as _),
    ]);
    let incoming = Incoming::declared(TableSchema::from_arrow(&batch.schema()).unwrap());
    let resolution = resolver.resolve(&model, &incoming).unwrap();
    let view = Arc::new(TableView::new(&table("t"), resolution.model, &resolver).unwrap());
    let lowering = LoweringPlan::new(resolver.stream.clone(), view, incoming, resolution.routes);
    let id = rdlt_connector::cost::Stored {
        column: LogicalType::Int64,
        text: false,
        read: false,
    };
    assert_eq!(*lowering.stored(), [Some(id), None]);
    assert_eq!(
        lowering.null_fill(2),
        rdlt_connector::cost::nulls(&DataType::Int64, 2)
    );
}

#[test]
fn a_merge_key_of_64_bit_integers_never_widens_to_floats() {
    let resolver = resolver(int_to_float(true), plan(), &["id"]);
    for rounded in [&[][..], &["id"][..]] {
        let integers = inexact(&[("id", LogicalType::Int64)], rounded);
        let model = resolver
            .resolve(&Model::default(), &integers)
            .unwrap()
            .model;
        let error = resolver
            .resolve(&model, &schema(&[("id", LogicalType::Float64)]))
            .unwrap_err();
        assert_eq!(error.code(), Some(codes::MERGE_KEY_CHANGED), "{rounded:?}");
    }
}

/// Capabilities storing decimals as text, as SQLite does.
fn decimals_as_text() -> Capabilities {
    let mut capabilities = capabilities();
    capabilities.types.remove(&TypeKind::Decimal);
    capabilities
}

#[test]
fn a_decimal_key_stored_as_text_widens_where_its_values_render_alike() {
    let resolver = resolver(decimals_as_text(), plan(), &["id"]);
    let model = created(&resolver, &[("id", decimal(10, 2))]);
    let wider = resolver
        .resolve(&model, &schema(&[("id", decimal(20, 2))]))
        .unwrap();
    assert_eq!(wider.routes, [Route::Column(0)]);
    assert_eq!(columns(&wider.model)[0], ("id".to_owned(), decimal(20, 2)));
    let finer = resolver
        .resolve(&model, &schema(&[("id", decimal(12, 4))]))
        .unwrap_err();
    assert_eq!(
        finer.code(),
        Some(codes::MERGE_KEY_CHANGED),
        "1.50 renders as 1.5000 once the scale grows"
    );
}

#[test]
fn an_integer_key_stored_as_text_widens_to_whole_decimals_and_never_to_fractions() {
    let mut capabilities = decimals_as_text();
    capabilities.types.remove(&TypeKind::Int64);
    let resolver = resolver(capabilities, plan(), &["id"]);
    let model = created(&resolver, &[("id", LogicalType::Int64)]);
    let whole = resolver
        .resolve(&model, &schema(&[("id", decimal(20, 0))]))
        .unwrap();
    assert_eq!(columns(&whole.model)[0], ("id".to_owned(), decimal(20, 0)));
    let fractions = resolver
        .resolve(&model, &schema(&[("id", decimal(22, 2))]))
        .unwrap_err();
    assert_eq!(fractions.code(), Some(codes::MERGE_KEY_CHANGED));
}

#[test]
fn an_integer_key_stored_by_value_never_becomes_text() {
    // Even where the destination could change the column to text.
    let mut to_text = decimals_as_text();
    to_text
        .schema_changes
        .widenings
        .insert((TypeKind::Int64, TypeKind::Utf8));
    let resolver = resolver(to_text, plan(), &["id"]);
    let model = created(&resolver, &[("id", LogicalType::Int64)]);
    let error = resolver
        .resolve(&model, &schema(&[("id", decimal(20, 0))]))
        .unwrap_err();
    assert_eq!(
        error.code(),
        Some(codes::MERGE_KEY_CHANGED),
        "stored integers never match keys stored as text"
    );
}

#[test]
fn integers_a_float_variant_could_cast_take_a_variant_of_integers_instead() {
    let mut fixed = capabilities();
    fixed.schema_changes.widenings.clear();
    let resolver = resolver(fixed, plan(), &[]);
    let model = created(&resolver, &[("amount", LogicalType::Int32)]);
    let floats = resolver
        .resolve(&model, &schema(&[("amount", LogicalType::Float64)]))
        .unwrap();
    assert_eq!(
        columns(&floats.model)[1],
        ("amount__float64".to_owned(), LogicalType::Float64)
    );
    let integers = resolver
        .resolve(&floats.model, &schema(&[("amount", LogicalType::Int64)]))
        .unwrap();
    assert_eq!(integers.routes, [Route::Column(2)]);
    assert_eq!(
        columns(&integers.model)[2],
        ("amount__int64".to_owned(), LogicalType::Int64)
    );
}

#[test]
fn a_float_column_takes_exact_integers_before_any_variant_of_it_does() {
    // Text makes a hinted column of floats a variant of JSON, which holds anything.
    let stream = plan().hint("amount", LogicalType::Float64);
    let resolver = resolver(capabilities(), stream, &[]);
    let model = created(&resolver, &[("amount", LogicalType::Utf8)]);
    assert_eq!(
        columns(&model),
        [
            ("amount".to_owned(), LogicalType::Float64),
            ("amount__json".to_owned(), LogicalType::Json)
        ]
    );
    let exact = resolver
        .resolve(&model, &schema(&[("amount", LogicalType::Int64)]))
        .unwrap();
    assert_eq!(exact.routes, [Route::Column(0)]);
    let rounded = resolver
        .resolve(
            &model,
            &inexact(&[("amount", LogicalType::Int64)], &["amount"]),
        )
        .unwrap();
    assert_eq!(rounded.routes, [Route::Column(1)]);
}

#[test]
fn integers_convert_to_floats_only_where_a_float_holds_every_one_exactly() {
    let edge = 1_i64 << 53;
    let exact: ArrayRef = Arc::new(Int64Array::from(vec![edge, -edge, 7]));
    let floats = convert(&exact, &LogicalType::Int64, &LogicalType::Float64).unwrap();
    assert_eq!(floats.data_type(), &DataType::Float64);
    let rounding: ArrayRef = Arc::new(Int64Array::from(vec![1, edge + 1]));
    assert!(convert(&rounding, &LogicalType::Int64, &LogicalType::Float64).is_err());
    // Unsigned 32-bit integers never round, and an encoded column rounds only by what its
    // rows name.
    let unsigned: ArrayRef = Arc::new(arrow_array::UInt32Array::from(vec![u32::MAX]));
    assert!(convert(&unsigned, &LogicalType::Int64, &LogicalType::Float64).is_ok());
    let values: ArrayRef = Arc::new(Int64Array::from(vec![7, edge + 1]));
    let keys = |keys: Vec<i32>| -> ArrayRef {
        let keys = Int32Array::from(keys);
        Arc::new(arrow_array::DictionaryArray::try_new(keys, Arc::clone(&values)).unwrap())
    };
    assert!(
        convert(
            &keys(vec![0, 0]),
            &LogicalType::Int64,
            &LogicalType::Float64
        )
        .is_ok()
    );
    assert!(
        convert(
            &keys(vec![0, 1]),
            &LogicalType::Int64,
            &LogicalType::Float64
        )
        .is_err()
    );
}

#[test]
fn a_value_a_conversion_cannot_hold_fails_it_rather_than_turning_null() {
    let wide: ArrayRef = Arc::new(Int64Array::from(vec![1, i64::MAX]));
    assert!(convert(&wide, &LogicalType::Int64, &LogicalType::Int32).is_err());
}

#[test]
fn a_list_view_of_maps_normalizes_as_the_list_it_views() {
    use arrow_array::builder::{Int64Builder, MapBuilder, StringBuilder};
    use arrow_buffer::{OffsetBuffer, ScalarBuffer};
    let mut maps = MapBuilder::new(None, StringBuilder::new(), Int64Builder::new());
    for (key, value) in [("a", 1), ("b", 2)] {
        maps.keys().append_value(key);
        maps.values().append_value(value);
        maps.append(true).unwrap();
    }
    let maps: ArrayRef = Arc::new(maps.finish());
    let item = Arc::new(ArrowField::new("item", maps.data_type().clone(), true));
    let list: ArrayRef = Arc::new(ListArray::new(
        Arc::clone(&item),
        OffsetBuffer::from_lengths([2]),
        Arc::clone(&maps),
        None,
    ));
    let view: ArrayRef = Arc::new(arrow_array::ListViewArray::new(
        Arc::clone(&item),
        ScalarBuffer::from(vec![0_i32]),
        ScalarBuffer::from(vec![2_i32]),
        Arc::clone(&maps),
        None,
    ));
    let large_list: ArrayRef = Arc::new(arrow_array::LargeListArray::new(
        Arc::clone(&item),
        OffsetBuffer::from_lengths([2]),
        Arc::clone(&maps),
        None,
    ));
    let large_view: ArrayRef = Arc::new(arrow_array::LargeListViewArray::new(
        item,
        ScalarBuffer::from(vec![0_i64]),
        ScalarBuffer::from(vec![2_i64]),
        maps,
        None,
    ));
    for (view, list) in [(view, list), (large_view, large_list)] {
        let field =
            Field::from_arrow(&ArrowField::new("m", list.data_type().clone(), true)).unwrap();
        let normalize = |array| super::convert::normalize(array, field.logical_type()).unwrap();
        assert_eq!(normalize(&view).as_ref(), normalize(&list).as_ref());
    }
}

/// The plan lowering `batch` into `model`, as a partition finds it.
fn lowering(resolver: &Resolver, model: &Model, batch: &RecordBatch) -> LoweringPlan {
    let incoming = Incoming::declared(TableSchema::from_arrow(&batch.schema()).unwrap());
    let resolution = resolver.resolve(model, &incoming).unwrap();
    let view = Arc::new(TableView::new(&table("t"), resolution.model, resolver).unwrap());
    LoweringPlan::new(resolver.stream.clone(), view, incoming, resolution.routes)
}

#[test]
fn columns_a_batch_holds_nothing_in_are_nulls_as_the_destination_stores_them() {
    const ROWS: usize = 1_000;
    // A destination without decimals stores them as text.
    let mut texts = capabilities();
    texts.types.remove(&TypeKind::Decimal);
    let resolver = resolver(texts, plan(), &[]);
    let model = created(
        &resolver,
        &[
            ("id", LogicalType::Int64),
            ("wide", decimal(76, 0)),
            ("absent", decimal(76, 0)),
        ],
    );
    let ids: ArrayRef = Arc::new(Int64Array::from_iter_values(0..1_000));
    // The batch sends `wide` typed null, and lacks `absent`.
    let batch = batch(vec![
        ("id", ids),
        ("wide", arrow_array::new_null_array(&DataType::Null, ROWS)),
    ]);
    let plan = lowering(&resolver, &model, &batch);
    // Two columns of text nulls share one array: an offset a row and a bit of validity, never
    // 32 bytes a row, and charged once.
    let text = rdlt_connector::cost::nulls(&DataType::Utf8, ROWS);
    assert_eq!(plan.null_fill(ROWS), text);
    assert!(text < 16 * 1_000);
    assert_eq!(plan.null_fill(0), 0);
    let prepared = plan.prepare(batch.clone(), None, &stamp(), None).unwrap();
    for column in [1, 2] {
        let nulls = prepared.batch.column(column);
        assert_eq!(nulls.data_type(), &DataType::Utf8);
        assert_eq!(nulls.null_count(), ROWS);
        let bytes = nulls.to_data().get_slice_memory_size().unwrap();
        assert!(u64::try_from(bytes).unwrap() <= text, "{bytes}");
    }
    assert!(Arc::ptr_eq(
        prepared.batch.column(1),
        prepared.batch.column(2)
    ));
    // A table the batch creates has no column for one typed null, and nothing to fill.
    let created = lowering(&resolver, &Model::default(), &batch);
    assert_eq!(created.null_fill(ROWS), 0);
}

#[test]
fn a_rows_metadata_of_bytes_costs_its_widest_value_and_as_text_its_hex_beside_it() {
    let row_bytes = |capabilities: Capabilities, lineage: bool| {
        let mut resolver = resolver(capabilities, plan(), &["id"]);
        if lineage {
            resolver.meta.id = Some("_rdlt_id".into());
        }
        let ids = batch(vec![("id", Arc::new(Int64Array::from(vec![1_i64])) as _)]);
        let incoming = Incoming::declared(TableSchema::from_arrow(&ids.schema()).unwrap());
        let resolution = resolver.resolve(&Model::default(), &incoming).unwrap();
        let view = Arc::new(TableView::new(&table("t"), resolution.model, &resolver).unwrap());
        let metadata: Vec<LogicalType> = view
            .physical
            .iter()
            .skip(view.model.columns.len() + 2)
            .map(|field| field.logical_type().clone())
            .collect();
        let plan = LoweringPlan::new(resolver.stream.clone(), view, incoming, resolution.routes);
        (plan.row_bytes(), metadata)
    };
    // A keyed table's sequence, and a normalized row's id, are bytes: seventy-two bytes a row
    // each, rather than a value's slot.
    assert_eq!(
        row_bytes(capabilities(), false),
        (72, vec![LogicalType::Binary])
    );
    assert_eq!(
        row_bytes(capabilities(), true),
        (144, vec![LogicalType::Binary, LogicalType::Binary])
    );
    // Stored as text, an id is built as bytes and written beside them as hex.
    let mut text = capabilities();
    text.types.remove(&TypeKind::Binary);
    assert_eq!(
        row_bytes(text, true),
        (240, vec![LogicalType::Utf8, LogicalType::Utf8])
    );
}

/// The load start column of `ids` prepared as a load stamped `stamp`, or why it was refused.
fn loaded_at(stamp: &Stamp) -> Result<i64, crate::error::Error> {
    let resolver = resolver(capabilities(), plan(), &[]);
    let ids = batch(vec![(
        "id",
        Arc::new(Int64Array::from(vec![1_i64])) as ArrayRef,
    )]);
    let incoming = Incoming::declared(TableSchema::from_arrow(&ids.schema()).unwrap());
    let resolution = resolver.resolve(&Model::default(), &incoming).unwrap();
    let view = Arc::new(TableView::new(&table("t"), resolution.model, &resolver).unwrap());
    let lowering = LoweringPlan::new(resolver.stream.clone(), view, incoming, resolution.routes);
    let prepared = decoded(&lowering.prepare(ids, None, stamp, None)?.batch);
    Ok(prepared
        .column(2)
        .as_primitive::<TimestampMicrosecondType>()
        .value(0))
}

/// The deletion time a soft-deleting change stream's table records for a delete prepared as a
/// load stamped `stamp`, or why it was refused.
fn deleted_at(stamp: &Stamp) -> Result<i64, crate::error::Error> {
    let mut resolver = resolver(capabilities(), plan(), &["id"]);
    let layout = Some(ChangeLayout::Merge { soft: true });
    resolver.meta = MetaNames::assign_changes(&resolver.naming, true, LineageColumns::None, layout);
    let seq = FixedSizeBinaryArray::try_from_iter([[0_u8; 16]].into_iter()).unwrap();
    let pushed = batch(vec![
        ("id", Arc::new(Int64Array::from(vec![1_i64])) as ArrayRef),
        (
            OP_COLUMN,
            Arc::new(Int8Array::from(vec![ChangeOp::Delete.code()])) as ArrayRef,
        ),
        (SEQ_COLUMN, Arc::new(seq) as ArrayRef),
    ]);
    let (ids, changes) = ChangeRows::split(&pushed).unwrap();
    let incoming = Incoming::declared(TableSchema::from_arrow(&ids.schema()).unwrap());
    let resolution = resolver.resolve(&Model::default(), &incoming).unwrap();
    let view = Arc::new(TableView::new(&table("t"), resolution.model, &resolver).unwrap());
    let lowering = LoweringPlan::new(resolver.stream.clone(), view, incoming, resolution.routes);
    let prepared = decoded(&lowering.prepare(ids, None, stamp, Some(changes))?.batch);
    let deleted = prepared
        .column_by_name(DELETED_AT_COLUMN)
        .expect("a soft-deleting table records when a row was deleted");
    Ok(deleted.as_primitive::<TimestampMicrosecondType>().value(0))
}

#[test]
fn a_load_started_before_the_epoch_stamps_its_rows_with_that_instant() {
    let before = Stamp {
        loaded_at: UNIX_EPOCH - Duration::from_nanos(1_500),
        ..stamp()
    };
    assert_eq!(
        loaded_at(&before).unwrap(),
        -2,
        "the earlier of two microseconds"
    );
    let whole = Stamp {
        loaded_at: UNIX_EPOCH - Duration::from_secs(3),
        ..stamp()
    };
    assert_eq!(loaded_at(&whole).unwrap(), -3_000_000);
}

#[test]
fn a_load_stamped_beyond_what_microseconds_hold_is_refused() {
    let beyond = Stamp {
        loaded_at: UNIX_EPOCH + Duration::from_secs(10_000_000_000_000),
        ..stamp()
    };
    let refused = loaded_at(&beyond).unwrap_err();
    assert_eq!(refused.kind(), ErrorKind::Internal);
    assert!(
        std::error::Error::source(&refused).is_some(),
        "{refused:?} keeps its cause"
    );
}

#[test]
fn a_soft_delete_is_stamped_exactly_before_the_epoch_and_refused_beyond() {
    let before = Stamp {
        loaded_at: UNIX_EPOCH - Duration::from_nanos(1_500),
        ..stamp()
    };
    assert_eq!(deleted_at(&before).unwrap(), -2);
    let beyond = Stamp {
        loaded_at: UNIX_EPOCH + Duration::from_secs(10_000_000_000_000),
        ..stamp()
    };
    assert_eq!(deleted_at(&beyond).unwrap_err().kind(), ErrorKind::Internal);
}

/// Bytes render as lower-case hex and UUIDs hyphenated, in text and in JSON, every byte value
/// at every position.
#[test]
fn bytes_and_uuids_render_as_lower_case_hex() {
    use super::convert::text;
    use arrow_array::BinaryArray;
    use std::fmt::Write as _;
    let every: Vec<u8> = (0..=255).collect();
    let mut expected = String::new();
    for byte in &every {
        write!(expected, "{byte:02x}").unwrap();
    }
    let bytes: ArrayRef = Arc::new(BinaryArray::from(vec![Some(every.as_slice()), None]));
    let rendered = text(&bytes, &LogicalType::Binary).unwrap();
    assert_eq!(rendered.as_string::<i32>().value(0), expected);
    assert!(rendered.is_null(1));
    let uuid: [u8; 16] = [
        0x00, 0x1f, 0xa0, 0xff, 0x10, 0x01, 0x7e, 0x80, 0x09, 0x90, 0xab, 0xcd, 0xef, 0x12, 0x34,
        0x56,
    ];
    let uuids: ArrayRef =
        Arc::new(FixedSizeBinaryArray::try_from_iter([uuid].into_iter()).unwrap());
    let hyphenated = "001fa0ff-1001-7e80-0990-abcdef123456";
    let rendered = text(&uuids, &LogicalType::Uuid).unwrap();
    assert_eq!(rendered.as_string::<i32>().value(0), hyphenated);
    let list = LogicalType::List(Box::new(Field::new("item", LogicalType::Uuid, true)));
    let items: ArrayRef = Arc::new(ListArray::new(
        Arc::new(Field::new("item", LogicalType::Uuid, true).to_arrow()),
        arrow_buffer::OffsetBuffer::from_lengths([1]),
        uuids,
        None,
    ));
    let encoded = json(&items, &list).unwrap();
    assert_eq!(
        encoded.as_string::<i32>().value(0),
        format!("[\"{hyphenated}\"]")
    );
}
