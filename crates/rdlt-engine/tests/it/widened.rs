//! Every widening the type lattice makes, as each destination applies it to what it already
//! holds, and as one storing floats and decimals as text does: a value read back after its column
//! widened, under the type state then records, means what it meant before.

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{
    Array, ArrayRef, Decimal128Array, Decimal256Array, Float64Array, Int32Array, Int64Array,
    RecordBatch,
};
use arrow_buffer::i256;
use arrow_schema::{DataType, Field, Schema};
use rdlt_connector::{
    DecimalType, Destination, LogicalType, OpenContext, PipelineId, PipelineState, TablePath,
    TimeUnit, TypeKind,
};
use rdlt_engine::RunStatus;
use rdlt_testkit::canon::Canon;
use rdlt_testkit::decode;

use crate::support::batches::{BatchStream, batches};
use crate::support::destinations::limited;
use crate::support::targets::Target;
use crate::support::{commit_every, engine, pipeline, stream};

/// Rows each column holds before its widening.
const ROWS: usize = 6;

const UNITS: [TimeUnit; 4] = [
    TimeUnit::Second,
    TimeUnit::Millisecond,
    TimeUnit::Microsecond,
    TimeUnit::Nanosecond,
];

/// Every type of numbers or temporal values a column may take, and widen from.
fn types() -> Vec<LogicalType> {
    let decimal = |precision, scale| {
        LogicalType::Decimal(DecimalType::new(precision, scale).expect("a decimal type"))
    };
    let mut types = vec![
        LogicalType::Int8,
        LogicalType::Int16,
        LogicalType::Int32,
        LogicalType::Int64,
        LogicalType::Float32,
        LogicalType::Float64,
        decimal(5, 2),
        decimal(19, 4),
        decimal(39, 2),
        LogicalType::Date,
    ];
    for unit in UNITS {
        types.extend([LogicalType::Time(unit), LogicalType::Duration(unit)]);
        for zone in [None, Some("UTC"), Some("America/New_York"), Some("+05:30")] {
            types.push(LogicalType::Timestamp(unit, zone.map(Arc::from)));
        }
    }
    types
}

/// `ROWS` values of `logical`, at its edges and between, that every type it widens to holds.
fn values(logical: &LogicalType) -> ArrayRef {
    let data_type = logical.to_arrow();
    let cast = |values: ArrayRef| arrow_cast::cast(&values, &data_type).expect("a cast");
    match &data_type {
        DataType::Float32 | DataType::Float64 => cast(Arc::new(Float64Array::from(vec![
            0.0,
            0.1,
            -1.5,
            f64::from(f32::MAX),
            f64::from(f32::MIN_POSITIVE),
            16_777_216.0,
        ]))),
        DataType::Decimal128(precision, scale) => {
            let most = 10_i128.pow(u32::from(*precision)) - 1;
            let values = Decimal128Array::from(vec![0, 1, -1, 1_234, most, -most]);
            Arc::new(
                values
                    .with_precision_and_scale(*precision, *scale)
                    .expect("a decimal"),
            )
        }
        DataType::Decimal256(precision, scale) => {
            let most = i256::from_string(&"9".repeat(usize::from(*precision))).expect("digits");
            let values = vec![i256::ZERO, i256::ONE, i256::MINUS_ONE, most, -most, most];
            let values = Decimal256Array::from(values);
            Arc::new(
                values
                    .with_precision_and_scale(*precision, *scale)
                    .expect("a decimal"),
            )
        }
        DataType::Date32 | DataType::Time32(_) => cast(Arc::new(Int32Array::from(vec![
            -106_000, -1, 0, 1, 18_262, 86_399,
        ]))),
        DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64 => {
            let (least, most) = match &data_type {
                DataType::Int8 => (i64::from(i8::MIN), i64::from(i8::MAX)),
                DataType::Int16 => (i64::from(i16::MIN), i64::from(i16::MAX)),
                DataType::Int32 => (i64::from(i32::MIN), i64::from(i32::MAX)),
                _ => (i64::MIN, i64::MAX),
            };
            cast(Arc::new(Int64Array::from(vec![least, -1, 0, 1, 100, most])))
        }
        // Seconds, the coarsest unit, a nanosecond still holds.
        _ => cast(Arc::new(Int64Array::from(vec![
            -9_000_000_000,
            -86_400_001,
            -1,
            0,
            1_577_854_800,
            9_000_000_000,
        ]))),
    }
}

/// What each column `c{index}` and its variants of the table `events` at `store` hold of each
/// row, by id: read as what they mean under the type state records for them, so a value whose
/// text is read under a type it widened to is read as that type reads it.
fn held(
    target: Target,
    store: &str,
    recorded: &BTreeMap<String, LogicalType>,
) -> BTreeMap<(String, i64), Canon> {
    let mut held = BTreeMap::new();
    for batch in target.published(store, "events") {
        let ids = arrow_cast::cast(batch.column_by_name("id").expect("ids"), &DataType::Int64)
            .expect("integer ids");
        let schema = batch.schema();
        for (field, column) in schema.fields().iter().zip(batch.columns()) {
            if !field.name().starts_with('c') {
                continue;
            }
            let logical = recorded
                .get(field.name())
                .unwrap_or_else(|| panic!("state records column {}", field.name()));
            let lowered = match column.data_type() {
                DataType::Utf8 if *logical != LogicalType::Utf8 => LogicalType::Utf8,
                _ => logical.clone(),
            };
            for row in 0..batch.num_rows() {
                let id = ids.as_primitive::<Int64Type>().value(row);
                let cell = decode::cell(column.as_ref(), row, logical, &lowered, logical);
                held.insert((field.name().clone(), id), cell);
            }
        }
    }
    held
}

/// The type state records for each column of the table `events` of the pipeline `store`, by its
/// name.
async fn recorded(destination: &dyn Destination, store: &str) -> BTreeMap<String, LogicalType> {
    let context = OpenContext {
        pipeline: PipelineId::parse(store).expect("a valid pipeline"),
    };
    let opened = destination.open(&context).await.expect("it opens");
    let state = PipelineState::from_records(&opened.state).expect("the state reads");
    let path = TablePath::new(["events"]).expect("a valid path");
    let (_, schema) = state.tables[&path]
        .schema
        .clone()
        .expect("state records the table's schema");
    schema
        .fields()
        .iter()
        .map(|field| (field.name().to_owned(), field.logical_type().clone()))
        .collect()
}

/// Where each round widens its columns: a reference destination, or the memory destination
/// storing floats and decimals as text, which widens a column of them in place without a rewrite.
#[derive(Clone, Copy, Debug)]
enum Place {
    Reference(Target),
    Textual,
}

impl Place {
    /// The destination of `store` at this place.
    async fn destination(self, store: &str) -> Arc<dyn Destination> {
        match self {
            Self::Reference(target) => target.destination(store).await,
            Self::Textual => limited(Target::Memory.destination(store).await, |capabilities| {
                for kind in [TypeKind::Float32, TypeKind::Float64, TypeKind::Decimal] {
                    capabilities.types.remove(&kind);
                }
            }),
        }
    }

    /// The reference destination whose stores this place keeps.
    fn target(self) -> Target {
        match self {
            Self::Reference(target) => target,
            Self::Textual => Target::Memory,
        }
    }
}

/// A batch of `ids` and a column `c{index}` for each of `columns`.
fn rows(ids: &[i64], columns: &[(usize, ArrayRef)]) -> RecordBatch {
    let mut fields = vec![Field::new("id", DataType::Int64, false)];
    let mut arrays: Vec<ArrayRef> = vec![Arc::new(Int64Array::from(ids.to_vec()))];
    for (index, column) in columns {
        fields.push(Field::new(
            format!("c{index}"),
            column.data_type().clone(),
            true,
        ));
        arrays.push(Arc::clone(column));
    }
    RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).expect("a batch")
}

/// Loads `rows` into `store` at `place`, which must take them.
async fn load(place: Place, store: &str, rows: RecordBatch) {
    let source = batches(store, vec![BatchStream::new("events", vec![rows])]).await;
    let outcome = engine(commit_every(10))
        .run(
            pipeline(store, [stream("events")]),
            source,
            place.destination(store).await,
        )
        .await;
    assert_eq!(
        outcome.report.status,
        RunStatus::Succeeded,
        "{place:?} {store}: {:?}",
        outcome.error
    );
}

#[tokio::test(start_paused = true)]
async fn every_value_reads_back_alike_after_its_column_widens_in_every_destination() {
    let types = types();
    // Each type's columns, each in a round of its own, widen to every type it joins to.
    let joins: Vec<Vec<LogicalType>> = types
        .iter()
        .map(|from| {
            let mut joins: Vec<LogicalType> = types
                .iter()
                .map(|other| from.join(other))
                .filter(|to| to != from && *to != LogicalType::Json)
                .collect();
            joins.dedup();
            joins.sort_by_key(|to| format!("{to:?}"));
            joins.dedup();
            joins
        })
        .collect();
    let rounds = joins.iter().map(Vec::len).max().unwrap_or(0);
    assert!(rounds > 10, "{rounds} rounds");
    let places = Target::IN_PROCESS.map(Place::Reference);
    for place in places.into_iter().chain([Place::Textual]) {
        for round in 0..rounds {
            widen(place, round, &types, &joins).await;
        }
    }
}

/// Widens, at `place`, each column of `types` that joins more than `round` other types to its
/// join at `round` of `joins`, and checks that every value it held reads back as it did, that
/// the type state records for it is the join wherever it widened in place, and that the value
/// that widened it reads back as it was written.
async fn widen(place: Place, round: usize, types: &[LogicalType], joins: &[Vec<LogicalType>]) {
    let store = match place {
        Place::Reference(_) => format!("widened_{round}"),
        Place::Textual => format!("widened_textual_{round}"),
    };
    let widening: Vec<usize> = (0..types.len())
        .filter(|index| joins[*index].len() > round)
        .collect();
    let ids: Vec<i64> = (0..ROWS)
        .map(|row| i64::try_from(row).expect("few"))
        .collect();
    let narrow: Vec<(usize, ArrayRef)> = widening
        .iter()
        .map(|index| (*index, values(&types[*index])))
        .collect();
    load(place, &store, rows(&ids, &narrow)).await;
    let destination = place.destination(&store).await;
    let before = held(
        place.target(),
        &store,
        &recorded(destination.as_ref(), &store).await,
    );
    let wide: Vec<(usize, ArrayRef)> = widening
        .iter()
        .map(|index| (*index, values(&joins[*index][round]).slice(1, 1)))
        .collect();
    load(place, &store, rows(&[1_000], &wide)).await;
    let widened = recorded(destination.as_ref(), &store).await;
    let after = held(place.target(), &store, &widened);
    for (cell, value) in &before {
        assert_eq!(after.get(cell), Some(value), "{place:?} {cell:?}");
    }
    for index in widening {
        let (from, to) = (&types[index], &joins[index][round]);
        let column = format!("c{index}");
        let variants = format!("{column}__");
        let in_place = !widened.keys().any(|name| name.starts_with(&variants));
        let kept = if in_place { to } else { from };
        assert_eq!(
            &widened[&column], kept,
            "{place:?} {column}: {from:?} to {to:?}"
        );
        widened_value(place, (index, from, to), &widened, &after);
    }
}

/// Checks that the value that widened column `c{index}` from `from` to `to` lands in one column of
/// those `widened` records for it, and, where that is no variant of JSON, reads back as written.
fn widened_value(
    place: Place,
    (index, from, to): (usize, &LogicalType, &LogicalType),
    widened: &BTreeMap<String, LogicalType>,
    after: &BTreeMap<(String, i64), Canon>,
) {
    let column = format!("c{index}");
    let variants = format!("{column}__");
    let written = values(to).slice(1, 1);
    let expected = decode::cell(written.as_ref(), 0, to, to, to);
    let holding = |name: &String| {
        (*name == column || name.starts_with(&variants))
            && after.get(&(name.clone(), 1_000)) != Some(&Canon::Null)
    };
    let landed: Vec<(&String, &LogicalType)> =
        widened.iter().filter(|(name, _)| holding(name)).collect();
    let [(name, logical)] = landed.as_slice() else {
        panic!("{place:?} {column}: {from:?} to {to:?} lands in {landed:?}");
    };
    if **logical != LogicalType::Json {
        assert_eq!(
            after.get(&((*name).clone(), 1_000)),
            Some(&expected),
            "{place:?} {name}: {from:?} to {to:?}"
        );
    }
}
