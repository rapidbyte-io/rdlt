//! What the reference model says each of a stream's tables holds: every kept row's values by
//! column path, normalized into child tables at any depth where the stream normalizes.

mod discards;
pub(super) mod levels;
mod sent;
#[cfg(test)]
mod tests;

use std::collections::{BTreeMap, BTreeSet};

use rdlt_connector::LogicalType;
use rdlt_engine::SchemaPolicy;
use rdlt_testkit::drawn::Scalar;
use rdlt_testkit::drawn::json::text;
use rdlt_testkit::lattice;
use serde_json::Value;

use super::arrivals::{Arrival, all, alone, arrival, fixed, splits, widest};
use crate::workload::{CONSTANT_COLUMN, Drift, Relaxed, Row, SimStream, TWICE_COLUMN};
use discards::landing;
pub(super) use discards::{Chance, Discards, discards, dropped, pruned};
pub(super) use sent::Sent;

/// Where a value must sit among its column's own and variant columns.
#[derive(Clone, Debug, PartialEq)]
pub(super) enum Placement {
    /// In the column's own column, of this type when written.
    Own(LogicalType),
    /// In one of its variant columns.
    Variant,
    /// In any one of them.
    Any,
}

/// One row a table must hold: its identity and each non-null value by column path.
#[derive(Clone, Debug)]
pub(super) struct Expected {
    /// Its root row's id and value, and the array positions leading to it from there.
    pub(super) ident: String,
    /// Its values, by column path, the path's segments joined by dots.
    pub(super) columns: BTreeMap<String, Sent>,
    /// Where each value whose place the model knows must sit, by column path.
    pub(super) placed: BTreeMap<String, Placement>,
    /// The paths of values its policy may have discarded, which the table may lack.
    pub(super) optional: BTreeSet<String>,
}

/// Each table's rows, by the table's path.
pub(super) type Tables = BTreeMap<Vec<String>, Vec<Expected>>;

/// The tables of `stream` holding `rows`, the rows its policies keep, each as often as its table
/// holds it, of `delivered`, every row delivered so far.
pub(super) fn tables(stream: &SimStream, rows: &[Row], delivered: &[Row]) -> Tables {
    let mut tables = Tables::new();
    tables.insert(vec![stream.name.clone()], Vec::new());
    let max_depth = stream.max_depth();
    let owned: Vec<Option<LogicalType>> = (0..stream.drift.len())
        .map(|column| owned(stream, delivered, column))
        .collect();
    for row in rows {
        let mut pending = Pending::default();
        base(stream, row, &mut pending);
        let placed = drifted(stream, row, &owned, &mut pending);
        pending.emit(
            std::slice::from_ref(&stream.name),
            &ident(row),
            max_depth.unwrap_or(0),
            placed,
            &mut tables,
        );
    }
    tables
}

/// Records the values of `row`'s base columns in `pending`: its position, under the name its
/// transforms give it, value and key, the constant column they add, as they mask it, and the
/// offset doubled.
fn base(stream: &SimStream, row: &Row, pending: &mut Pending) {
    let int = |value: i64| Sent::Typed(Scalar::Int(value), LogicalType::Int64);
    let utf8 = |value: &str| Sent::Typed(Scalar::Utf8(value.to_owned()), LogicalType::Utf8);
    pending.column(&["id".into()], int(row.id));
    pending.column(&["partition".into()], int(row.partition));
    pending.column(&[stream.reshaping.offset().into()], int(row.offset));
    pending.column(&["value".into()], int(row.value));
    if stream.reshaping.constant {
        let constant = utf8(&stream.reshaping.landed_constant());
        pending.column(&[CONSTANT_COLUMN.into()], constant);
    }
    if stream.reshaping.doubled {
        pending.column(&[TWICE_COLUMN.into()], int(row.offset * 2));
    }
    if row.key.is_some() {
        let partition = usize::try_from(row.partition).unwrap_or(0);
        let logical = stream.key_type(partition, row.delivered);
        let key = Sent::Typed(row.key_value(logical), logical.clone());
        pending.column(&["key".into()], key);
    }
    if let Some(tag) = &row.tag {
        pending.column(&["tag".into()], utf8(tag));
    }
    if stream.fat > 0 && crate::fat::carried(row) && stream.lands(crate::fat::COLUMN) {
        let wide = Sent::Json(crate::fat::expected(row, stream.fat));
        pending.column(&[crate::fat::COLUMN.into()], wide);
    }
}

/// Records the values of `row`'s drift columns that land and its policies keep in `pending`;
/// returns where each value of a column whose own column's type is `owned` must sit.
fn drifted(
    stream: &SimStream,
    row: &Row,
    owned: &[Option<LogicalType>],
    pending: &mut Pending,
) -> BTreeMap<String, Placement> {
    let mut placed = BTreeMap::new();
    for (column, drift) in landing(stream) {
        let Some(extra) = &row.extras[column] else {
            continue;
        };
        if policy(stream, column) == SchemaPolicy::DiscardValue {
            match changed(stream, row, column) {
                Chance::Surely => continue,
                Chance::Perhaps => {
                    pending.optional.insert(drift.name.clone());
                }
                Chance::Never => {}
            }
        }
        let node = node(stream, drift_type(row, drift), extra);
        let path = vec![drift.name.clone()];
        match stream.max_depth() {
            Some(max_depth) if !stream.whole(column) => pending.place(path, node, 1, max_depth),
            _ => pending.whole(&path, node),
        }
        if let Some(own) = &owned[column] {
            let (arrival, widest) = (arrival(stream, row, column), widest(stream, row, column));
            let fits = |arrival: &Option<Arrival>| arrival.as_ref().and_then(|a| a.fits(own));
            // A column arriving as JSON text sends each value its own column holds alone there.
            let alone = || alone(stream, row, column, own);
            let placement = match (fits(&arrival), fits(&widest)) {
                _ if splits(arrival.as_ref(), own) => match alone() {
                    Some(true) => Placement::Own(own.clone()),
                    Some(false) => Placement::Variant,
                    None => Placement::Any,
                },
                (Some(false), _) if splits(widest.as_ref(), own) && alone() != Some(false) => {
                    Placement::Any
                }
                (Some(false), _) => Placement::Variant,
                (Some(true), Some(true)) => Placement::Own(own.clone()),
                _ => Placement::Any,
            };
            placed.insert(drift.name.clone(), placement);
        }
    }
    placed
}

/// The identity of `row`'s row in its stream's table: its id and value.
pub(super) fn ident(row: &Row) -> String {
    format!("{}:{}", row.id, row.value)
}

/// The policy drift column `column` of `stream` resolves to; how it discards does not depend on
/// what an operator relaxes.
fn policy(stream: &SimStream, column: usize) -> SchemaPolicy {
    stream.resolved(Some(column), Relaxed::default()).policy
}

/// Whether drift column `column`'s batch holding `row` is a change its policy discards: a column
/// its table lacks, of a type, or one the column's fixed type does not hold.
///
/// A value whose own push the fixed type holds is changed only perhaps where it may be shredded
/// together with a push the type does not hold.
fn changed(stream: &SimStream, row: &Row, column: usize) -> Chance {
    if !matches!(
        policy(stream, column),
        SchemaPolicy::DiscardRow | SchemaPolicy::DiscardValue
    ) {
        return Chance::Never;
    }
    let Some(arrival) = arrival(stream, row, column) else {
        return Chance::Never;
    };
    let Some(fixed) = fixed(stream, column) else {
        return if arrival.is_null() {
            Chance::Never
        } else {
            Chance::Surely
        };
    };
    let unfit =
        |arrival: Option<&Arrival>| arrival.and_then(|arrival| arrival.fits(&fixed)) == Some(false);
    // A column arriving as JSON text changes only with the values its own column does not hold
    // alone.
    let alone = alone(stream, row, column, &fixed);
    let widest = widest(stream, row, column);
    if splits(Some(&arrival), &fixed) {
        match alone {
            Some(false) => Chance::Surely,
            Some(true) => Chance::Never,
            None => Chance::Perhaps,
        }
    } else if unfit(Some(&arrival)) {
        if splits(widest.as_ref(), &fixed) && alone != Some(false) {
            Chance::Perhaps
        } else {
            Chance::Surely
        }
    } else if unfit(widest.as_ref()) {
        Chance::Perhaps
    } else {
        Chance::Never
    }
}

/// The type drift column `column`'s own column has whenever it takes a value, if the model knows
/// it.
///
/// A hinted type never changes; a declared one changes only for a value it does not hold, which a
/// column that discards never takes; an undeclared column that evolves takes the type of the first
/// batch holding it and keeps it while every batch, and every push shredded with one, arrives as
/// that type, its struct fields in any order. Values nested in a stream that normalizes have none.
fn owned(stream: &SimStream, delivered: &[Row], column: usize) -> Option<LogicalType> {
    if stream.normalized() && !stream.whole(column) {
        return None;
    }
    let drift = &stream.drift[column];
    if let Some(hint) = &drift.hint {
        return Some(hint.clone());
    }
    let arrivals = all(stream, delivered, column);
    let arrivals: Vec<&Arrival> = arrivals
        .iter()
        .filter(|arrival| !arrival.is_null())
        .collect();
    match (&drift.declared, policy(stream, column)) {
        (Some(declared), SchemaPolicy::DiscardRow | SchemaPolicy::DiscardValue) => {
            Some(declared.clone())
        }
        (Some(declared), _) => arrivals
            .iter()
            .all(|arrival| arrival.fits(declared) == Some(true))
            .then(|| declared.clone()),
        (None, SchemaPolicy::DiscardRow | SchemaPolicy::DiscardValue) => None,
        // Integers, exact or not, are one type to the column they create.
        (None, _) => {
            let types: Option<Vec<LogicalType>> =
                arrivals.iter().map(|arrival| arrival.logical()).collect();
            let mut distinct: Vec<LogicalType> = Vec::new();
            for logical in types? {
                let logical = lattice::as_modeled(&logical);
                if !distinct.contains(&logical) {
                    distinct.push(logical);
                }
            }
            match distinct.as_slice() {
                [only] => Some(only.clone()),
                _ => None,
            }
        }
    }
}

/// The rows `node`, the value of column `name`, adds to child tables, normalized to `max_depth`.
fn child_rows(name: &str, node: Node, max_depth: u8) -> u64 {
    let mut pending = Pending::default();
    pending.place(vec![name.to_owned()], node, 1, max_depth);
    let mut tables = Tables::new();
    pending.emit(
        &[String::new()],
        "",
        max_depth,
        BTreeMap::new(),
        &mut tables,
    );
    tables
        .iter()
        .filter(|(path, _)| path.len() > 1)
        .map(|(_, rows)| rows.len() as u64)
        .sum()
}

/// The values `nodes`, drift columns' by name, count as: each non-null one, or, normalized to
/// `max_depth`, each value column and array item it normalizes into.
fn counted(nodes: Vec<(String, Node)>, max_depth: Option<u8>) -> u64 {
    let nodes = nodes
        .into_iter()
        .filter(|(_, node)| !matches!(node.kind(), Kind::Null));
    let Some(max_depth) = max_depth else {
        return nodes.count() as u64;
    };
    let mut pending = Pending {
        counting: true,
        ..Pending::default()
    };
    for (name, node) in nodes {
        pending.place(vec![name], node, 1, max_depth);
    }
    let items: usize = pending.arrays.iter().map(|(_, items, _)| items.len()).sum();
    (pending.columns.len() + items) as u64
}

/// The type of `drift`'s values in `row`'s batch.
fn drift_type<'a>(row: &Row, drift: &'a Drift) -> &'a LogicalType {
    let partition = usize::try_from(row.partition).unwrap_or(0);
    &drift.shapes[partition][row.delivered]
        .as_ref()
        .expect("a row holding a drift value has its column")
        .logical
}

/// `value` of `logical` as the stream sent it.
fn node(stream: &SimStream, logical: &LogicalType, value: &Scalar) -> Node {
    if stream.json {
        Node::Json(value.clone(), logical.clone())
    } else {
        Node::Typed(value.clone(), logical.clone())
    }
}

/// A value while it normalizes: typed, from Arrow, or pushed as JSON, whose leaves the engine
/// reads as their JSON text says.
#[derive(Clone, Debug)]
enum Node {
    Typed(Scalar, LogicalType),
    Json(Scalar, LogicalType),
}

/// What a node is to normalizing.
enum Kind {
    Null,
    Object(Vec<(String, Node)>),
    Array(Vec<Node>),
    Leaf,
}

impl Node {
    fn kind(&self) -> Kind {
        match self {
            Self::Typed(Scalar::Null, _) | Self::Json(Scalar::Null, _) => Kind::Null,
            Self::Typed(Scalar::Struct(fields), LogicalType::Struct(types)) => Kind::Object(
                fields
                    .iter()
                    .filter_map(|(name, inner)| {
                        let field = types.iter().find(|field| field.name() == name)?;
                        let inner = Self::Typed(inner.clone(), field.logical_type().clone());
                        Some((name.clone(), inner))
                    })
                    .collect(),
            ),
            Self::Typed(Scalar::List(items), LogicalType::List(item)) => Kind::Array(
                items
                    .iter()
                    .map(|inner| Self::Typed(inner.clone(), item.logical_type().clone()))
                    .collect(),
            ),
            Self::Json(Scalar::Struct(fields), logical) => Kind::Object(
                fields
                    .iter()
                    .map(|(name, inner)| {
                        let inner_type = match logical {
                            LogicalType::Struct(types) => types
                                .iter()
                                .find(|field| field.name() == name)
                                .map_or(LogicalType::Json, |field| field.logical_type().clone()),
                            _ => LogicalType::Json,
                        };
                        (name.clone(), Self::Json(inner.clone(), inner_type))
                    })
                    .collect(),
            ),
            Self::Json(Scalar::List(items), logical) => {
                let item = match logical {
                    LogicalType::List(item) => item.logical_type().clone(),
                    _ => LogicalType::Json,
                };
                Kind::Array(
                    items
                        .iter()
                        .map(|inner| Self::Json(inner.clone(), item.clone()))
                        .collect(),
                )
            }
            _ => Kind::Leaf,
        }
    }

    fn sent(self) -> Sent {
        match self {
            Self::Typed(value, logical) => Sent::Typed(value, logical),
            Self::Json(value, logical) => Sent::Json(text(&value, &logical)),
        }
    }
}

/// One row's columns and arrays while it normalizes, as the engine's reference normalizer places
/// them.
#[derive(Default)]
struct Pending {
    columns: BTreeMap<String, Sent>,
    arrays: Vec<(Vec<String>, Vec<Node>, u8)>,
    /// The paths of values its policy may have discarded.
    optional: BTreeSet<String>,
    /// Whether the row's values are being counted, rather than stored: JSON's `null` counts.
    counting: bool,
}

impl Pending {
    /// Records `sent` at `path`, unless it is JSON's `null`: a value its batch holds, and its
    /// policy counts, but which means no value once stored.
    fn column(&mut self, path: &[String], sent: Sent) {
        if self.counting || !matches!(sent, Sent::Typed(Scalar::Json(Value::Null), _)) {
            self.columns.insert(path.join("."), sent);
        }
    }

    /// Stores `node` whole at `path`, as a stream that does not normalize does.
    fn whole(&mut self, path: &[String], node: Node) {
        if !matches!(node.kind(), Kind::Null) {
            self.column(path, node.sent());
        }
    }

    fn place(&mut self, path: Vec<String>, node: Node, depth: u8, max_depth: u8) {
        if depth > max_depth {
            return self.whole(&path, node);
        }
        match node.kind() {
            Kind::Null => {}
            Kind::Object(fields) => {
                for (name, field) in fields {
                    let mut field_path = path.clone();
                    field_path.push(name);
                    self.place(field_path, field, depth + 1, max_depth);
                }
            }
            Kind::Array(items) => self.arrays.push((path, items, depth)),
            Kind::Leaf => self.column(&path, node.sent()),
        }
    }

    /// Adds this row, of the table at `table`, with its values `placed`, then the rows of its
    /// arrays' child tables.
    fn emit(
        self,
        table: &[String],
        ident: &str,
        max_depth: u8,
        placed: BTreeMap<String, Placement>,
        tables: &mut Tables,
    ) {
        tables.entry(table.to_vec()).or_default().push(Expected {
            ident: ident.to_owned(),
            columns: self.columns,
            placed,
            optional: self.optional,
        });
        for (path, items, depth) in self.arrays {
            let child_table = [table, &[levels::level(&path)]].concat();
            for (position, item) in items.into_iter().enumerate() {
                let child = format!("{ident}/{}[{position}]", child_table.join("."));
                let mut row = Self::default();
                let item_depth = depth + 1;
                match item.kind() {
                    Kind::Object(fields) if item_depth <= max_depth => {
                        for (name, field) in fields {
                            row.place(vec![name], field, item_depth + 1, max_depth);
                        }
                    }
                    Kind::Array(inner) if item_depth <= max_depth => {
                        row.arrays
                            .push((vec!["value".to_owned()], inner, item_depth));
                    }
                    _ => row.whole(&["value".to_owned()], item),
                }
                row.emit(&child_table, &child, max_depth, BTreeMap::new(), tables);
            }
        }
    }
}
