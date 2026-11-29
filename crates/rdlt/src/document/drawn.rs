//! Drawn documents, for the round trip: every key a document takes but code transforms and SQL,
//! whose engine transforms compare by identity, and masks by key, which need a store; each one a
//! pipeline the engine runs, so each lowers to its plan.
//!
//! Names are drawn apart by what they name: a stream's by its place, a column it leaves out,
//! one it hints, and each one a transform names by its step and its place there.

use std::time::Duration;

use proptest::collection::{btree_map, vec};
use proptest::option;
use proptest::prelude::*;
use rdlt_connector::ColumnPath;

use crate::{
    Column, Commit, Connector, Document, Hint, Literal, MaskStep, MaskWith, Nested, OnUnsupported,
    Resources, Retry, SchemaPolicy, SchemaRules, Side, Stream, TransformStep, Until, WriteMode,
};

fn name() -> impl Strategy<Value = String> {
    "[a-z][a-z0-9_]{0,8}"
}

/// A name of a mask's column: a dot in it at times, never at its ends or beside another.
fn segment() -> impl Strategy<Value = String> {
    "[a-z][a-z0-9_]{0,3}(\\.[a-z][a-z0-9_]{0,3})?"
}

fn policy() -> impl Strategy<Value = SchemaPolicy> {
    prop_oneof![
        Just(SchemaPolicy::Evolve),
        Just(SchemaPolicy::Freeze),
        Just(SchemaPolicy::DiscardRow),
        Just(SchemaPolicy::DiscardValue),
    ]
}

fn nested() -> impl Strategy<Value = Nested> {
    prop_oneof![
        Just(Nested::Native),
        Just(Nested::Json),
        (1_u8..=8).prop_map(|max_depth| Nested::Normalize { max_depth }),
    ]
}

fn rules() -> impl Strategy<Value = SchemaRules> {
    let unsupported = prop_oneof![
        Just(OnUnsupported::VariantColumn),
        Just(OnUnsupported::Refuse)
    ];
    (option::of(policy()), option::of(unsupported)).prop_map(|(policy, unsupported)| {
        let rules = SchemaRules::new();
        let rules = match policy {
            Some(policy) => rules.policy(policy),
            None => rules,
        };
        match unsupported {
            Some(unsupported) => rules.on_unsupported(unsupported),
            None => rules,
        }
    })
}

/// A step as drawn, before the names it gives are told apart.
#[derive(Clone, Debug)]
enum Drawn {
    /// Each column renamed, by a name of its own.
    Rename(Vec<String>),
    /// Each column masked: a top-level name, or a path through structs.
    Mask(Vec<Vec<String>>),
    /// Each constant's value.
    Constant(Vec<i32>),
}

impl Drawn {
    /// The step, the `at`th of its stream: every name it gives is its own, and every column it
    /// masks lies within no other it masks.
    fn step(self, at: usize) -> TransformStep {
        match self {
            Self::Rename(names) => TransformStep::rename(
                names
                    .into_iter()
                    .enumerate()
                    .map(|(k, name)| (format!("f{at}_{k}_{name}"), format!("t{at}_{k}"))),
            ),
            Self::Mask(paths) => {
                let paths = paths.into_iter().enumerate().map(|(k, mut path)| {
                    path[0] = format!("m{at}_{k}_{}", path[0]);
                    ColumnPath::new(path).expect("a path of a name at least")
                });
                TransformStep::Mask(MaskStep::new(paths, MaskWith::Null))
            }
            Self::Constant(values) => TransformStep::constant(
                values
                    .into_iter()
                    .enumerate()
                    .map(|(k, value)| (format!("c{at}_{k}"), Literal::Integer(i64::from(value)))),
            ),
        }
    }
}

fn steps() -> impl Strategy<Value = Vec<TransformStep>> {
    let drawn = prop_oneof![
        vec(name(), 1..3).prop_map(Drawn::Rename),
        vec(vec(segment(), 1..3), 1..3).prop_map(Drawn::Mask),
        vec(any::<i32>(), 1..3).prop_map(Drawn::Constant),
    ];
    vec(drawn, 0..3).prop_map(|drawn| {
        let steps = drawn.into_iter().enumerate();
        steps.map(|(at, drawn)| drawn.step(at)).collect()
    })
}

/// Each of `names` after `prefix`.
fn prefixed(prefix: &str, names: Vec<String>) -> Vec<String> {
    names
        .into_iter()
        .map(|name| format!("{prefix}{name}"))
        .collect()
}

/// The columns a stream leaves out, or those alone it keeps: one or the other.
fn selection() -> impl Strategy<Value = (Vec<String>, Option<Vec<String>>)> {
    prop_oneof![
        vec(name(), 0..3).prop_map(|names| (prefixed("x_", names), None)),
        vec(name(), 1..3).prop_map(|names| (Vec::new(), Some(prefixed("i_", names)))),
    ]
}

fn stream() -> impl Strategy<Value = Stream> {
    (
        name(),
        option::of(rules()),
        option::of(nested()),
        btree_map(name(), option::of(policy()), 0..3),
        selection(),
        steps(),
    )
        .prop_map(
            |(name, rules, nested, columns, (exclude, included), steps)| {
                let mut stream = Stream::new(name).exclude(exclude);
                stream.included = included;
                if let Some(rules) = rules {
                    stream = stream.schema(rules);
                }
                if let Some(nested) = nested {
                    stream = stream.nested(nested);
                }
                for (column, policy) in columns {
                    let entry = Column::new().hint(Hint::Int64);
                    stream = stream.column(
                        format!("h_{column}"),
                        match policy {
                            Some(policy) => entry.policy(policy),
                            None => entry,
                        },
                    );
                }
                steps.into_iter().fold(stream, Stream::transform)
            },
        )
}

/// A drawn document of the reference memory connectors.
pub(crate) fn documents() -> impl Strategy<Value = Document> {
    (
        vec(stream(), 1..4),
        option::of(rules()),
        option::of(prop_oneof![
            Just(WriteMode::Append),
            Just(WriteMode::Replace)
        ]),
        option::of((1_u64..=3_600).prop_map(|secs| Commit::new().every(Duration::from_secs(secs)))),
        option::of((64_u64..=1_024).prop_map(|mib| Resources::new().memory(mib << 20).writers(4))),
        option::of((1_u32..=9).prop_map(|attempts| Retry::new().max_attempts(attempts))),
        prop_oneof![
            Just(Until::Exhausted),
            Just(Until::Forever),
            (1_u64..=600).prop_map(|secs| Until::For(Duration::from_secs(secs))),
        ],
    )
        .prop_map(|(streams, rules, write, commit, resources, retry, until)| {
            let memory = || Side::new(Connector::new("io.rapidbyte.memory"));
            let mut document = Document::new("drawn", memory(), memory());
            document.streams = streams;
            for (at, stream) in document.streams.iter_mut().enumerate() {
                stream.name = format!("s{at}_{}", stream.name);
            }
            if let Some(rules) = rules {
                document.defaults = document.defaults.schema(rules);
            }
            if let Some(write) = write {
                document.defaults = document.defaults.write(write);
            }
            document.commit = commit;
            document.resources = resources.unwrap_or_default();
            document.retry = retry;
            document.until = until;
            document
        })
}
