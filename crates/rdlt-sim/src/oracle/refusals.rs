//! The refusals a phase's runs may meet, and whether every run meets one: each column's own column
//! followed through every order the phase's batches may arrive in, as schema resolution changes it,
//! and the refusals of a stream's reads.

mod failures;
mod keys;
mod reads;
#[cfg(test)]
mod tests;

use std::collections::{BTreeMap, BTreeSet};

use rdlt_connector::{Capabilities, LogicalType, PartitionId, StreamName};
use rdlt_engine::{Code, Nested, OnUnsupported, SchemaPolicy, codes};
use rdlt_testkit::canon::storage;
use rdlt_testkit::lattice;

use super::arrivals::{Arrival, arrival, widest};
use super::expected;
use crate::destination::committed_next;
use crate::reached::Reach;
use crate::workload::{Relaxed, Row, SimStream};
use crate::world::World;
pub(super) use failures::{
    Disrupted, Failure, refused, relax, unexplained, unfaulted, unsealed, violation,
};
use keys::key_outcome;

/// The refusals a phase's runs may meet.
#[derive(Debug, Default, PartialEq, Eq)]
pub(super) struct Prediction {
    /// Each refusal some run may meet: its stream and code.
    pub(super) may: BTreeSet<(String, Code)>,
    /// The streams every run of which meets one, so no run loading them succeeds.
    pub(super) must: BTreeSet<String>,
}

/// What `phase`'s runs of `world`'s workload may meet, each stream's settings as `relaxed`
/// leaves them; where the runs are `exact`, plain runs without faults that read every partition
/// to its end once, each from where its last commit left it, what their reads meet.
pub(super) fn predict(world: &World, relaxed: &[Relaxed], phase: usize, exact: bool) -> Prediction {
    let capabilities = world.capabilities();
    let mut prediction = Prediction::default();
    for (stream, relaxed) in world.workload.streams.iter().zip(relaxed) {
        // A column the allow-list leaves out never reaches schema resolution.
        let columns = (0..stream.drift.len())
            .filter(|column| stream.lands(&stream.drift[*column].name))
            .map(|column| Column::new(stream, column, *relaxed, &capabilities).outcome(phase));
        let key = (stream.keys > 0).then(|| key_outcome(stream, *relaxed, &capabilities, phase));
        let starts = exact.then(|| starts(world, stream));
        match reads::refusal(stream, *relaxed, phase, starts.as_deref()) {
            Some(refusal) => {
                prediction.may.insert((stream.name.clone(), refusal.code));
                if refusal.must {
                    prediction.must.insert(stream.name.clone());
                }
            }
            None if starts
                .as_deref()
                .is_some_and(|starts| reads::held(stream, *relaxed, phase, starts)) =>
            {
                world.reach(Reach::Exact);
            }
            None => {}
        }
        // A read taken on part way pushes the rows after the positions it took on alone, so which
        // columns arrive is not the model's to say.
        let taken_on = relaxed
            .incremental
            .is_some_and(|incremental| incremental.switch.phase == phase);
        let pruning = prunes(stream, phase);
        for outcome in columns.chain(key) {
            if let Some(code) = outcome.code {
                prediction.may.insert((stream.name.clone(), code));
                if outcome.must && !pruning && !taken_on {
                    prediction.must.insert(stream.name.clone());
                }
            }
        }
    }
    prediction
}

/// Where each partition of `stream` in `world` resumes: from its last commit, or its beginning.
fn starts(world: &World, stream: &SimStream) -> Vec<usize> {
    let name = StreamName::new(&stream.name).expect("valid stream name");
    (0..stream.partitions.len())
        .map(|partition| {
            let id = PartitionId::parse(format!("p{partition}")).expect("valid partition id");
            let next = committed_next(world, &name, &id).unwrap_or(0);
            usize::try_from(next).unwrap_or(usize::MAX)
        })
        .collect()
}

/// Whether rows of `stream` go before their batch's schema is resolved, in `phase` or before: in a
/// stream that normalizes, rows holding items of a new array whose column drops rows go, and a
/// unit left with none of the stream's rows resolves none of its columns; which columns arrive
/// then depends on how the engine groups batches, so the stream's refusals are only ever
/// possible.
fn prunes(stream: &SimStream, phase: usize) -> bool {
    (0..=phase).any(|at| {
        (0..stream.partitions.len())
            .any(|partition| kept(stream, partition, at).any(|row| expected::pruned(stream, row)))
    })
}

/// The rows of `partition` read in `phase` that `stream`'s filter keeps: only their batches'
/// columns reach schema resolution, as a batch the filter empties goes before it.
fn kept(stream: &SimStream, partition: usize, phase: usize) -> impl Iterator<Item = &Row> {
    let rows = stream.read(partition, phase).iter();
    rows.filter(|row| stream.reshaping.keeps(row))
}

/// What one column's batches in a phase may meet.
#[derive(Debug, Default, PartialEq, Eq)]
struct Outcome {
    /// The code of a refusal they may meet.
    code: Option<Code>,
    /// Whether they surely meet it.
    must: bool,
}

impl Outcome {
    fn may(code: Code) -> Self {
        Self {
            code: Some(code),
            must: false,
        }
    }

    fn must(code: Code) -> Self {
        Self {
            code: Some(code),
            must: true,
        }
    }
}

/// One drift column, with what decides how schema resolution treats it.
struct Column<'a> {
    stream: &'a SimStream,
    index: usize,
    rules: Rules<'a>,
}

/// What decides how schema resolution treats a column's batches.
#[derive(Clone, Debug)]
struct Rules<'a> {
    policy: SchemaPolicy,
    /// Whether a change needing a variant column is refused.
    refuses: bool,
    nested: Nested,
    hint: Option<LogicalType>,
    capabilities: &'a Capabilities,
}

/// What one batch column does to its own column, of state `S`.
#[derive(Debug, PartialEq)]
enum Step<S> {
    /// It fits, or widens the column to this state, or goes to a variant.
    To(S),
    /// It is refused.
    Refused,
    /// The model cannot say.
    Unknown,
}

impl<'a> Column<'a> {
    fn new(
        stream: &'a SimStream,
        index: usize,
        relaxed: Relaxed,
        capabilities: &'a Capabilities,
    ) -> Self {
        let resolved = stream.resolved(Some(index), relaxed);
        let rules = Rules {
            policy: resolved.policy,
            refuses: resolved.on_unsupported == OnUnsupported::Refuse
                || !capabilities.schema_changes.add_column,
            nested: resolved.nested,
            hint: stream.drift[index].hint.clone(),
            capabilities,
        };
        Self {
            stream,
            index,
            rules,
        }
    }

    /// What the column's batches in `phase` may meet.
    fn outcome(&self, phase: usize) -> Outcome {
        let drift = &self.stream.drift[self.index];
        let rules = &self.rules;
        if !rules.strict() {
            return Outcome::default();
        }
        // The declared schema is resolved as each run plans, before anything is read.
        if let (Some(declared), Some(hint)) = (&drift.declared, &drift.hint)
            && Arrival::declared(declared).fits(hint) == Some(false)
        {
            return Outcome::must(rules.code());
        }
        if self.stream.normalized() && !self.stream.whole(self.index) && !self.scalar(phase) {
            let arrives = !self.arrivals(phase).is_empty();
            return if arrives {
                Outcome::may(rules.code())
            } else {
                Outcome::default()
            };
        }
        let initial = drift
            .declared
            .as_ref()
            .map(|declared| lattice::as_modeled(drift.hint.as_ref().unwrap_or(declared)));
        let arrivals: Vec<Vec<Arrival>> = (0..=phase).map(|at| self.arrivals(at)).collect();
        let outcome = outcome(initial, &arrivals, rules.code(), |current, arrival| {
            rules.step(current, arrival)
        });
        // Which pushes the engine shreds together decides a column whose pushes differ in type.
        if outcome.must && self.gathered(phase) {
            return Outcome::may(rules.code());
        }
        outcome
    }

    /// Whether some push of the column by `phase` may be shredded with another of another type.
    fn gathered(&self, phase: usize) -> bool {
        (0..=phase).any(|at| {
            (0..self.stream.partitions.len()).any(|partition| {
                kept(self.stream, partition, at).any(|row| {
                    arrival(self.stream, row, self.index) != widest(self.stream, row, self.index)
                })
            })
        })
    }

    /// Whether the column's values by `phase`, and its declared type, are all scalars, which a
    /// stream that normalizes keeps in one column of its own table, as other streams do.
    fn scalar(&self, phase: usize) -> bool {
        let scalar = |logical: &LogicalType| {
            !matches!(
                logical,
                LogicalType::Struct(_) | LogicalType::List(_) | LogicalType::Json
            )
        };
        let declared = self.stream.drift[self.index].declared.as_ref();
        declared.is_none_or(scalar)
            && (0..=phase)
                .flat_map(|at| self.arrivals(at))
                .all(|arrival| arrival.logical().is_some_and(|logical| scalar(&logical)))
    }

    /// The distinct types the column arrives as in `phase`, other than nulls: its pushes', and
    /// the widest the engine may shred them into.
    fn arrivals(&self, phase: usize) -> Vec<Arrival> {
        let mut arrivals = Vec::new();
        for partition in 0..self.stream.partitions.len() {
            for row in kept(self.stream, partition, phase) {
                let pushes = [
                    arrival(self.stream, row, self.index),
                    widest(self.stream, row, self.index),
                ];
                for arrival in pushes.into_iter().flatten() {
                    if !arrival.is_null() && !arrivals.contains(&arrival) {
                        arrivals.push(arrival);
                    }
                }
            }
        }
        arrivals
    }
}

impl Rules<'_> {
    /// Whether a column's changes may be refused: its schema is frozen, or it evolves but may
    /// not take a variant column.
    fn strict(&self) -> bool {
        self.policy == SchemaPolicy::Freeze || (self.policy == SchemaPolicy::Evolve && self.refuses)
    }

    /// The code a column's changes are refused with.
    fn code(&self) -> Code {
        if self.policy == SchemaPolicy::Freeze {
            codes::SCHEMA_FROZEN
        } else {
            codes::SCHEMA_CHANGE_UNSUPPORTED
        }
    }

    /// What a batch column arriving as `arrival` does to an own column of `current`, or to none
    /// yet: the steps schema resolution takes.
    fn step(&self, current: Option<&LogicalType>, arrival: &Arrival) -> Step<LogicalType> {
        let current = match (current, &self.hint, arrival.logical()) {
            (Some(current), ..) => current.clone(),
            (None, ..) if self.policy == SchemaPolicy::Freeze => return Step::Refused,
            (None, ..) if !self.capabilities.schema_changes.add_column => {
                return Step::Refused;
            }
            (None, Some(hint), _) => lattice::as_modeled(hint),
            (None, None, Some(logical)) => lattice::as_modeled(&logical),
            (None, None, None) => return Step::Unknown,
        };
        match arrival.fits(&current) {
            Some(true) => return Step::To(current),
            None => return Step::Unknown,
            Some(false) => {}
        }
        // The lattice joins floats and 64-bit integers as JSON, so they take a variant: the engine
        // joins them as floats only to name it.
        let joined = arrival
            .logical()
            .map_or(LogicalType::Json, |logical| current.join(&logical));
        if self.policy == SchemaPolicy::Freeze {
            return Step::Refused;
        }
        if self.hint.is_none()
            && joined != LogicalType::Json
            && widens(&current, &joined, self.nested, self.capabilities)
        {
            return Step::To(joined);
        }
        if self.refuses {
            return Step::Refused;
        }
        Step::To(current)
    }
}

/// What the batches of the last of `arrivals`, the distinct types a column arrives as in each
/// phase so far, may meet, `step` taking its own column from `initial` through them: refused with
/// `code` in some order of them, or in every one.
fn outcome<S: Clone + std::fmt::Debug>(
    initial: Option<S>,
    arrivals: &[Vec<Arrival>],
    code: Code,
    step: impl Fn(Option<&S>, &Arrival) -> Step<S>,
) -> Outcome {
    let Some((last, earlier)) = arrivals.split_last() else {
        return Outcome::default();
    };
    let mut states = vec![initial];
    for phase in earlier {
        let followed = follow(&states, phase, &step);
        if followed.unknown || followed.finals.is_empty() {
            return Outcome::may(code);
        }
        states = followed.finals;
    }
    let followed = follow(&states, last, &step);
    match (
        followed.any || followed.unknown,
        followed.all && !followed.unknown,
    ) {
        (_, true) => Outcome::must(code),
        (true, false) => Outcome::may(code),
        (false, false) => Outcome::default(),
    }
}

/// Where a column's own column goes through every order of one phase's batches.
struct Followed<S> {
    /// The states it may end in where no batch is refused.
    finals: Vec<Option<S>>,
    /// Whether some order meets a refusal.
    any: bool,
    /// Whether every order does.
    all: bool,
    /// Whether the model cannot say.
    unknown: bool,
}

/// Where an own column goes from each of `states` through every order of `arrivals`, each batch
/// taking it a `step`.
fn follow<S: Clone + std::fmt::Debug>(
    states: &[Option<S>],
    arrivals: &[Arrival],
    step: impl Fn(Option<&S>, &Arrival) -> Step<S>,
) -> Followed<S> {
    let mut finals: BTreeMap<String, Option<S>> = BTreeMap::new();
    let (mut any, mut all, mut unknown) = (false, true, false);
    for state in states {
        for order in orders(arrivals.len()) {
            let mut current = state.clone();
            let mut refused = false;
            for index in order {
                match step(current.as_ref(), &arrivals[index]) {
                    Step::To(next) => current = Some(next),
                    Step::Refused => {
                        refused = true;
                        break;
                    }
                    Step::Unknown => {
                        unknown = true;
                        break;
                    }
                }
            }
            any |= refused;
            all &= refused;
            if !refused {
                finals.insert(format!("{current:?}"), current);
            }
        }
    }
    Followed {
        finals: finals.into_values().collect(),
        any,
        all,
        unknown,
    }
}

/// Whether a destination with `capabilities` changes a column of `from` to `to` in place, nested
/// values stored as `nested` says.
fn widens(
    from: &LogicalType,
    to: &LogicalType,
    nested: Nested,
    capabilities: &Capabilities,
) -> bool {
    let native = nested == Nested::Native;
    let from = storage(from, native, capabilities);
    let to = storage(to, native, capabilities);
    from == to || capabilities.schema_changes.widens(from.kind(), to.kind())
}

/// Every order of `count` items, by index.
fn orders(count: usize) -> Vec<Vec<usize>> {
    if count == 0 {
        return vec![Vec::new()];
    }
    let mut all = Vec::new();
    for rest in orders(count - 1) {
        for position in 0..=rest.len() {
            let mut order = rest.clone();
            order.insert(position, count - 1);
            all.push(order);
        }
    }
    all
}
