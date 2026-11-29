//! The change streams' oracle: runs a change workload through faults, crashes, stops and racing
//! runs, round after round, and checks each table against the model: a merged table holds each
//! key as the changes leave it, and a log holds every change exactly once.
//!
//! A seed in four runs them on the simulated network, its faulty runs disrupting it, and one in
//! four of the rest in played processes.

#[cfg(test)]
mod tests;

use std::collections::BTreeMap;
use std::sync::Arc;

use rdlt_connector::{
    ChangeOp, PartitionState, PipelineId, ReadMode, StateEntry, StreamName, TablePath,
};
use rdlt_engine::{DeleteMode, Env as _, PipelinePlan, Report, StreamPlan, WriteMode};
use rdlt_sql::Sql;
use rdlt_testkit::canon::Canon;
use rdlt_wire::Limits;

use super::config::{config, growth, waited};
use super::events::Runs;
use super::faulty::Faulty;
use super::filtered;
use super::ledger::Ledger;
use super::reports::Reported;
use super::scenario::{Scenario, execute_all, pick};
use super::{Checked, faulted, kept_to_the_protocol, settled};
use crate::canary::Canary;
use crate::changes::{
    CHANGES_PARTITION, CHANGES_PHASE, ChangeStream, Logged, Merged, Position, ROUNDS, Value,
    Version, query,
};
use crate::destination::{Stored, published_table};
use crate::env::SimEnv;
use crate::network::{Net, Peers, Serving, run_networked};
use crate::placing::Placing;
use crate::rng::SplitMix64;
use crate::seed::{Seed, run};
use crate::swarm::Features;
use crate::world::World;

/// What the change oracle mixes into the seed, so its draws differ from the exactly-once
/// oracle's: "changes" in ASCII.
const CHANGES: u64 = 0x0063_6861_6e67_6573;

/// What the change oracle mixes into the seed to draw which merge streams keep history, apart
/// from every other draw: "history" in ASCII.
const HISTORY: u64 = 0x0068_6973_746f_7279;

/// Checks that every change of the workload `seed` generates lands as the model says, through
/// faults, crashes, stops and racing runs; what the simulation left.
///
/// # Panics
///
/// Panics, naming the seed, when a table differs from the model, a run without faults fails, the
/// runs do not converge, or a connector saw a broken invariant.
pub fn check_changes(seed: Seed) -> Checked {
    // The world's features, drawn as `World::register_changes` draws them.
    let drawn = Features::draw(&mut SplitMix64::new(seed.value() ^ CHANGES));
    if drawn.network {
        // A change world meets no hostile host: the attacks are the exactly-once oracle's.
        run_networked(
            seed,
            Serving::Changes,
            Peers::HONEST,
            move |env, net| async move { Box::pin(simulate(seed, env, Some(net))).await },
        )
    } else {
        run(seed, |env| async move {
            Box::pin(simulate(seed, env, None)).await
        })
    }
}

/// Where `seed`'s connectors are placed apart from the engine, where they are, drawn from `rng`,
/// their secrets `canary`'s and their connections' limits `limits`; drawn only there, so every
/// other seed draws as it always has.
fn placed(
    seed: Seed,
    world: &World,
    net: Option<Arc<Net>>,
    rng: &mut SplitMix64,
    limits: Limits,
    canary: &Canary,
) -> Option<Placing> {
    let process = world.workload.features.process;
    Placing::drawn(seed, process, net, rng, limits, canary, Serving::Changes)
}

async fn simulate(seed: Seed, env: Arc<SimEnv>, net: Option<Arc<Net>>) -> Checked {
    let clock = Arc::clone(&env);
    let started = clock.instant();
    let mut rng = SplitMix64::new(seed.value() ^ CHANGES);
    let name = format!("changes-{seed}");
    let canary = Canary::of(&name);
    // Kept until the checks: every event logged on this thread until then is looked at.
    let (logged, logging) = canary.watching();
    let registered = World::register_changes(
        &name,
        &mut rng,
        &mut SplitMix64::new(seed.value() ^ HISTORY),
    );
    let world = Arc::clone(registered.world());
    let features = world.workload.features;
    env.perturb(features.perturb);
    let config = config(
        &mut rng,
        false,
        (0, false),
        growth(seed),
        waited(seed, features.faults),
    );
    let limits = config.limits();
    let runs = Runs::new(config, env);
    let placing = placed(seed, &world, net, &mut rng, limits, &canary);
    let plan = plan(&world.changes.streams);
    let mut changing = Changing {
        runs: &runs,
        plan: &plan,
        world: &world,
        name: &name,
        placing: placing.as_ref(),
        seed,
        ledger: Ledger::default(),
    };
    changing.rounds(&mut rng).await;
    // What the destination holds once the workload is loaded; the checks that follow load
    // nothing more.
    let digest = world.store.lock().digest();
    changing.report().await;
    let mut violations = world.violations();
    violations.extend(placing.iter().flat_map(Placing::stall_violations));
    drop(logging);
    violations.extend(logged.leaks());
    drop(registered);
    assert!(violations.is_empty(), "seed {seed}: {violations:#?}");
    Checked {
        digest,
        trace: changing.ledger.trace(),
        waits: changing.ledger.waits,
        simulated: clock.instant() - started,
        features,
        held: None,
        reached: super::reached(&world, placing.as_ref()),
    }
}

/// The change oracle's runs: what they load and where, and what they left.
struct Changing<'a> {
    runs: &'a Runs,
    plan: &'a PipelinePlan,
    world: &'a World,
    name: &'a str,
    /// Where the connectors are placed apart from the engine: on a simulated network or in played
    /// processes.
    placing: Option<&'a Placing>,
    seed: Seed,
    ledger: Ledger,
}

impl Changing<'_> {
    /// Runs every round to its end and checks each table against the model.
    async fn rounds(&mut self, rng: &mut SplitMix64) {
        let (seed, world) = (self.seed, self.world);
        for round in 0..ROUNDS {
            world.set_phase(round);
            let reports = self.converge(round, rng).await;
            settled(seed, world, self.placing).await;
            let complete = world.workload.features.reports_complete();
            for stream in &world.changes.streams {
                check(world, stream, round, seed);
                filtered::check_changes(stream, round, &reports, complete, seed);
            }
            check_acknowledged(world, round, seed);
        }
    }

    /// Checks what the runs reported.
    async fn report(&self) {
        let world = self.world;
        let reported = Reported {
            runs: self.runs,
            plans: vec![self.plan.clone()],
            world,
            name: self.name,
            placing: self.placing,
            stands,
            repeats: |_, _| true,
            refusable: world
                .changes
                .streams
                .iter()
                .all(|stream| stream.replay.is_none()),
        };
        reported.check(self.seed).await;
    }

    /// Runs `round` until a run succeeds: the first four to sixteen runs with faults and
    /// disruptions where the seed has them, the rest without; the reports of the runs that
    /// ended.
    async fn converge(&mut self, round: usize, rng: &mut SplitMix64) -> Vec<Report> {
        let mut reports = Vec::new();
        let (seed, features) = (self.seed, self.world.workload.features);
        let mut faults = Faulty::draw(seed.value() ^ CHANGES, round);
        let mut runs = 0;
        loop {
            let disrupted = faults.faulty(runs);
            self.world.set_faulty(disrupted && features.faults);
            let draws = faults.draws(runs, rng);
            let scenario = if disrupted && features.disruptions {
                pick(draws, self.ledger.length, self.ledger.calls)
            } else {
                Scenario::Plain
            };
            // Drawn only where the connectors are placed apart, so every other seed draws as it
            // always has.
            let network = (disrupted && features.faults && self.placing.is_some())
                .then(|| SplitMix64::new(draws.next_u64()));
            let plans = std::slice::from_ref(self.plan);
            let calls = self.world.calls();
            // Boxed: a run makes the round's future larger than clippy allows.
            let executing = Box::pin(execute_all(
                self.runs,
                plans,
                self.name,
                self.placing,
                scenario,
            ));
            let executed = match (self.placing, network) {
                (Some(placing), Some(rng)) => placing.disrupting(rng, executing).await,
                _ => executing.await,
            };
            self.ledger.ended(round, scenario, &executed, self.world);
            self.ledger.called(&executed, self.world.calls() - calls);
            let clean = !(disrupted && (features.faults || features.disruptions));
            let failures: Vec<_> = executed
                .iter()
                .flat_map(|executed| executed.failures.iter().cloned())
                .collect();
            kept_to_the_protocol(&failures, seed, round);
            if let (true, Some(failure)) = (clean, failures.first()) {
                panic!(
                    "seed {seed}: round {round}: a run without faults failed with {}",
                    failure.text
                );
            }
            faulted(&failures, (scenario, false), (seed, round));
            let succeeded = executed.iter().all(|executed| executed.succeeded);
            reports.extend(executed.into_iter().flat_map(|executed| executed.reports));
            if succeeded {
                return reports;
            }
            assert!(runs < 32, "seed {seed}: round {round} did not converge");
            runs += 1;
        }
    }
}

/// Where state holds `partition` of `stream` at a cursor.
fn stands(world: &World, stream: &str, partition: &str) -> Option<u64> {
    let entries = world.store.lock();
    let entries = entries
        .states()
        .flat_map(|records| records.values())
        .filter_map(|record| StateEntry::from_record(record).ok());
    let positions = entries.filter_map(|entry| match entry {
        StateEntry::Partition {
            stream: named,
            partition: id,
            state: PartitionState::Cursor(cursor),
            ..
        } if named.name() == stream && id.as_str() == partition => {
            cursor.decode::<Position>(1).ok()
        }
        _ => None,
    });
    positions.map(|position| position.next).max()
}

/// The pipeline of every change stream, each written and filtered as the workload says.
fn plan(streams: &[ChangeStream]) -> PipelinePlan {
    let streams = streams.iter().map(|stream| {
        let write = if stream.history {
            WriteMode::History
        } else {
            stream.write
        };
        let plan = StreamPlan::new(StreamName::new(&stream.name).expect("a valid stream name"))
            .read(ReadMode::Cdc)
            .write(write);
        let plan = match stream.value {
            Value::Loaded => plan,
            Value::Excluded | Value::LeftOut => plan.exclude(["value"]),
            Value::Unlisted => plan.include_only(["n"]),
        };
        // A partial update flags `value` unchanged, never the key or `n`, so the filter judges
        // every row; a merge whose updates leave a column unchanged filters on its key alone.
        let plan = match query(stream.filter, stream.projection) {
            Some(query) => {
                let sql = Sql::parse(&query).expect("the simulation's query parses");
                plan.transform(sql)
            }
            None => plan,
        };
        if stream.write == WriteMode::Merge {
            plan.deletes(stream.deletes).on_truncate(stream.truncates)
        } else {
            plan
        }
    });
    PipelinePlan::new(PipelineId::parse("changes").expect("a valid id"), streams)
        .expect("the change plan is valid")
}

/// Checks `stream`'s table after `round` against the model: a table whose stream leaves out
/// `value` names no such column.
fn check(world: &World, stream: &ChangeStream, round: usize, seed: Seed) {
    let store = world.store.lock();
    let rows: Vec<Stored> = store.published(&stream.name);
    drop(store);
    let context = || format!("seed {seed}: round {round}: stream {}", stream.name);
    let path = TablePath::new([stream.name.as_str()]).expect("a valid table path");
    let left_out = stream.value != Value::Loaded;
    if let Some(published) = published_table(world, &path).filter(|_| left_out) {
        let named = published
            .names
            .iter()
            .find(|(key, _)| key.column().segments().next() == Some("value"));
        assert!(named.is_none(), "{}: names {named:?}", context());
    }
    computed(stream, &rows, &context);
    if stream.history {
        let mut versions: Vec<Version> = rows.iter().map(version).collect();
        versions.sort();
        assert_eq!(
            versions,
            stream.history(round),
            "{}: the history",
            context()
        );
        return;
    }
    if stream.write == WriteMode::Append {
        let mut log: Vec<Logged> = rows.iter().map(logged).collect();
        log.sort();
        assert_eq!(log, stream.log(round), "{}: the log", context());
        return;
    }
    let soft = stream.deletes == DeleteMode::Soft;
    let mut table: BTreeMap<i64, Merged> = BTreeMap::new();
    for row in &rows {
        let key = number(row, "id").unwrap_or_else(|| panic!("{}: a row without a key", context()));
        let merged = Merged {
            value: text(row, "value"),
            n: number(row, "n").unwrap_or_default(),
            deleted: soft && !matches!(row.cells.get("_rdlt_deleted_at"), None | Some(Canon::Null)),
        };
        let previous = table.insert(key, merged);
        assert!(
            previous.is_none(),
            "{}: key {key} is published twice",
            context()
        );
    }
    assert_eq!(
        table,
        stream.merged(round),
        "{}: the merged table",
        context()
    );
}

/// Checks the column `stream`'s query computes of each row in `rows`: a merged or kept row holds
/// what an insert or update set, and a log's delete and truncate rows, computed from by nothing,
/// hold null.
fn computed(stream: &ChangeStream, rows: &[Stored], context: &dyn Fn() -> String) {
    let Some(projection) = stream.projection else {
        return;
    };
    for row in rows {
        let op = number(row, "_rdlt_op").and_then(|op| i8::try_from(op).ok());
        let upsert = op.is_none_or(|op| op <= ChangeOp::Update.code());
        let value = text(row, "value");
        let computed = projection.computed(value.as_deref(), number(row, "n"));
        let expected = computed.filter(|_| upsert);
        let extra = match row.cells.get("extra") {
            Some(Canon::Text(extra) | Canon::Number(extra)) => Some(extra.clone()),
            _ => None,
        };
        let key = number(row, "id");
        assert_eq!(
            extra,
            expected,
            "{}: the column computed of key {key:?}",
            context()
        );
    }
}

/// Checks that every position told to a stream that cannot read again landed after `round`.
///
/// A snapshot partition's position is gone once its stream reads its changes, which counts as
/// landed.
fn check_acknowledged(world: &World, round: usize, seed: Seed) {
    let entries: Vec<StateEntry> = world
        .store
        .lock()
        .states()
        .flat_map(|records| records.values())
        .filter_map(|record| StateEntry::from_record(record).ok())
        .collect();
    for ((stream, partition), acknowledged) in world.acknowledged.lock().iter() {
        let reads_changes = entries.iter().any(|entry| {
            matches!(entry, StateEntry::Phase { stream: named, phase }
                if named.name() == stream && *phase == CHANGES_PHASE)
        });
        let committed = entries.iter().find_map(|entry| match entry {
            StateEntry::Partition {
                stream: named,
                partition: id,
                state: PartitionState::Cursor(cursor),
                ..
            } if named.name() == stream && id.as_str() == partition => cursor
                .decode::<Position>(1)
                .ok()
                .map(|position| position.next),
            _ => None,
        });
        let landed = committed.is_some_and(|committed| committed >= *acknowledged)
            || (partition != CHANGES_PARTITION && reads_changes);
        assert!(
            landed,
            "seed {seed}: round {round}: stream {stream} partition {partition} acknowledged \
             position {acknowledged}, but committed {committed:?}"
        );
    }
}

/// A version of a history table: its key, beginning, value, counter, end, whether it is current,
/// and whether a soft delete opened it.
fn version(row: &Stored) -> Version {
    let micros = |column: &str| match row.cells.get(column) {
        Some(Canon::Instant(nanos)) => u64::try_from(nanos / 1_000).ok(),
        _ => None,
    };
    (
        number(row, "id").unwrap_or(-1),
        micros("_rdlt_valid_from").unwrap_or(u64::MAX),
        text(row, "value"),
        number(row, "n").unwrap_or_default(),
        micros("_rdlt_valid_to"),
        row.cells.get("_rdlt_is_current") == Some(&Canon::Bool(true)),
        !matches!(row.cells.get("_rdlt_deleted_at"), None | Some(Canon::Null)),
    )
}

/// A row of a log: its op, key, value and counter.
fn logged(row: &Stored) -> Logged {
    let op = number(row, "_rdlt_op").and_then(|op| i8::try_from(op).ok());
    (
        op.unwrap_or(-1),
        number(row, "id"),
        text(row, "value"),
        number(row, "n"),
    )
}

fn number(row: &Stored, column: &str) -> Option<i64> {
    match row.cells.get(column)? {
        Canon::Number(text) | Canon::Text(text) => text.parse().ok(),
        _ => None,
    }
}

fn text(row: &Stored, column: &str) -> Option<String> {
    match row.cells.get(column)? {
        Canon::Text(text) => Some(text.clone()),
        _ => None,
    }
}
