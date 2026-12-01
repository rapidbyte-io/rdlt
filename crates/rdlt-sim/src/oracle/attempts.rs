//! A simulation's attempts: every pipeline's runs of one scenario at once, held to the memory
//! budget and the protocol, their failures checked against the refusals the model predicts.

use std::sync::Arc;

use rdlt_connector::{ColumnPath, PipelineId, ReadMode, Secret, StreamName};
use rdlt_engine::{
    Code, Literal, Mask, Op, PipelinePlan, Report, StreamPlan, Transform, Until, WriteMode, codes,
};
use rdlt_sql::Sql;

use super::memory::{Counterweight, Tracing};
use super::pressure::explained;
use super::reset::rereadable;
use super::scenario::{Executed, Scenario, execute_all};
use super::twice::Twice;
use super::{Simulation, Window, refusals};
use crate::placing::Placing;
use crate::reached::Reach;
use crate::rng::SplitMix64;
use crate::seed::Seed;
use crate::swarm::{FRAMING, HOSTILE};
use crate::workload::{
    CONSTANT, CONSTANT_COLUMN, LISTED, Level, MASK_KEY, Masked, REDACTION, Relaxed, SimStream,
    Workload,
};

impl Simulation {
    /// Runs `scenario` in `phase` for every pipeline at once, keeping the reports of runs that
    /// end, and checks their failures against the refusals the model predicts.
    ///
    /// A refusal an operator can relax is relaxed, and a `clean` run, with neither faults nor
    /// disruptions, fails with nothing else. With `network` faults, drawn from it, the network is
    /// disrupted while the runs last, and healed once they end.
    pub(super) async fn attempt(
        &mut self,
        phase: usize,
        scenario: Scenario,
        clean: bool,
        network: Option<SplitMix64>,
        reports: &mut Vec<Report>,
    ) -> Ran {
        self.attempt_until(phase, scenario, clean, network, reports, Until::Exhausted)
            .await
    }

    /// Runs `scenario` for `plans`, the thread's heap over it held to what is charged for it.
    async fn measured(
        &mut self,
        plans: &[PipelinePlan],
        scenario: Scenario,
        clean: bool,
        network: Option<SplitMix64>,
        phase: usize,
    ) -> Vec<Executed> {
        // The largest event is counted afresh for each attempt.
        self.world.pushes.restart();
        let room = self.room(plans.len());
        // The window opens before the counterweight hangs, so it measures from where the thread
        // would stand had nothing been charged since the seed began.
        let tracing = self.allowance.and_then(|_| Tracing::ready());
        let measuring = self.allowance.map(|_| {
            let window = Window::open();
            (window, Counterweight::hang(self.origin, room, tracing))
        });
        self.attacks += 1;
        let attacking = SplitMix64::new(self.seed.value() ^ HOSTILE ^ self.attacks);
        let placing = self.placing.as_ref();
        // Boxed: two pipelines' runs make the attempt's future larger than clippy allows.
        let executing = Box::pin(execute_all(
            &self.runs, plans, &self.name, placing, scenario,
        ));
        let hostile = placing
            .and_then(Placing::networked)
            .filter(|_| self.world.workload.features.hostile);
        let (world, name) = (&self.world, self.name.as_str());
        let breaking = SplitMix64::new(self.seed.value() ^ FRAMING ^ self.attacks);
        let framing = placing
            .and_then(Placing::networked)
            .filter(|_| self.world.workload.features.framing);
        // A broken connector is met beside the runs; where the run is clean, the network is healed
        // and its call is judged in full.
        let strict = clean;
        let executing = async {
            match framing {
                Some(networked) => {
                    Box::pin(networked.breaking(breaking, world, strict, executing)).await
                }
                None => executing.await,
            }
        };
        // A hostile host attacks the connectors beside the runs; where the run is clean, the
        // network is healed and its answers are judged.
        let attacked = async {
            match hostile {
                Some(networked) => {
                    Box::pin(networked.attacking(attacking, world, name, clean, executing)).await
                }
                None => executing.await,
            }
        };
        let executed = match (placing, network) {
            (Some(placing), Some(rng)) => Box::pin(placing.disrupting(rng, attacked)).await,
            _ => attacked.await,
        };
        if let Some((window, weight)) = measuring {
            let lifted = weight.lift();
            let held = window.close().saturating_sub(room);
            self.within_memory(held, &lifted, &executed, phase);
        }
        executed
    }

    /// Runs `scenario` as [`attempt`](Self::attempt) does, each run reading as `until` says.
    pub(super) async fn attempt_until(
        &mut self,
        phase: usize,
        scenario: Scenario,
        clean: bool,
        network: Option<SplitMix64>,
        reports: &mut Vec<Report>,
        until: Until,
    ) -> Ran {
        let seed = self.seed;
        // Each run meets a source started for it, as a spawned connector is: it remembers
        // nothing an earlier run was sent.
        self.world.reports.restart();
        // Each run is held to its own connections' plans: those made before it are forgotten.
        drop(self.world.connections());
        let exact = self.exact(scenario, clean, until);
        let mut prediction = refusals::predict(&self.world, &self.relaxed, phase, exact);
        if until.follows() {
            // A run that follows the source may end before the rows a refusal needs arrive.
            if !prediction.must.is_empty() {
                self.world.reach(Reach::Spared);
            }
            prediction.must.clear();
        }
        let workload = &self.world.workload;
        let plans: Vec<PipelinePlan> = (0..workload.pipelines)
            .map(|pipeline| plan(workload, &self.relaxed, pipeline, phase).with_until(until))
            .collect();
        let calls = self.world.calls();
        let executed = self.measured(&plans, scenario, clean, network, phase).await;
        self.noted((phase, scenario), &executed, calls);
        refused_as_predicted(&plans, &executed, &prediction, (seed, phase));
        let mut failures = Vec::new();
        let succeeded = executed.iter().map(|executed| executed.succeeded).collect();
        for executed in executed {
            failures.extend(executed.failures);
            self.within_budget(&executed.reports, phase);
            reports.extend(executed.reports);
        }
        kept_to_the_protocol(&failures, seed, phase);
        // What the reads ended on counts where the engine took them.
        self.world
            .ends
            .keep(&refusals::unsealed(&self.world, &failures));
        let refused = refusals::refused(&failures, &prediction)
            .unwrap_or_else(|finding| panic!("seed {seed}: phase {phase}: {finding}"));
        if clean {
            explained(&failures, &prediction, seed, phase);
        } else {
            // The runs a reset races are fenced by it.
            let raced = !self.world.reset.lock().is_empty();
            faulted(&failures, (scenario, raced), (seed, phase));
        }
        let failure = failures.into_iter().last().map(|failure| failure.text);
        let answer = match refused {
            Some((stream, code)) => Box::pin(self.answer(&stream, code, phase)).await,
            None => Answer::Relaxed,
        };
        Ran {
            succeeded,
            failure,
            stopped: answer == Answer::Stopped,
            mended: answer.mended(),
        }
    }

    /// Notes what the runs of `scenario` in `phase`, which ended as `executed` from the
    /// connectors' call `calls` on, started, and what they left in the ledger, and holds their
    /// reads to their plans.
    fn noted(&mut self, (phase, scenario): (usize, Scenario), executed: &[Executed], calls: u64) {
        for (pipeline, executed) in executed.iter().enumerate() {
            self.started[phase][pipeline] += executed.started;
        }
        self.ledger.ended(phase, scenario, executed, &self.world);
        self.ledger.called(executed, self.world.calls() - calls);
        self.held_to_plans(scenario, executed);
    }

    /// Whether what the reads of runs of `scenario` reading `until` meet is known exactly: plain
    /// runs that read every partition to its end read each partition once, from where its last
    /// commit left it, and in a seed with neither faults nor disruptions no run before them was
    /// dropped or failed part way, so no commit of one is still on its way to land before they
    /// open.
    ///
    /// Runs that are not `clean`, as those a reset races, are not.
    fn exact(&self, scenario: Scenario, clean: bool, until: Until) -> bool {
        let features = self.world.workload.features;
        let settled = !(features.faults || features.disruptions);
        settled && clean && matches!(scenario, Scenario::Plain) && !until.follows()
    }

    /// Answers a refusal of `stream` coded `code` that `phase`'s runs met, as an operator would:
    /// relaxes it; reads in full again a stream it read incrementally part way; or resets with its
    /// tables a stream no position resumes, where its rows still hold as the model has them once
    /// read again; or it stops the phase short.
    async fn answer(&mut self, stream: &str, code: Code, phase: usize) -> Answer {
        self.world.reach(Reach::Refused);
        if code == codes::MERGE_KEY_CHANGED {
            return Answer::Stopped;
        }
        let streams = &self.world.workload.streams;
        let index = streams
            .iter()
            .position(|candidate| candidate.name == stream)
            .expect("refusals name the workload's streams");
        if code == codes::CHECKPOINT_MISSING {
            refusals::relax(&self.world, &mut self.relaxed, (stream, code), phase);
            return Answer::Mended(index % self.world.workload.pipelines);
        }
        if code != codes::CURSOR_MISSING {
            refusals::relax(&self.world, &mut self.relaxed, (stream, code), phase);
            return Answer::Relaxed;
        }
        if self.read_in_full_again(index, phase) {
            return Answer::Relaxed;
        }
        if !rereadable(&self.world.workload.streams[index]) {
            self.world.reach_combination(stream);
            return Answer::Stopped;
        }
        self.world.reach(Reach::Remedied);
        Box::pin(self.remedy(index)).await;
        self.relaxed[index].reset = Some(phase);
        Answer::Relaxed
    }
}

/// What an operator's answer to a refusal leaves of the phase.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Answer {
    /// It goes on.
    Relaxed,
    /// It goes on until the pipeline, by its index, succeeds again: the stream's source now
    /// checkpoints after its reads' last batch, so a read seals the rows those before it left.
    Mended(usize),
    /// It stops short.
    Stopped,
}

impl Answer {
    /// The pipeline, by its index, that must succeed again, where an operator mended its source.
    fn mended(self) -> Option<usize> {
        match self {
            Self::Mended(pipeline) => Some(pipeline),
            Self::Relaxed | Self::Stopped => None,
        }
    }
}

/// Checks that no run of `plans`, which ended as `executed`, succeeded where `prediction` says
/// every run of one of its streams must meet a refusal.
fn refused_as_predicted(
    plans: &[PipelinePlan],
    executed: &[Executed],
    prediction: &refusals::Prediction,
    (seed, phase): (Seed, usize),
) {
    for (plan, executed) in plans.iter().zip(executed) {
        let refused = plan
            .streams()
            .iter()
            .find(|stream| prediction.must.contains(&stream.name().to_string()));
        assert!(
            !(executed.succeeded && refused.is_some()),
            "seed {seed}: phase {phase}: a run succeeded, though every run of {:?} must meet one \
             of {:?}",
            refused.map(StreamPlan::name),
            prediction.may
        );
    }
}

/// Checks that each of `failures`, of runs of `scenario` with faults or disruptions, is a refusal
/// the model judges or what a fault or the scenario causes, a reset racing the runs if `raced`.
pub(super) fn faulted(
    failures: &[refusals::Failure],
    (scenario, raced): (Scenario, bool),
    (seed, phase): (Seed, usize),
) {
    let disrupted = refusals::Disrupted::of(scenario, raced);
    if let Some(failure) = refusals::unfaulted(failures, disrupted) {
        panic!(
            "seed {seed}: phase {phase}: a run with faults failed with what no fault causes: {}",
            failure.text
        );
    }
}

/// Checks that none of `failures` breaks the wire protocol, which no fault excuses.
pub(super) fn kept_to_the_protocol(failures: &[refusals::Failure], seed: Seed, phase: usize) {
    if let Some(broken) = refusals::violation(failures) {
        panic!(
            "seed {seed}: phase {phase}: a run broke the wire protocol: {}",
            broken.text
        );
    }
}

/// How one scenario's runs went.
pub(super) struct Ran {
    /// Whether one succeeded, for each pipeline.
    pub(super) succeeded: Vec<bool>,
    /// The last failure among them, printed.
    pub(super) failure: Option<String>,
    /// Whether one met a refusal no operator relaxes: a merge key whose type changed, or a
    /// partition that never ends which no cursor resumes, which a reset would mend but the
    /// model's rows would not hold.
    pub(super) stopped: bool,
    /// The pipeline, by its index, whose stream's source an operator mended to checkpoint after
    /// its reads' last batch, which must succeed again for its reads to seal the rows those
    /// before them left.
    pub(super) mended: Option<usize>,
}

/// The identifiers of the pipelines sharing the destination.
pub(super) const PIPELINES: [&str; 2] = ["sim", "sim-b"];

/// `plan` with what `stream` draws of its include and transforms: the columns it lists, and a SQL
/// filter, the code transform doubling offsets, a rename, then a constant column and its mask.
fn reshaped(mut plan: StreamPlan, stream: &SimStream) -> StreamPlan {
    if let Some(included) = stream.included() {
        let listed = LISTED
            .into_iter()
            .chain(included.iter().map(String::as_str));
        plan = plan.include_only(listed);
    }
    let reshaping = &stream.reshaping;
    if let Some(modulus) = reshaping.filter {
        let predicate = format!("id % {modulus} <> 0");
        let text = if reshaping.cased {
            format!("SELECT * FROM input WHERE CASE WHEN {predicate} THEN TRUE END")
        } else {
            format!("SELECT * FROM input WHERE {predicate}")
        };
        plan = plan.transform(Sql::parse(&text).expect("the simulation's filter parses"));
    }
    if reshaping.doubled {
        plan = plan.transform(Arc::new(Twice) as Arc<dyn Transform>);
    }
    if reshaping.rename {
        plan = plan.transform(Op::rename([("offset", reshaping.offset())]));
    }
    if reshaping.constant {
        let constant = Literal::Text(CONSTANT.to_owned());
        plan = plan.transform(Op::constant([(CONSTANT_COLUMN, constant)]));
    }
    let mask = match reshaping.masked {
        Some(Masked::Redacted) => Mask::redact(REDACTION),
        Some(Masked::Hashed) => Mask::hmac_sha256(Secret::new(MASK_KEY.to_owned())),
        None => return plan,
    };
    plan.transform(Op::mask([CONSTANT_COLUMN], mask))
}

/// The plan of `workload`'s pipeline `pipeline` in `phase`, of the streams it loads, each read as
/// the phase reads it and with its settings as `relaxed` leaves them: read incrementally from where
/// an operator read it so part way in the phase, until a refusal had it read in full again, a
/// replace then appended, as an incremental read replaces nothing; and written as it wrote it
/// anew.
pub(super) fn plan(
    workload: &Workload,
    relaxed: &[Relaxed],
    pipeline: usize,
    phase: usize,
) -> PipelinePlan {
    let id = PipelineId::parse(PIPELINES[pipeline]).expect("valid pipeline id");
    let streams = workload
        .streams
        .iter()
        .zip(relaxed)
        .enumerate()
        .filter(|(index, _)| index % workload.pipelines == pipeline)
        .map(|(_, (stream, relaxed))| {
            let name = StreamName::new(&stream.name).expect("valid stream name");
            let settings = stream.schema.relaxing(stream.pipeline, *relaxed);
            let incremental = relaxed.incremental.is_some_and(|incremental| {
                incremental.switch.phase == phase && !incremental.refused
            });
            let read = if incremental {
                ReadMode::Incremental
            } else {
                stream.reads[phase]
            };
            let write = match relaxed.rewritten {
                Some(rewritten) => rewritten.write,
                None if incremental && stream.write == WriteMode::Replace => WriteMode::Append,
                None => stream.write,
            };
            let mut plan = StreamPlan::new(name)
                .read(read)
                .write(write)
                .schema(settings.engine());
            for drift in &stream.drift {
                let column = ColumnPath::from(drift.name.as_str());
                if drift.settings != Level::default() {
                    plan = plan.column(column.clone(), drift.settings.relaxed(*relaxed).engine());
                }
                if let Some(hint) = &drift.hint {
                    plan = plan.hint(column, hint.clone());
                }
            }
            let excluded = stream.excluded.columns.iter();
            plan = plan.exclude(excluded.map(|excluded| excluded.name.as_str()));
            plan = reshaped(plan, stream);
            if stream.keys > 0 && stream.plan_key {
                plan.key(stream.key_columns())
            } else {
                plan
            }
        });
    PipelinePlan::new(id, streams)
        .expect("the simulated plan is valid")
        .schema(workload.pipeline.engine())
}
