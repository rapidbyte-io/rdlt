use rdlt_sim::{
    Features, Reach, Recorded, SWEPT, Seed, SimStream, SplitMix64, Weight, Workload,
    check_exactly_once, for_each_seed, picked, seeds, unreached, unswitched,
};

/// Seeds on which the simulation once found a defect, each held to the path it found it on.
///
/// A seed fails if its defect comes back, unless its comment says otherwise: such a seed keeps
/// only the path, and its defect may come back unseen.
const FOUND: [(u64, Reach); 19] = [
    // Over the network: a host whose handshake a partition cut short held its connection, and
    // its connector's stop, forever.
    (743, Reach::LinkCut),
    // A batch of a normalized merge stream whose every row a new array dropped: its key's type
    // was never resolved, so it met no refusal. The defect may not fail this seed.
    (22, Reach::Refused),
    // Streaming: a run that followed the source ended before the rows a refusal needed arrived,
    // and succeeded, as the model now allows.
    (2_656, Reach::Spared),
    // Streaming: reads cut batches wherever rows had arrived, so JSON pushes inferred types the
    // model never saw, until they served whole checkpoint groups.
    (4_516, Reach::Followed),
    // Streaming: a following run under a policy of rows alone never committed the ends of its
    // polled partitions' reads, so its plans read them no more while it ran. Seed 7236 met it too.
    (12_270, Reach::KeptUp),
    // Streaming: a source that swapped a followed partition at every place failed its following
    // run for good, `partitions_too_few`, as the read it named took its place before the stopped
    // read gave it up. Sixteen of the 33 other clean seeds that swap met it too.
    (3_232, Reach::Swapped),
    // A frozen normalized stream's declared array whose table no row had made yet was refused
    // as new to the table once a crashed attempt had created the stream's own table.
    (167_631, Reach::Crashed),
    // Reset: an incremental stream whose partitions never held a row, so the pipeline recorded
    // nothing of it, was refused as no stream it knew, which the world took for a failure.
    (249_911, Reach::ResetRefused),
    (728_591, Reach::ResetRefused),
    (820_601, Reach::ResetRefused),
    // A merge table's column widened to JSON over values written as floats and as plain text,
    // which the destination then held as JSON, and the check read as values of JSON, not of
    // the types they were written as.
    (11_754, Reach::Widened),
    (302, Reach::Widened),
    // A date written into timestamps, whose column then widens to JSON, holds a timestamp's text.
    (642_848, Reach::Widened),
    // A run held more than the heap's allowance beside what it charged. The defect may not fail
    // these seeds.
    (577_320, Reach::Crashed),
    (777_590, Reach::Replanned),
    // Over the network: a heartbeat drawn to wait 102 ms for its echoes lost a source whose reads'
    // transport frames, queued ahead of the echoes, took longer than that to cross the link, so a
    // run with nothing new took two attempts. The defect may not fail this seed.
    (583_907, Reach::Framing),
    // A refusal ended a run for good while a commit was in flight: the attempt's cancel dropped
    // the call, the commit landed after, and no open followed to find it, so no report counted
    // what it discarded. Seeds 78121, 91101 and 98222 met the same path.
    (43_421, Reach::Refused),
    (51_355, Reach::Refused),
    (68_626, Reach::Refused),
];

#[test]
fn every_row_lands_exactly_once_through_faults_crashes_and_concurrent_runs() {
    let checked = for_each_seed("exactly_once", seeds(20), Weight::One, check_exactly_once);
    // The budget presses on a good share of the seeds: pushes wait in a fifth of them at least and
    // cursors in a tenth, each share held by a one-sided binomial test at the run's size (ADR 0039).
    let pushes = checked
        .iter()
        .filter(|run| {
            let waits = &run.waits;
            waits.intake.count + waits.decode.count + waits.work.count > 0
        })
        .count();
    let cursors = checked
        .iter()
        .filter(|run| run.waits.cursors.count > 0)
        .count();
    let seeds = checked.len();
    assert!(
        !below(0.2, pushes, seeds) && !below(0.1, cursors, seeds),
        "of {seeds} seeds, {pushes} made pushes wait and {cursors} cursors"
    );
    // A sweep as long as a pull request's shard, or longer, checks every way a stream may be read
    // and written.
    let reached = || checked.iter().map(|run| run.reached);
    let mut missed: Vec<String> = unreached(reached())
        .iter()
        .map(ToString::to_string)
        .collect();
    let switches = unswitched(reached());
    missed.extend(
        switches
            .iter()
            .map(|switch| format!("switched part way: {switch:?}")),
    );
    assert!(
        seeds < SWEPT || missed.is_empty(),
        "of {seeds} seeds, none checked a stream read and written as {missed:#?}"
    );
}

/// Whether `count` of `seeds` is too few for a share of `share` to have given: seeds that each
/// meet something with chance `share`, apart from one another, meet it in `count` of them or fewer
/// under once in a thousand.
fn below(share: f64, count: usize, seeds: usize) -> bool {
    lower_tail(share, count, seeds) < 1e-3
}

/// The chance that `seeds` seeds, each meeting something with chance `share` apart from one
/// another, meet it in `count` of them or fewer; 1 from the share's mean up.
fn lower_tail(share: f64, count: usize, seeds: usize) -> f64 {
    let real = |n: usize| f64::from(u32::try_from(n).expect("a count of seeds fits a u32"));
    let (met, all) = (real(count), real(seeds));
    if met >= share * all {
        return 1.0;
    }
    // Summed in logs from the term of `count` down, the largest below the mean, so none overflows.
    let choose: f64 = (1..=count)
        .map(|i| (real(seeds - count + i) / real(i)).ln())
        .sum();
    let largest = choose + met * share.ln() + (all - met) * (1.0 - share).ln();
    let odds = (share / (1.0 - share)).ln();
    let (mut term, mut sum) = (0.0_f64, 1.0_f64);
    for i in (1..=count).rev() {
        term += (real(i) / real(seeds - i + 1)).ln() - odds;
        sum += term.exp();
    }
    largest.exp() * sum
}

#[test]
fn a_share_fails_only_on_a_count_it_gives_at_most_once_in_a_thousand() {
    // Two hundred seeds: a tenth gives 19 often, 8 rarely and 7 or fewer under once in a thousand;
    // a fifth gives 23 rarely and 22 or fewer under once in a thousand.
    assert!(!below(0.1, 19, 200));
    assert!(!below(0.1, 8, 200));
    assert!(below(0.1, 7, 200));
    assert!(!below(0.2, 23, 200));
    assert!(below(0.2, 22, 200));
    // A shard of 2,500 seeds holds the share far closer.
    assert!(!below(0.1, 205, 2_500));
    assert!(below(0.1, 204, 2_500));
    assert!(!below(0.2, 439, 2_500));
    assert!(below(0.2, 438, 2_500));
    // No count at or above the share's mean fails, and a few seeds never fail.
    assert!(!below(0.1, 1_000, 10_000));
    assert!(!below(0.1, 0, 20));
}

#[test]
fn seeds_that_once_found_a_defect_pass() {
    let seeds = FOUND.map(|(seed, _)| Seed::new(seed));
    for_each_seed("found", seeds, Weight::One, |seed| {
        let checked = check_exactly_once(seed);
        crate::reaches(&FOUND, seed, checked.reached);
        checked
    });
}

/// The seed of [`a_seed_whose_reports_fail_owes_their_cursors_and_passes`].
const OWED: u64 = 164;

/// A seed whose runs see reports of committed cursors fail, owe their cursors to the next
/// commit's report, and give up one owed to a partition recorded done, so neither path drops out
/// of the simulation unseen.
#[test]
fn a_seed_whose_reports_fail_owes_their_cursors_and_passes() {
    let checked = check_exactly_once(Seed::new(OWED));
    for path in [Reach::ReportOwed, Reach::OwedDropped] {
        assert!(
            checked.reached.has(path),
            "seed {OWED} no longer reaches {path:?}: keep a seed that does"
        );
    }
}

/// The seed of [`a_seed_whose_commits_are_sent_again_and_whose_late_tries_are_refused_passes`].
const RETRIED: u64 = 558;

/// A seed whose runs send again in place commits the destination answered transiently, and whose
/// destination refuses as stale a try that lands after a later commit, so neither path drops out
/// of the simulation unseen.
#[test]
fn a_seed_whose_commits_are_sent_again_and_whose_late_tries_are_refused_passes() {
    let checked = check_exactly_once(Seed::new(RETRIED));
    for path in [Reach::InPlaceRetried, Reach::DelayedCopyRefused] {
        assert!(
            checked.reached.has(path),
            "seed {RETRIED} no longer reaches {path:?}: keep a seed that does"
        );
    }
}

/// The seed of [`a_seed_whose_stream_is_reset_as_cursor_missing_says_passes`].
const REMEDIED: u64 = 85;

/// A seed whose stream, read in full and then incrementally, is refused `cursor_missing`, reset
/// with its tables as the refusal says and read again, so the remedy does not drop out of the
/// simulation unseen.
#[test]
fn a_seed_whose_stream_is_reset_as_cursor_missing_says_passes() {
    let checked = check_exactly_once(Seed::new(REMEDIED));
    assert!(
        checked.reached.has(Reach::Remedied),
        "seed {REMEDIED} no longer reaches {:?}: keep a seed that does",
        Reach::Remedied
    );
}

/// Seeds whose stream is switched while a full read its runs began is left part way, each with the
/// way it is switched: written anew, appended, then replaced, and replaced, then appended; and read
/// incrementally, replaced, appended and merged.
///
/// Each was confirmed to fail with a rule of ADR 0004 undone: written anew, that a full read
/// resumes a read left part way only where it fills the same place; read incrementally, that a read
/// that is not full is refused a full read filling a generation, and takes on one that filled the
/// table and ends it. A seed kept in its stead must be confirmed so. Seeds 366 and 3 344 have
/// neither faults nor disruptions, so they hold the checks only such seeds make.
const SWITCHED: [(u64, Reach); 7] = [
    (364, Reach::AppendedThenReplaced),
    (2, Reach::ReplacedThenAppended),
    (12, Reach::ReplacedThenIncremental),
    (366, Reach::ReplacedThenIncremental),
    (322, Reach::AppendedThenIncremental),
    (3_344, Reach::AppendedThenIncremental),
    (2_882, Reach::MergedThenIncremental),
];

/// Seeds whose stream is switched part way pass, so no way drops out of the simulation unseen.
#[test]
fn seeds_whose_stream_is_switched_part_way_pass() {
    for (seed, path) in SWITCHED {
        let checked = check_exactly_once(Seed::new(seed));
        assert!(
            checked.reached.has(path),
            "seed {seed} no longer reaches {path:?}: keep a seed that does, and that fails with \
             the rule undone"
        );
    }
}

/// The seed of [`a_seed_whose_plain_runs_hold_a_long_tail_read_to_no_refusal_passes`].
const EXACT: u64 = 40;

/// A seed whose plain runs without faults hold a read of more than a checkpoint group, which a
/// run with faults may see refused, to meet no refusal, so the exact prediction of reads'
/// refusals does not drop out of the simulation unseen.
#[test]
fn a_seed_whose_plain_runs_hold_a_long_tail_read_to_no_refusal_passes() {
    let checked = check_exactly_once(Seed::new(EXACT));
    assert!(
        checked.reached.has(Reach::Exact),
        "seed {EXACT} no longer reaches {:?}: keep a seed that does",
        Reach::Exact
    );
}

/// The seed of [`a_seed_whose_rows_only_the_source_held_passes`].
const SERVED_AGAIN: u64 = 14;

/// A seed whose run read rows from a source that forgets and did not land them: the source was
/// told nothing of them, so it serves them again to the next run, which lands them once.
#[test]
fn a_seed_whose_rows_only_the_source_held_passes() {
    let checked = check_exactly_once(Seed::new(SERVED_AGAIN));
    assert!(checked.reached.has(Reach::ServedAgain));
    // What the seed's timing line records beside its outcome.
    let recorded = checked.recorded();
    assert!(recorded["digest"].is_u64(), "{recorded:?}");
    assert!(
        recorded["simulated_ms"].as_f64().is_some_and(|ms| ms > 0.0),
        "{recorded:?}"
    );
    let drawn = Features::draw(&mut SplitMix64::new(SERVED_AGAIN));
    assert!(drawn.forgetting, "{drawn:?}");
    assert_eq!(recorded["features"], serde_json::to_value(drawn).unwrap());
}

/// A seed's attempts are measured, so the check cannot switch itself off: its timing line records
/// what the worst held beyond its charge and, where the connectors are placed apart, what its reads
/// hold.
#[test]
fn attempts_are_measured_in_process_over_the_network_and_in_played_processes() {
    for (seed, network, process) in [(0, false, false), (508, true, false), (1, false, true)] {
        let features = Features::draw(&mut SplitMix64::new(seed));
        assert_eq!((features.network, features.process), (network, process));
        let recorded = check_exactly_once(Seed::new(seed)).recorded();
        let bytes = |name: &str| recorded[name].as_u64().expect("every term is recorded");
        assert!(bytes("held_bytes") > 0, "{recorded:?}");
        assert_eq!(
            bytes("queued_bytes") > 0,
            network || process,
            "{recorded:?}"
        );
    }
}

/// The first seeds whose source churns a stream runs follow re-plan changed sets and pass, so the
/// churn cannot switch itself off.
#[test]
fn seeds_whose_source_churns_replan_changed_sets_and_pass() {
    let churning = (0..)
        .filter(|seed| {
            let mut rng = SplitMix64::new(*seed);
            let features = Features::draw(&mut rng);
            let workload = Workload::generate(&mut rng, features);
            features.churn && workload.streams.iter().any(|stream| stream.follows)
        })
        .take(8)
        .map(Seed::new);
    let checked = for_each_seed("churning", churning, Weight::One, check_exactly_once);
    let replanned = checked
        .iter()
        .filter(|checked| checked.reached.has(Reach::Replanned))
        .count();
    assert!(
        replanned > 0,
        "none of {} churning seeds re-planned",
        checked.len()
    );
}

/// Every seed whose streams list the columns they include, filter, rename or add one lands each
/// row the model keeps exactly once: a tenth as many seeds as the other sweeps run, each one that
/// transforms, past every seed they run, so the nightly's million seeds add a hundred thousand
/// transforming ones to theirs.
#[test]
fn seeds_whose_streams_transform_land_exactly_once_through_faults() {
    let transforming = picked(200, |seed| {
        let mut rng = SplitMix64::new(seed.value());
        let features = Features::draw(&mut rng);
        features.transform && {
            let workload = Workload::generate(&mut rng, features);
            workload.streams.iter().any(SimStream::reshapes)
        }
    });
    for_each_seed(
        "transforming",
        transforming,
        Weight::One,
        check_exactly_once,
    );
}
