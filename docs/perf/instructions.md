# Instruction and allocation counts

Every pull request counts what each hot path below takes per iteration, on the change and on the
base it merges into, and fails where a case takes more than 2% more instructions or allocations.
This record keeps the method, each case's counts when the gate began, and what was measured of
the gate. The counts of a change are in its CI run's summary; nothing reads a committed count.

## Cases

The cases are those of the `allocations` benches of the engine and of rdlt-sql whose names hold a
`/`.

| Case | One iteration |
|---|---|
| `passthrough/null_sink` | `bench::Passthrough::run` moving 8 batches of 8,192 rows from a replaying source to the null sink, within two cores: two runtime workers and two compute threads |
| `commit/1024` | `bench::Passthrough::run` moving one batch of one row from each of 1,024 partitions of a replaying source, committed once, at the end, into the reference in-memory destination, a store of its own each iteration, within the same two cores |
| `shred/nested`, `shred/with_arrays`, `shred/flat_narrow`, `shred/wide_200`, `shred/string_heavy`, `shred/array_form`, `shred/drift_json`, `shred/drift_scalar`, `shred/big_numbers` | shredding 1 MiB of the corpus in 1 MiB chunks on the calling thread |
| `shred/rows` | shredding 1 MiB of the nested corpus as a source's one call of `Emitter::rows` with its records pushes it, in 1 MiB chunks on the calling thread |
| `normalize/keyless/nested`, `normalize/keyless/with_arrays`, `normalize/keyed/with_arrays` | normalizing, to depth 8, keyless or as a merge keyed on `id`, the batches 1 MiB of the corpus shreds into |
| `normalize/dropped/with_arrays` | normalizing the `with_arrays` batches as `normalize/keyless/with_arrays` does, then dropping every tenth root row and pruning each child table of the rows whose parent went |
| `wide/arrow_1000` | `bench::Wide::run` of the wide bench's `arrow/1000`: 8 pushes of about 8 MiB of rows of a thousand of the passthrough workload's columns, from a replaying source to the null sink, within the same two cores |
| `ipc/roundtrip` | `rdlt_wire`'s `Encoder` and `Decoder` over one 8,192-row batch of the passthrough workload's columns: its schema and its frames encoded, then decoded |
| `json/check` | `bench::check_json` over a column of 8,192 escaped JSON values, the string-heavy corpus's rows |
| `lowering/append_text`, `lowering/merge_unique`, `lowering/merge_duplicates`, `lowering/history`, `lowering/changes`, `lowering/split_json`, `lowering/one_bad_value`, `lowering/one_dropped_row`, `lowering/temporal_widening` | preparing the lowering bench's batch of that name, of 8,192 rows, on the calling thread, as [lowering.md](lowering.md) describes it |
| `transform/include` | `bench::Transformed::run` of a stream including `email` alone, keyed by `id`, over a batch of 8,192 rows of an id, an email, an amount and a status: two of its four columns kept |
| `transform/mask` | `bench::Transformed::run` masking the email column of the same batch with an `HMAC-SHA256` |
| `sql/projection` | `bench::Transformed::run` of `SELECT id, lower(email) AS email, amount * 100 AS cents FROM input` over the same batch, its emails in mixed case |
| `sql/filter` | `bench::Transformed::run` of `SELECT * FROM input WHERE status <> 'test'` over the same batch, keeping nine rows in ten |

The cases that run the engine, the passthrough, commit and wide cases, fix their layout whatever
the host has: a count is the same on every machine only on one layout, so this is a measuring
fixture, not a deployment default; every timed workload still takes its layout from the host. The
shred bench's `sparse` corpus is not a case: it is `nested` with one row in ten thousand holding
one more key.

## Method

- `just instructions [base]` runs `cargo xtask instructions --base <base> --limit 2`, `base`
  `origin/main` unless given. It checks the base out in a temporary worktree outside the tree, so
  none of this tree's cargo configuration reaches the base's build, and builds the `allocations`
  benches of both trees side by side, in one `cargo bench` invocation each, as it builds them
  (the release profile: fat LTO, one codegen unit), each into its own target directory under
  `target/instructions`, since two checkouts sharing one would take each other's builds as their
  own, and both with the toolchain `rust-toolchain.toml` names. It then runs each case under
  `valgrind --tool=callgrind --fair-sched=yes` at one and at three iterations.
- A case's count is the difference of the two runs over two, so what the process does once,
  making the case's inputs among it, cancels out. Callgrind counts every thread, so work moved
  between the caller, the runtime and the compute pool still counts. Allocations come from the
  bench's `stats_alloc` counting allocator, in the same runs.
- A case fails when either count is more than 2% above the base's, unless a commit between the
  base and the change has an `Instructions-Accepted: <case>` trailer; a trailer naming no case of
  either tree fails the run. Under 50, one more is more than 2%, so such a count is held exactly.
  A case only one side has fails too, unless a trailer names it: a case added, or removed, or
  renamed, which a trailer accepts by naming both its names, as a renamed case may have grown. A
  tree whose benches list no case fails the run whatever its trailers say.
- In CI, a pull request's base is the first parent of the merge commit CI checks out, the commit
  the change merges into, and a push to `main` is compared with the commit before it.
- Linux only. CI installs the runner image's valgrind from Ubuntu's archive, unlocked
  (ADR 0048); the gate refuses one older than 3.22. Both trees run under the same valgrind, so
  its version moves both sides alike.
- The report, `target/instructions/report.md` and the CI job's summary, opens with both
  revisions, the toolchain, valgrind's version, the build profile, the load average, and how long
  building and counting took. Each run's callgrind output is kept in
  `target/instructions/{base,head}/callgrind/<case>.<iterations>.out`, for `callgrind_annotate`.

## Counts when the gate began

At `ebb7c848`, per iteration, under valgrind 3.25.1 and Rust 1.98.1; `passthrough/null_sink`'s
instructions move between runs of one tree, as below:

| Case | Instructions | Allocations |
|---|---:|---:|
| `ipc/roundtrip` | 2,150,799 | 153 |
| `normalize/keyed/with_arrays` | 22,506,381 | 225 |
| `normalize/keyless/nested` | 43,581,894 | 17,624 |
| `normalize/keyless/with_arrays` | 56,574,919 | 12,991 |
| `passthrough/null_sink` | 4,464,486 | 3,602 |
| `shred/flat_narrow` | 50,711,464 | 52 |
| `shred/nested` | 41,204,415 | 190 |
| `shred/string_heavy` | 35,802,719 | 4,830 |
| `shred/wide_200` | 47,633,638 | 1,851 |
| `shred/with_arrays` | 48,369,600 | 10,871 |

## Counts of the ground-truth cases

On `main` at `6365cc13` with the served bench's readings (`d2fc0f95`; the engine's code is
`main`'s), 2026-10-26, as `just instructions` counts them: the release build's `allocations`
bench under `valgrind --tool=callgrind --fair-sched=yes` at one and three iterations, valgrind
3.25.1 and Rust 1.98.1, per iteration.

| Case | Instructions | Allocations |
|---|---:|---:|
| `commit/1024` | 234,576,902 | 279,856 |
| `shred/rows` | 38,846,245 | 190 |
| `wide/arrow_1000` | 171,708,380 | 164,671 |
| `passthrough/null_sink` | 4,004,977 | 2,863 |

Where `commit/1024`'s instructions go, from callgrind's inclusive counts at three iterations less
one, over two: its 1,024 partitions' reads and writes 75.4 %; the coordinator's commit 12.3 %,
which holds turning the commit's state into records (`StateEntry::to_record`, 2.9 %), applying
the positions (`Positions::applied`, 4.2 %, each partition's state key parsed among it) and the
destination's commit (1.7 %). Encoding and decoding positions take at most the commit's 12.3 %,
under a quarter of the case.

## What was measured of it

On the change that added the gate (#77), on an Intel Core Ultra X7 358H, valgrind 3.25.1, Rust
1.98.1, the release profile. Counts do not depend on load, and the counting runs shared the
machine (one-minute loads up to 32.4); the durations started below a one-minute load of 1.0.

- **Repeatability.** The same tree against itself: every case but `passthrough/null_sink` read
  +0.00% in both counts in every run. That case's allocations read +0.00% too; its instructions
  read -0.36% to +0.28% over eight runs on four revisions of the change. What differs between
  runs is what follows the scheduler: glibc's malloc merging free chunks, rayon's and tokio's
  idle waiting, and how often the engine's futures are polled; the compute thread's own work
  counts alike. The gate cannot leave the waiting out, since the compute pool's jobs run inside
  rayon's loop, so the spread accepted for that case is 0.5%, against the 2% limit.
- **Sensitivity.** Against a tree that writes identity's floats in place, the tree that added the
  gate, which wrote each float into a buffer of its own first, failed exactly
  `normalize/keyless/nested` (+4.33% instructions, 104 → 17,624 allocations) and
  `normalize/keyless/with_arrays` (+2.31%, 256 → 12,991). Against a tree that skips the plain
  Int64 rounding scan, it failed exactly `passthrough/null_sink` (+66.06% instructions). Every
  other case stayed within.
- **Threads.** One run of `passthrough/null_sink` under `--separate-threads=yes` counted
  149,823,238 instructions on the main thread, 3,505,439 on the runtime worker and 796,563 on the
  compute thread.
- **Duration.** Locally, on cores 0-3 with four build jobs: 295 s (built in 258 s, counted in
  35 s) with both trees building from nothing, and 165 s (built in 129 s, counted in 35 s) with
  dependencies built and the workspace's crates rebuilt, as CI's warm runs are. In CI the job
  took 9.9 minutes from a cold cache (built in 482 s, counted in 57 s) beside its run's
  slowest other job, `test (macos-15)` at 17.8 minutes. Warm runs, which rebuild only the workspace's crates, are held to
  10 minutes and to the slowest other job.
