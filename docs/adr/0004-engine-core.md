# ADR 0004: Engine core

Status: accepted, 2026-09-23.

## Context

The engine runs a pipeline in process: planning, segments, barriers, the commit coordinator,
fencing, the memory budget, writers, write modes, schemas, retries and reports. It delivers every
stream exactly once through failed attempts, lost answers, crashes and concurrent runs, and what
a run reports and tells must show what it did without changing what it does.

## Decision

- **API.** `Engine::new(EngineConfig, Arc<dyn Env>)` and `Engine::run(PipelinePlan, source,
  destination) -> RunHandle`. The handle is a future; `control()` returns a `RunControl` that stops
  the run after committing or at once, and dropping the handle cancels every task the run started.
  `Engine::check(plan, source, destination) -> Catalog` makes the checks a run's start makes, and
  the connectors' own, before anything is read; it opens no session, so no run of the pipeline is
  fenced.
- **A run tells what happens as it happens.** `Env::observe` is told each `Event`, numbered by its
  place among the run's events, from 1 and with no gap, where it becomes true: an attempt started, a
  commit landed with its counts, phases, discards by table, column and reason, and its report's
  outcome, a lost commit credited, a schema change the destination applied, a retention reset,
  partitions forgotten, a retry of the attempt or of a commit sent again in place with its error and
  delay, and the run's end. `SystemEnv::with_observer` hands them to the embedder's function; an
  environment that observes nothing (`Env::observes`) has no event built for it. The engine calls
  the observer on its own tasks, outside the locks of its state, and holds no event for it, so
  nothing waits outside the memory budget. A run's events are told one at a time under a lock of
  their own, which the run's end closes: a task the end left running tells nothing after it, and
  nothing it notes changes the status then. The observer must not block, panic or call into the run,
  and hands each event to a channel. A panic fails the attempt it was told in, as any panic of the
  engine's tasks does; one told between attempts or at the run's end reaches the task awaiting the
  run. Each list an event holds names its first 128 entries and counts the rest, and every text a
  connector chose is shown as error reports show it. Export is the embedder's: the engine renders no
  metrics.
- **A run's status can be pulled.** `RunHandle::status()` never waits. It names what the run is in
  the middle of and since when (opening, reading, a commit's barrier, flush, commit with how many
  times it was sent, or report, backing off until its next attempt, stopping, ended), its partitions
  reading, waiting for a slot and ended, the one quiet longest and since when, the oldest wait for
  room in each share of the budget and the bytes each share holds, each writer's call into the
  destination in flight and its writes queued, each stream's last landed commit, lag and retention
  headroom, and the report so far, assembled as the run's end assembles it. The run writes it at
  attempt and commit-step boundaries; a partition's stamp and a writer's call are relaxed atomic
  stores, around each destination call and each message a partition sends but its writes. Its times
  are the run's start on the wall clock and the monotonic time since.
- **Cores.** A `Cores` is the count of cores a run may use. The compute pool gets a thread for
  each, through `RayonPool::try_new`, and nothing else sizes a pool. A process that builds its own
  tokio runtime gives it `Cores::runtime_workers`: half the cores, rounded down, and two at least
  where there are two, since one worker runs the engine's per-row work and every writer's writes
  alone. The pool's threads overlap the workers' cores: the workers run the per-row work and the
  writes, the pool shreds and lowers, and with a thread a core the pool can take every core the
  workers leave idle, which JSON workloads need. A run of plain Arrow leaves the pool's threads
  asleep: its cuts and lowerings read and write no value, so they run on the partition's task
  (ADR 0008), and only a load's first lowering, which builds its constant columns, reaches the
  pool. The runtime does not grow to match: more workers slow a run of one partition
  (`docs/perf/passthrough.md`). `Cores::try_from_host` and `SystemEnv::try_from_host` take the
  cores the process may run on (its affinity mask and cgroup quota honoured); an embedder that
  fixes a count passes `Cores::new` to `SystemEnv::try_new`. `Env::cores` returns the count, and writers default to one per core. The
  engine reads the host's cores in `Cores::try_from_host` and nowhere else (clippy bans
  `available_parallelism` in the rest of `rdlt-engine`), and the simulation declares a fixed
  count, so a simulated run sizes itself alike on every machine.
- **One table writer per table per writer.** A writer opens a table writer for a table when it
  first writes to the table, since normalized streams add child tables as their rows arrive. Each
  attempt routes a partition's batches for a table to writer `(place + table) mod writers`, the
  place being the partition's index in the attempt, so as many partitions as writers take a writer
  each. A partition read again takes its ended read's place, and a new one a place whose seals
  all committed, so a run that reads for ever tracks no more partitions than its plans name at
  once. A partition writes a table through one writer since spreading its writes over more
  reaches nothing: on the production path four partitions through four writers, the most one partition spread over four
  writers could reach, move 0.98 times what one partition moves
  ([docs/perf/campaign.md](../perf/campaign.md), "Spilling a hot partition's writes to writers with
  room"). No order rests on the writer: merges, histories, change streams and child tables decide
  by each row's sequence, never by the order rows were staged in.
- **Barriers wait only for partitions that are reading.** A partition waiting for a read slot, or
  already ended, owes no answer, so many queued partitions never make every commit wait out
  `barrier_wait`.
- **Rows stay due until they commit.** A commit subtracts only the rows it published from the
  pending counts, so rows whose barrier went unanswered make the next commit due as soon as they
  seal, even with a rows-only policy.
- **End of partition.** A partition that reads to its end seals with its last cursor, so an
  incremental read resumes past it next run. Rows after the last checkpoint, written, filtered
  out or ignored, have no cursor that resumes past them. A full read seals them with its end, as
  every read of a bounded partition does, and committing them marks the partition `Done`. Any
  other read of an unbounded partition leaves them to its next read, from its last checkpoint.
  A stream that plans no partitions reads one unbounded partition (`Partition::single`), so each
  incremental run reads a source polled from a cursor again; a partition a source declares is
  bounded unless it says otherwise. An incremental read of an unbounded partition that pushes
  rows and no checkpoint after any fails, coded `checkpoint_missing`, since none of them could
  land; one that pushes nothing ends cleanly. A partition that read nothing and never
  checkpointed records no position, so a stream that starts empty still loads rows added later.
  Marking it `Done` always would stop incremental streams from ever growing.
- **No read passes over a partition that never ends.** A read that is not full plans each partition
  from its committed position: a cursor resumes it, no position starts it from its beginning, and
  `Done` passes over a bounded one, which has no more rows. A partition is `Done` only where a read
  finished it on rows with no checkpoint after them, as a full read of any partition and any read
  of a bounded one do, so no cursor resumes it. Where its source says it never ends, reading it
  from before those rows would land them twice, and passing over it would miss every row it gains,
  so a read that is not full fails, a Config error coded `cursor_missing`, as `plan_mode_invalid`
  refuses a read mode the stream cannot take, as each run plans the stream and as a following run
  plans it again. The error says what state shows and no more: a read finished the partition on
  rows with no checkpoint after them, whether it checkpointed before them or never, and the source
  says it never ends, which a source that changes a partition's kind meets too. It names the
  stream, the partition where the source declared it, and the read by its mode. A full read that
  ends on a checkpoint mends it, and the stream can go on being read in full. A reset with its
  tables mends it for a source that checkpoints: each read that is not full then lands the rows
  before its last checkpoint and leaves those after it to the next, so every row lands only where
  the source ends each such read on a checkpoint, and an incremental read fails
  `checkpoint_missing` where the source never checkpoints. The error orders the two that way. A
  source whose reads that finish a partition end on a checkpoint never meets it: a full read's,
  and any read's of a partition its source said ends.
- **Full reads are cycles.** A `full` read records its generation, and where its rows land, when it
  first commits and deletes the previous cycle's partition entries; its last commit records it as
  `completed`. Each run remembers the cycle it started or resumed per stream, and state keeps the
  stream's sixteen most recently completed cycles, so a retry after a landed final commit (a lost
  response, a failed acknowledgement) does not read the stream again, even when another run
  completed or began a cycle in between. Without this, `full` + `append` would append a second copy.
  A new cycle draws a generation of its own, never one a run remembers, so no generation holds the
  rows of a cycle that is over; an attempt of a `replace` stream that fails before its first commit
  leaves the generation it created hidden, as a cycle a changed plan ends does (below).
  `TableRef` carries the generation `replace` writes fill, and the contract has
  `StateKey::Completed`.
- **A cycle's positions are where it fills.** A `replace` cycle's rows land in its generation,
  hidden until the cycle completes and swaps it in, and any other cycle's in the stream's table, so
  the positions of a cycle in progress describe that place alone, and those of the copy the table
  held went with the cycle's first commit. State records which place with the cycle (`Fills`), and
  a run whose plan changed since the cycle began treats it as follows.
  - A full read resumes the cycle, whichever run started it, only where it fills the same place.
    Otherwise it starts a new cycle from the beginning, whose first commit records it and deletes
    the old cycle's positions. What the old cycle put in the table stays there; its generation
    stays hidden until the table's next swap or drop, as the contract removes a generation no
    other way.
  - A read that is not full resumes the positions of a cycle that filled the table, which say what
    the table holds, and the attempt's first commit ends the cycle, whichever stream's rows it
    carries, as a new cycle's first commit records it. A later full read then starts from the
    beginning, rather than resuming from where the incremental reads left the positions. An attempt
    that commits nothing leaves the cycle as it was, its positions with it.
  - A read that is not full of a stream whose cycle fills a generation fails, a Config error coded
    `cursor_missing`: resuming from the cycle's positions would leave the rows before them in a
    generation nothing completes, and reading from the beginning would land the rows of the copy
    the table holds again. It names the stream and the read by its mode. Completing the full read,
    replacing the table, mends it, as does a reset with its tables for a source that checkpoints,
    as above.
  - A failure no retry mends that is known before any table is prepared changes no table. A stream
    the checks refuse fails the run before any stream is planned. Once every plan has arrived, and
    before any table is prepared, the run fails, in this order, on: the partitions the streams read
    at once past their limit; the first read in plan order refused as configured, or whose plan
    failed with an error no retry mends, which is any its source answers but a transient or
    rate-limited one, and the engine's refusal of a plan (`plan_invalid`, `phase_unexpected`); the
    first load in plan order its table's record refuses (`table_key_mismatch` and the other
    mismatches of how a table sequences and matches its rows); and the first stream in plan order
    whose table, or a change preparing it makes, is refused. Every stream's table is added and
    every change its declared schema makes, of its table and its child tables, resolved before
    any is applied, so a key column naming refuses, a declared schema its policy or the
    destination's capabilities refuse (`schema_frozen`, `schema_change_unsupported`), and a child
    table or a column past its limit (`child_tables_exceeded`, `table_columns_exceeded`) change no
    table.
  - Two kinds of failure come once the tables of the streams before it are prepared. A plan its
    source fails transiently or rate-limited, or whose wait the engine ends (`deadline_exceeded`),
    fails the attempt once its own table is prepared too: the retry prepares the same tables, so
    the order is decided, not owed. And what the destination answers as it applies a change is
    known only once the change is sent: its own failures, and its refusal of a widening it
    declares, after which the column takes a variant, or the change is refused
    `schema_change_unsupported` where the destination cannot add one.
  - Without this a cycle begun in one mode and resumed in another loses rows: `replace` resumed as
    `append` or `merge` leaves the rows it committed in a generation nothing completes, and
    `append` or `merge` resumed as `replace` swaps in a generation missing them. `specs/cycles.qnt`
    models the rule (ADR 0052).
- **Every commit is keyed and expects the key landed before it.** A commit's key is its
  session's epoch and its place among the session's commits, from 1, and it names `after`, the
  key it expects the destination to hold landed: the open's landed key for a session's first
  commit, the commit before it for the rest. The destination keeps the landed key with its time,
  rows and bytes in the pipeline's fence row, which every commit reads under its write lock, and
  answers by one decision (`rdlt_connector::answer`): the landed key with its receipt, publishing
  nothing; a commit of another epoch fenced; one whose `after` is not the landed key fenced and
  coded `commit_stale`, publishing nothing; the rest applied, writing their key in the same
  transaction (clause `D-LANDED`). The open returns the landed key's receipt, so a run credits a
  commit whose answer was lost to the attempt that made it as the next open finds its key
  landed, before the attempt that opened reads anything, and the report and the run's status
  match what the destination published; an attempt is named in the report by its epoch.
- **A commit the destination answers transiently is sent again in place.** A try the
  destination's connector answers `Transient` or `RateLimited`, with none of the host's codes, is
  sent again on the same session: the same commit, by the same key and expecting the same key
  landed. It is tried as many times at most as the run makes attempts, each wait drawn as the
  run's backoff draws it, a rate limit's own wait held to the policy's delays, and the session
  locked for each try alone, so table writers open and schema changes apply between tries; partitions
  read on, and what they seal waits for the next commit. A lost connection, the host's deadline or
  the engine's wait for the call, a fence and a permanent error end the attempt, as does the last
  try: one session owns one connection, and after such an end nothing tells whether the commit
  applied, so the next open credits it by its landed key. A try answered transiently may still
  land later: the key landed answers its retry, and `after` refuses it once a later commit landed
  (clause `D-RETRY`). Without progress a commit is sent at most the square of the attempts, 25
  times at the default policy. The wait races the attempt's cancel, which ends the attempt, then a
  stop after commit, which ends it with the commit's error, so the run ends stopped as when a stop
  meets the wait between attempts. Once another task's failure cancels the attempt, a commit in
  flight has the close wait (60 s by default) to answer: one that lands then is in the report
  though no attempt may follow to find it landed, as when a refusal ends the run for good, and one
  that hangs ends the attempt at that wait rather than the connector wait; the commit's reports
  race the cancel. A landed commit goes uncounted only where its attempt ended without hearing it
  land and no later attempt opened to find it landed: in a run stopped at once (`StopMode::Now`),
  which opens nothing after, where it answered past the close wait, where the last try the retry
  policy allows was answered transiently though the commit landed (at one attempt, or on the
  run's last), or where its answer was lost.
- **The report's counters are written, never read.** What a run waited for and spent its time on
  is counted as it happens and summed into its report; no decision of the engine reads a
  counter, an event or a status, so measuring a run never changes what it does.
- **The budget is charged before a push enters its partition channel.** The contract's
  `admitted_partition_channel` waits for admission of each push's bytes, so data a source has
  handed over but the engine has not read stays within the budget.
- **One table per stream.** A stream's table is named after the stream, so a plan whose streams
  would share a table is refused.
- **The lattice never rounds.** `Int64 ∨ Float` joins to `Json`: `Float64` holds integers exactly
  only up to 2^53. `Int8`, `Int16` and `Int32` still join floats as `Float64`.
- **Tests fail instead of hanging.** Engine tests run on tokio's paused clock with time limits,
  and mutation testing uses a nextest profile whose time limits end a test still running long
  past what it takes unmutated, so a mutant that makes the engine spin fails its tests rather
  than timing out. The simulation suite builds with a `sim` profile (optimised, without
  release's fat LTO and single codegen unit, and with overflow checks and debug assertions
  kept); [docs/perf/sim.md](../perf/sim.md) records how fast it runs.
- **Reports** add `peak_memory`, the most of the memory budget the run reserved at once across
  all its shares, and `counters.kept_peak`, the most its reads kept at once beside their events,
  so budget accounting is observable.

## Consequences

The simulation oracle checks every stream mode through faults, crashes, stops and concurrent
runs. A bounded partition that ends with rows after its last checkpoint is read once, its rows
after the checkpoint sealed with its end. A partition that never ends, as a stream's one
partition by default, is read again by the next incremental run from its last checkpoint, so its
rows after that checkpoint are never lost, and its source checkpoints after its last row to land
it. In a following run, a stream that plans
no partitions holds one of the places followed unbounded reads have (ADR 0031).
