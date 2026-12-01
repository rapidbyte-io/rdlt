# ADR 0012: A typed simulation over every type and encoding

Status: accepted, 2026-09-25.

## Context

A green simulation must mean the engine is solid. A simulation that checks exactly-once delivery
through faults, crashes, fencing and concurrent runs over a few plain Arrow types, comparing rows
as JSON, is blind to types, and property tests that draw every type and encoding (ADR 0011) check
single components only. So the simulation draws every type and encoding, and its oracle reads
every stored cell by type.

## Decision

- **A shared test kit.** `rdlt-testkit` holds the drawn Arrow data, the exact value model (`Canon`)
  and the cell decoder that ADR 0011's differentials use. Property tests shrink its strategies; the
  simulation draws from the same strategies seeded by its own seed (`draw::draw`), so every draw is
  a pure function of the seed. It depends on `rdlt-connector`, and, for its `fake` feature, on
  `rdlt-wire`: a connector that answers the handshake and then breaks the protocol, served over any
  transport, which `rdlt-host`'s tests and the simulation meet. No production crate depends on it.
- **The simulation draws every type in every encoding.** Drift columns take any logical type in
  any encoding a source may send, nested up to three levels (objects in arrays, arrays in arrays),
  change to a type the lattice joins them with or to another, and hold edge values: full ranges,
  NaN and infinities, empty and Unicode text, empty lists, nulls at every level. Values stay
  within what every finer unit holds, so a phase converges rather than being refused; ADR 0011's
  differential covers the refusals. JSON streams draw the types JSON holds. Sources may send each
  batch as a slice of a larger one.
- **Swarm testing.** Each seed turns a random subset of features on: drift, nesting depth,
  encodings, JSON pushes, normalizing, sliced batches, faults, disruptions and narrow
  destinations; one seed in eight turns every feature on.
- **Each way a stream is read is drawn on its own.** How each phase reads a stream, whether its
  partitions end, whether its reads end on a checkpoint and how it is written are drawn apart from
  one another; what a read ends on otherwise, rows after a checkpoint or no checkpoint at all, the
  source notes as the read ends, and a read that ends on rows after a checkpoint counts only where
  the engine refused no read of the stream in its attempt. A sweep of 2 500 seeds or more, each
  pull-request and nightly shard and `just ci`'s, fails, naming each, where its checks held none of
  a listed combination, which it misses after a change to the draws about once in two hundred
  thousand, or none of a stream switched part way each way (ADR 0024): written anew either way,
  which it reaches about 60 times each way, at least 26 and 28 times as the seeds replayed to
  measure it bound it, and read incrementally, replaced, appended or merged, which it reaches about
  49, 25 and 38 times, at least 31, 15 and 16 times as they bound it, so that it misses one under
  once in a million. A stream refused `cursor_missing` where its rows read again would not hold, so
  that the phase stops short (ADR 0024), counts its combination as held, its first phase held
  exactly and the stopped one at most, as the stop decides: else only the streams whose rows hold
  when read again would reach it. A sweep of 1 000 seeds, where the rarest is reached about five
  times and a change to the draws would miss one about once in 95, is not held to them. The draws
  are tied only where the engine refuses a combination or the model cannot hold it, each tie named
  with its reason beside the list:
  - a stream that replaces its table is read in full in every phase, as the engine refuses replace
    with an incremental read;
  - a stream whose rows arrive as runs follow it is read incrementally in every phase, and where
    its partitions end, its reads end on a checkpoint: a full read, or a read finishing a partition
    on rows, would end at the rows that had arrived, where the model holds each to every row of its
    phase;
  - an incremental read of a partition that never ends, of a stream that checkpoints on demand,
    never ends on rows after a checkpoint, but checkpoints nowhere and is refused: the engine asks
    where it checkpoints, so which rows the next read reads again is not the model's to place;
  - each partition of a stream whose first incremental reads leave the rows after their last
    checkpoint to the next read holds two or more whole checkpoint groups, so the rows left are one
    group, read again in the batches of the phase that first held them; and a bounded partition a
    first read ending on rows finished does not grow, as it is done;
  - a stream written anew or read incrementally part way is never reset, and one a reset raced is
    switched no more, as the model follows its full reads in the order they completed, which a
    reset with its tables would cut short; and one written anew in its first phase counts toward
    no combination, as that phase did not hold it as its combination writes it;
  - a stream drawn to be written anew is not read incrementally part way, as the model follows one
    switch of a stream; one appended or merged is read so in its last phase alone, as its first
    holds it as its combination reads it, which an incremental read taking a full read on would
    not; and one is read so only where its partitions end or, outside a streaming world, its reads
    end on a checkpoint, as its source decides where a read checkpoints by the phase's read, and a
    following run would follow its partitions without end, beyond the places its configuration
    leaves.
- **The oracle reads every cell by type.** The destination keeps each stored row's Arrow data. For
  every row the model expects, as often as the model expects it, the oracle requires each source
  value in exactly one of its column's own and variant columns, whose type holds the value's
  type, stored as the destination's capabilities say, and reading back to exactly the value sent,
  converted as the column's type converts it. A null must stay null. Identifiers follow the
  destination's rules, and every column a stored row has is named, or metadata. A column whose
  values only ever arrived at one type must be exactly that type, in its own column: a column's
  type holding its values is not enough, as `Json` holds every value. Every batch through one
  table writer must have one schema, as a table writer serves one version. Normalized streams' child tables
  are checked at any depth, each row matched to its parent through its lineage ids. A stream
  appended from full reads holds a copy for each read completed, and no stream's full read
  completes more often in a phase than its pipeline's runs started there, nor, on a seed with
  neither faults nor disruptions, less often than they succeeded, as a run reads each of its
  streams in full once at most, whatever its attempts, but once more where a reset races a run,
  ending the read it had completed, which it reads anew. Where no run was disrupted and no fault
  injected, the runs' reports must count exactly the rows each stream's tables took as the
  destination published them, a report's receipts the rows of its streams, and the rows and values
  the policy discarded, and on every other seed no more discarded. A receipt counts the bytes the
  destination holds of the rows it publishes.
- **Each write goes through a table writer of the schema version it was lowered for.** A table writer's
  `TableRef` names the version of the batches it writes, as the contract's "the schema version
  writes follow" asks, even across a schema change within an attempt; a flush reaches only the
  table writers written since the last, so older versions' table writers cost nothing more.
- **Written batches name what a lowered column holds.** A text column of dates looks like any
  text column, and state records only a commit's newest schema, so each column stored as another
  type names its logical type in the field metadata key `rdlt:logical_type`
  (`LOGICAL_TYPE_KEY`), as JSON; `Field::lowered_from` reads it.
- **A partition's end is decided by the rows it received.** A read whose rows after its last
  checkpoint are all discarded still counts its discards, and an incremental partition so read is
  marked done, so the next run does not read and discard its rows again.

## Consequences

- The test job runs 20 seeds of each sweep, in the dev profile, on Linux and macOS, macOS's only
  simulation; the pull request's shards run 100 000 seeds of each in the simulation's profile and
  the nightly a million. How fast the simulation checks seeds is recorded in
  [docs/perf/sim.md](../perf/sim.md).
- A failed run's report may miss a commit whose response its last attempt lost; a later attempt of
  the same run would have credited it. Discard counts are therefore checked exactly only on seeds
  without faults or disruptions, and bounded on the rest.
- JSON streams mostly push finite floats, so a column of them keeps one inferred type the oracle can
  check; one in four also pushes floats JSON cannot hold, by name.
- Draws fix the settings proptest otherwise reads from `PROPTEST_*` variables, so a seed replays
  alike wherever it runs.
- A child row's id is its own position, which no other row the pipeline loads shares (ADR 0009),
  so the oracle matches each child row to its parent row through its lineage ids.
- A text column widened in place keeps the text of its older type: dates stay `YYYY-MM-DD` in a
  column since widened to timestamps. Each row's `rdlt:logical_type` says which.
- Every policy and setting, hints and odd schema sequences are ADR 0013's; faults beyond
  connector calls, multi-threaded runs, replay and the simulation's own coverage ADR 0014's.
