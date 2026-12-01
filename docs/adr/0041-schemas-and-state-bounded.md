# ADR 0041: Schemas and state bounded, in forms that always read back

Status: accepted, 2026-10-03.

## Context

ADR 0037 has the engine survive any connector, and asks that persistent state is never written
in a form its reader cannot read back. What a pipeline keeps from one push to the next, and from
one run to the next, puts both at risk:

- Stored forms their readers refuse. A table schema stored as derived JSON takes three levels of
  nesting a struct, and a JSON reader stops reading at 128, so a document nested 42 levels deep,
  within the limit of 64, would leave state no later run could open and a catalog no change could
  follow; a schema message read back at a fixed verifier depth stops a schema nested past about
  fifteen levels from crossing the wire. A record that reads a field it does not know as nothing,
  or a field with meaning added under one format number, is read as what it is not.
- Growth with no limit on the whole. Limits on one push alone let a table's columns and a
  struct's fields grow by thousands a push for as long as pushes come, a normalized stream add a
  child table for every array path, a writer keep a table writer open for every schema
  version, and the entries of partitions no plan names stay in state for good.
- State no message can carry. An open answers with all of a pipeline's state, a commit's request
  carries its changes, a plan's request a stream's positions. Cursors within their limit, long
  column names and abandoned partitions can grow state past what any of these can take, and a
  commit too large for its request fails at its send, as every later run's would.
- Recorded values taken on trust: a schema version of `u32::MAX` would wrap to "not created",
  and two tables recorded under one identifier would write into one table.
- A widen the destination refuses, retried unchanged, fails the load.

## Decision

- **A stored type nests no deeper however deep the type.** `LogicalType` and `Field` are stored as
  their nodes in preorder, as the wire sends them: a struct's node says how many fields follow, a
  list's is followed by its item's, a field's node carries its name and nullability. They are
  serialized without recursion and read with recursion bounded by the nesting limit, counting a
  top-level column as the first level; nodes left over, missing, half-named or of a field the
  reader does not know are refused. `TableSchema::new` refuses a schema nested deeper than the
  limit (`TypeError::TooDeep`), so every schema that exists is one every reader of state and of
  the files catalog reads back, and writing a record cannot fail. The wire's encoder verifies
  the schema message it reads back to the schema's own depth.
- **Persisted forms are versioned and strict.** Every persisted struct refuses a field it does not
  know, and no field defaults. A member that may hold nothing is written as `null` and required on
  read too: a record lacking it is refused, not read as holding nothing. State records are of
  format 7; the files destination's manifests and catalog versions carry a format, 2, and the
  merge key a SQL destination's staged segment records a format, 1, each checked on read. A record
  of another format is refused, as `state_invalid`, `manifest_invalid`, `catalog_invalid` or an
  internal error for a staged key: no reader of another format is kept, so a stream or table name
  the build refuses (ADR 0042) never reaches the engine from state.
- **A table is never wider than a schema.** A change that would make a table's columns, every
  nested field counted, more than the schema columns `EngineConfig::limits` derives from the
  memory budget (ADR 0039; 6,241 at the defaults) is refused as `table_columns_exceeded` before
  its records are reserved or the destination sees it; a struct column's union of fields counts.
  The metadata columns lowering adds are the engine's, and not counted. A table already wider
  takes batches that change nothing. Resolution finds a table's columns, and conversion a
  struct's fields, through an index.
- **What tables and state may grow to is configured, and derived from the budget.**
  `GrowthLimits`, on `EngineConfigBuilder::growth`, sets:

  | Limit | Default | What it holds |
  |---|---|---|
  | `child_tables` | 1024 | the child tables a normalized stream's table has, recorded and new |
  | `table_writers` | 128 | the table writers an attempt holds open, across its writers |

  - `EngineConfig::state_limit` is `state_bytes` of `EngineConfig::limits`, the one limit the
    host advertises for a message carrying state and the budget's control share holds (ADR
    0042), lowered where the operator's limits say: 16 MiB at the defaults, about 2 MiB at the
    least memory. Stored state, and a commit's request, are held to it as the host's scan counts
    what they hold decoded.
  - `EngineConfig::child_table_limit` is the lesser of `child_tables` and as many tables of a few
    columns, 4 KiB of records each, as that state holds.
  - A child table beyond it is refused as `child_tables_exceeded` before it is added. Wider
    child tables can pass the state limit first: a commit whose state would fit but for the
    records of the child tables state does not record yet is refused as
    `child_tables_exceeded` too, for their stream, before `state_bytes_exceeded` is considered.
- **Counters count, and recorded identifiers are distinct.** A table's schema version, and the
  changes an attempt counts, advance with checked arithmetic: a change past `u32::MAX` is
  `schema_version_exhausted`. A schema recorded at version 0 is `state_invalid`. Building an
  attempt's tables from state refuses an identifier recorded for two tables as `state_invalid`;
  a reset, which recovers a pipeline and so reads state it may not trust, forgets such a table's
  records and never drops it. A plan names new tables outside every recorded identifier.
- **Table writers retire.** A writer flushes and closes the table writers of a table's older versions
  when it writes a newer one, and holds at most its share of `table_writers` open, one at least,
  closing the one written longest ago; a batch of an older version reopens that version's table
  writer. An attempt runs no more writers than table writers. A served connection carries at most
  200 calls, and every open table writer is one, so an attempt holds at most 198 of a served
  destination's table writers open, and fewer where `table_writers` is lower, 128 by default (ADR
  0042).
- **Stored state stays what a message can carry.** The engine measures what an open's answer
  carrying the stored state holds decoded, as the host's scan counts it, from the records it opened
  on and each commit that lands, and a commit's request alike. A commit whose request, or whose
  state once landed, would pass the state limit is refused as `state_bytes_exceeded`, a
  non-retryable `Config` error, before any source hears of a position: one refusal, which the
  control plane's own commit-time check folded into (ADR 0042). A plan's request and a report of
  committed positions carry no more of a stream than an open's answer carrying its stored records. A
  commit is never split: its segments and positions land together or not at all. State past the
  limit, stored before the memory was lowered, takes a commit that does not grow it, so a pipeline
  whose limit fell keeps loading.
- **A plan never forgets a position; state pressure forgets done markers.** A partition a plan
  omits keeps its entry, running or `Done`: a plan may omit a partition for a moment, a listing
  that failed in part, and a partition planned again without its entry is read again from its
  beginning, its rows twice. A partition read to its end is recorded `Done`, which holds no
  cursor, and a plan naming it reads nothing from it. Each partition entry records the load
  whose commit wrote it. A commit that would otherwise be refused as `state_bytes_exceeded`
  deletes with it as few done markers as it needs, of partitions the latest plans of the
  phases the attempt's streams read do not name, the earliest recorded first; the run report
  names them, by stream, as `forgotten`, since a plan that names one again reads it again from
  its beginning:
  the latest 128 (`REPORTED_FORGOTTEN`), and a count of those before, so a run that forgets for
  ever keeps a bounded report.
  A partition that is not done is never forgotten: where state still does not fit, the commit
  is refused, and raising the budget or resetting the stream is the remedy (ADR 0031, ADR 0033).
- **A widen the destination refuses is routed aside.** The engine applies a change one table
  change a call, so a `schema_conflict` names the change it refused. A refused widen keeps its
  column as it is for the rest of the attempt, the column's own and no other: values it cannot
  hold go to a variant column, and a variant kept so leaves them to the JSON variant. Where the
  column's policy refuses variants, or the destination cannot add a column, the change is
  refused as `schema_change_unsupported`. A refused new column or table has its new names
  hashed. A child table keeps none of its root's columns from widening.

Rejected:
- **Reading stored JSON with no recursion limit**, on a stack grown as needed: a stored form that
  nests as deep as its type still lets one record cost the reader its depth in stack and time.
- **Checking each record reads back as it is written.** Every write would decode its record again.
  A schema that cannot be stored cannot be built, which holds for every writer.
- **Paging state at open, or splitting a commit across requests**: a protocol change for what a
  limit on the whole bounds, and a commit's atomicity given up.
- **Routing a table's columns to JSON beyond its width**: values of one column would change where
  they go in the middle of a stream, without a word.
- **Forgetting the positions of partitions a plan omits**, at an attempt's first plan, or the done
  ones whether or not state is pressed: a plan may omit a partition for a moment, a listing that
  failed in part, and a partition named again without its entry is read from its beginning, its
  rows twice. Keeping an entry for some number of plans would make the count state, written by
  every plan. Forgetting a cursor under pressure is rejected for the same reason.

## Consequences

- A document nested to the limit loads and opens again; one nested deeper is refused where it
  arrives. The wire carries schemas nested to the limit in frames too.
- State and files catalogs of another format are refused and must be cleared. State the engine
  reads but refuses, as a column recorded in a form no load writes, a reset with the stream's
  tables clears, and the next run loads the stream again from its beginning. A stream's reset
  reads the state it resets, so state no run reads, as state of another format, is cleared by a
  reset of the whole pipeline (ADR 0033): it deletes every record by its key, and drops every
  table the destination names as the pipeline's, and the next run loads every stream again. So
  is state that decodes but records a name the destination's rules do not give, which a run
  refuses alike. It refuses state a run reads as `reset_readable`, whose message names the stream
  reset: on such state it would drop the tables of a stream whose source cannot read again, which
  a stream reset refuses. The run's message names the pipeline reset, and the command line's hint
  for `state_invalid` names both, the stream's first.
- A stream whose table would pass the schema columns stops at its change, typed, until its table
  is reset or its policy discards new columns; more memory raises the limit.
- A normalized stream with more array paths than its child table limit stops, typed; at the least
  memory the limit is about 516.
- A writer may reopen a table writer: a table written by more partitions at once than the writer's
  share,
  or a batch lowered for a version a newer one has replaced.
- A pipeline whose state is honestly larger than its state limit stops at the commit that would
  pass it until memory or `state_bytes` is raised at both ends, or its streams are reset; one
  whose limit fell below its state keeps loading while its commits do not grow it. The
  cursor limit is derived for the partitions read at once, not for those state records: about a
  hundred partitions each holding a cursor as long as a cursor may be reach the limit, at the
  defaults and at the least memory alike.
- A source whose partitions keep being created and read to their end stays within its state
  limit: its oldest done markers go as new ones need room, the latest named in the report and
  the rest counted. A source says a bounded partition is finished by ending its read with data
  after its last checkpoint, and a full read finishes any partition so; the engine never infers
  it from a cursor. The reference files, memory and generator sources end a read that does not
  follow so; the files and generator sources, which
  checkpoint on demand, answer a barrier pending before the last push ahead of it, and the memory
  source, which checkpoints only where it chooses, is never sent one. A following read keeps its
  cursor. They read in full, so each cycle also clears the one before. The change source's
  snapshot partitions say they are done in their own cursors, and their entries go with their
  phase; the log's partitions never end. One whose partitions keep being created and end at a
  cursor in an incremental stream keeps every cursor and stops at `state_bytes_exceeded` until
  its stream is reset. Certification does not check that finished
  partitions end done: a read that ends at a checkpoint is also how a polled table is read.
- The simulation holds one to three table writers open in a quarter of its worlds, drawn apart
  from the rest of the seed, so writers close table writers.
- One measure, one limit and one refusal hold state: what an open's answer holds decoded, the
  advertised `state_bytes`, and `state_bytes_exceeded`. `GrowthLimits` sets no state limit of
  its own, and the code `state_exceeds_budget` is gone. Two tables recorded under one
  identifier are refused once, as the tables are read from state.
