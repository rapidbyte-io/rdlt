# ADR 0046: Values held, identified and timed exactly, whatever a source sends

Status: accepted, 2026-10-03.

## Context

ADR 0037 treats everything a connector sends as hostile. Values handled on trust break data
quietly, or fail whole streams on one row:

- An unseeded hash of a row's encoding, as XXH3-128 is, resists no chosen input: two binary values
  two bytes apart could share an id, so a history would skip the change between them and a child
  table take another root's rows. A Float32 hashed as its own shortest text rehashes every row
  when widened to Float64, and a history that hashes what the destination stored opens versions
  for values that did not change: JSON re-spelled, or a decimal whose scale grew.
- A source column may take the identifier of a metadata column its table does not have yet, such
  as `_rdlt_seq` while the stream appends; when the stream later merges or normalizes, the engine
  would name its own column the same, one column serving for two, and creating a generation would
  panic.
- A date widened into a zoned timestamp column placed at its midnight in the column's zone, while
  identity and history hashes read it as its midnight in UTC and each reference destination
  places it with arithmetic of its own, leaves a widened key's old child rows and opens a history
  version for an unchanged value. A key of `-0.0` sharing its row id with `0.0` is kept as another
  row by destinations comparing bit for bit.
- Arrow's temporal formatter panics on a zoned instant whose local time chrono cannot hold, and
  writes a Time64 of 2^32 seconds or more as an ordinary time of day. Dates held as Date64 divided
  toward zero where they become timestamps and floored where they become text disagree, a history
  change time held as Date64 multiplied into microseconds unchecked wraps, and a decimal beyond its
  declared precision widened, rescaled and rendered as it is changes.
- One value its column cannot hold, or one null or far change time, would fail the whole batch
  whatever the stream's policy, where a policy that discards asks to lose only its row or value.
- A history that takes change times as sent and closes versions at them without comparing
  anything ends a version before it began where a time is earlier than the version it replaces. A
  stream naming no change time would read a wall clock that may step back. Validity stored as text
  of varying width, as SQLite would store it, does not order as the instants do.
- Keys are refused when missing or null, but a NaN key, which equals nothing, would reach the
  destination; a change could flag its key unchanged; a normalized stream would identify rows
  lacking their key by one shared id.
- A declared schema that gains an array would add a child table under a frozen policy, and rows a
  reset or replan abandons would stay staged until the next session.

## Decision

- **A hashed identity is BLAKE3 of one canonical encoding.** A hash is BLAKE3's whole 256-bit
  output; 128 bits would give 64 bits of collision resistance, within reach of an attacker who
  writes both rows. Each kind hashes a tag of its own first: a merge stream's root by its key, a
  history version by its data. Every other normalized row is identified by its position, which
  no record author chooses (ADR 0009). Every name, text, byte string and number in the encoding
  carries its length in LEB128, so no encoding is a prefix of another. Numbers are one kind, by
  value: integers, decimals without trailing zeros, JSON numbers by their exact value and floats
  by the shortest text of the 64-bit float they are or widen to, so a widening changes no hash
  while two floats never share one. A Date64 is the day it is within. Hashes are stored, so
  recorded digests of every type and encoding hold the encoding. The engine writes a Float32
  into JSON, and as text where a destination stores it as text, as the 64-bit float it widens
  to, so its text is that of the column it widens to.
- **A history version is hashed by the values its table holds**, each data column converted to
  its logical type before it is lowered: JSON by the values it renders, decimals by their value,
  floats as above, however the destination stores them.
- **Every metadata column has one identifier under a destination's rules**, assigned once in a
  fixed order whatever a table's mode, and no source column takes one. A source column whose
  name, folded and cleaned as the rules make it, is a metadata column's is refused,
  `column_name_reserved`, when it is named: at planning for a key, or at its first batch. A
  name map in state that names a source column as a metadata column is `state_invalid`, and a
  table view checks its columns are distinct when it is built. A table rdlt wrote is loaded as a
  source only once its `_rdlt_` columns are renamed or left out at the source.
- **Temporal values are rendered and converted exactly over every type's whole range.** The
  engine renders every date, time of day, duration and timestamp, as Arrow renders those chrono
  holds: a zoned instant at its zone's offset where chrono holds it and its time there at an
  offset of whole minutes, and in UTC with `Z` otherwise. Only a `Date64`, a date where Arrow
  adds a time, a zero duration, `PT0S` where Arrow writes `P0D`, and a zoned instant whose offset
  has seconds (Asia/Kolkata before 1941), in UTC where Arrow rounds the offset to the minute and
  names another instant, are rendered otherwise.
  A Date64 is the day it is within everywhere, a struct's and a list's included, and one a
  Date32 cannot hold is refused. A change time becomes microseconds by a checked conversion of
  the engine's own: a date's midnight, and an instant between two microseconds the earlier. A
  decimal beyond its declared precision is no value of its type and is refused.
- **Every temporal widening goes through one conversion, `rdlt_connector::instants`.** It says
  what each temporal value denotes, and widens keeping each value the instant, time of day or
  duration it was: a date is its midnight in UTC in a timestamp column of any zone, as a change
  time is, and a timestamp's count from the epoch never moves under a zone, a zoned instant
  never becoming a wall-clock time. The engine's conversions, identity, change times, the
  reference destinations and the test oracle all use it, and the zone arithmetic each kept is
  gone.
- **A widening keeps every value, wherever it is held.** The files destination writes every
  float into JSON lines as the shortest text of the 64-bit float it is or widens to, as the
  engine writes floats into JSON: a line written before its column widened reads back the
  value it held. Three tests hold the rule, over every temporal type, unit and zone and every
  numeric and decimal type, for every pair the lattice joins:
  - a property test of the engine: each value's widening is the same value, its row id and
    history hash the same;
  - a test of each in-process destination, memory, SQLite and the files destination's JSON
    lines and Arrow files, and of the memory destination storing floats and decimals as text:
    what a column held, read as the type state records for it, reads back as the same value once
    the column widened, in place, to the type the lattice joins, or into a variant; a date's
    text a column widened in place to timestamps keeps reads as its midnight in UTC;
  - `D-SCHEMA`, which widens a column of each pair of kinds a destination declares it stores
    and widens in place, holding the narrower type's edges, and requires every value back
    exactly.
- **A value its column cannot hold follows the column's schema policy, row by row.** The
  policies that decide a value that would change the schema decide one no type of the column
  holds, and a change time no version can begin at: Evolve and Freeze refuse the batch with a
  typed error (`value_unrepresentable`, `change_time_invalid`, `change_time_null`);
  DiscardRow drops the row, its child rows with it in a normalized stream; DiscardValue nulls
  the value, and a version whose change time it nulls begins when its batch arrived. Each is
  counted, a value refused on two counts once. A value is found refused by converting halves of
  its column, and the halves of a half that fails, down to its row alone, once its batch's
  conversion failed, in a column whose policy discards; a column whose every value converts is
  converted once, and lowered as the check converted it. What a null row of a struct or a list
  holds beneath it is no value: decoding nulls or drops it before anything converts, checks or
  counts it.
- **A version never ends before it begins.** A history destination begins a version when its
  change says, or at the latest instant its key's versions already hold where that is later: the
  latest start or end of the key's versions in the table, and of the versions the commit opened
  before it, in sequence order. A version whose successor said an earlier time spans no time and
  is kept, in sequence; a key opened again as of before its deletion begins where it was
  deleted. The SQL planner, the Arrow merge and the simulation follow the rule, and
  `D-HIST` requires it of every history destination. A stream naming no change time begins its
  versions by a load clock read from the engine's environment that never reads earlier than the
  load's start or an earlier reading. Each time the engine stamps on a row (a load's start,
  a deletion's time, a version's start) is exact before the epoch, the earlier microsecond
  between two, and refused beyond what microseconds hold. Where a destination stores no
  timestamps, validity is the microseconds since the epoch, which order as the instants do; a
  history stream into a destination storing neither timestamps nor 64-bit integers is refused,
  `history_validity_unsupported`.
- **No row is matched or identified by a key that cannot match.** Every keyed table, merge,
  history and a normalized stream's identity key alike, refuses before any destination sees
  the rows a key column the batch lacks (`merge_key_missing`), a null (`merge_key_null`) and a
  NaN at any depth and in any encoding (`merge_key_nan`), and a change flagging a key column
  unchanged (`merge_key_unchanged`). Identity has no encoding for a missing key. Keys compare as
  floating-point numbers do: a negative zero in a key column, at any depth and in any encoding,
  becomes the zero it equals before rows are identified, compacted or seen by a destination,
  the only value a key column is changed in.
- **A declared array is taken as given only while its stream's table is created**, or where
  state records its table; after that a new one is a change its column's policy decides: a
  frozen stream refuses it when planned (`schema_frozen`), one that discards drops its rows. A
  declared schema creates the child table of each array it holds within depth with the stream's
  table, as it creates the table's columns, so state records the table though no row has
  brought an item yet; an array deeper than the stream normalizes is stored whole and has none.
- **A commit removes the staging of the segments the load abandoned since the last one**
  (`CommitMeta::abandoned`, field 10 of the wire's commit message), which is never among those it
  publishes.
  `D-DISCARD` requires that a segment a commit abandons is never published after.
- **Identifier case is documented as folded**: `Lower` and `Upper` are Unicode's lower- and
  upper-case mappings and no further fold. A destination whose identifiers compare alike more
  widely declares narrower characters, and `D-NAMES` writes pairs of names the declared rules
  keep apart though they compare alike by ASCII case, case folding, normalization or
  compatibility, and requires both back: every character Unicode's simple or full case folding
  makes alike with another beside it, gathered into names by the equalities that make them
  alike, so a destination comparing by any one of them meets a pair alike. The foldings are
  read from one source each pinned by the lockfile, `regex-syntax` for the simple folding of
  Unicode 16.0 and `unicase` for the full, so the clause is the same whatever Unicode the
  toolchain knows. SQLite already refuses a name holding an ASCII
  upper-case letter and resolves every name without case before use (ADR 0049), so its owner
  and clash checks compare names as SQLite does.

## Consequences

- Stored ids, row hashes, the recorded identity vectors and the JSON text of Float32 values,
  and their text where a destination stores them as text, change, once. Ids take 32 bytes,
  which the cost of metadata and lineage columns counts.
- Source columns named exactly as a metadata column fail a stream that loaded them before, which
  needs its source column renamed or its state reset.
- A history destination, third parties' included, must begin versions no earlier than its key's
  latest instant to pass `D-HIST`, and remove abandoned staging to pass `D-DISCARD`. SQLite users
  read validity as integers.
- A discard policy discards values out of range as it discards type changes; a stream that
  relied on such a value failing must use Evolve or Freeze.
- Per-row discards convert a failing batch's rows one at a time, which costs time in proportion
  to the batch on that path only; measured, they hold no more than the column's charge.
- A change time far in the future is taken: effective-dated changes are legitimate, and a
  forged one only freezes the timeline of the key its own source writes, whose values that
  source decides anyway. Later versions of such a key begin at that time, spanning none, until
  it passes.
