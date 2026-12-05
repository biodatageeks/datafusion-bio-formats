## Context

Almost every provider declares `Inexact` pushdown: DataFusion keeps its own filter above the
scan. A scan that passes too many rows is therefore only slower; a scan that drops a row the
predicate keeps is a silent wrong answer. Today each format decides row by row with its own
code, on the raw record, before the values are converted for output.

| Concern | Today | Copies |
|---|---|---|
| Predicate evaluation | hand-written per format, or `core::record_filter` over an accessor | GFF, GTF, pairs + core |
| Region from filters | `core::genomic_filter`, plus a pairs copy | 2 |
| Index query construction | `build_noodles_region` (format a string, parse it back) | 6 |
| Index loading | by file suffix in some crates, always tabix in others | per crate |
| Sub-region ownership | inline `start` checks in each indexed reader; missing in CRAM | per crate |
| Conformance test | GFF and GTF only (since #282) | 2 |

### Parsing flow: today and proposed

```mermaid
flowchart TB
  subgraph NOW["Today: decided per record, in each format crate"]
    direction TB
    A0["Indexed scan only<br/>chrom, start, end filters become index regions"] --> A1["Read record<br/>index query, ownership check"] --> A2["Split and parse fixed fields"]
    A2 --> A3{"Hand-written evaluator on RAW values<br/>own rules for =, IN, NULL, floats<br/>own attribute lookup<br/>ALL pushed filters, also those the index answered"}
    A3 -- reject --> A4["Row skipped"]
    A3 -- keep --> A5["Convert to OUTPUT values<br/>coordinate shift, decoding, joined keys<br/>parse attributes"]
    A5 --> A6["Append all columns to builders"]
    A6 --> A7["RecordBatch"]
  end
  subgraph NEW["Proposed: decided per batch, in core"]
    direction TB
    B0["Indexed scan only<br/>planner turns chrom, start, end filters into index regions<br/>and reports them as ANSWERED"] --> B1["Read record<br/>index query, ownership check on raw position"] --> B2["StagedDecoder.tokenize<br/>needed fields into raw columns<br/>one buffer and offsets per round"]
    B2 --> B3["Decode only the columns the REMAINING filters read<br/>answered filters are skipped<br/>one decode group at a time, as OUTPUT values"]
    B3 --> B4{"ScanFilter.keep<br/>DataFusion expressions<br/>on the emitted arrays"}
    B4 -- "keep mask" --> B5["Decode the rest of the projection<br/>kept rows only"]
    B5 --> B6["ScanFilter.finish<br/>remaining predicates, projection"]
    B6 --> B7["RecordBatch"]
  end
  A7 --> F1["DataFusion FilterExec re-check"]
  B7 --> F2["DataFusion FilterExec re-check"]
```

- **Today** the decision (A3) and the emitted value (A5) are computed by different code
  from the raw record. Every difference between them, such as a coordinate shift applied
  in A5 but not in A3, drops rows before DataFusion can see them.
- **Proposed** the decision (B4, B6) reads the arrays that are emitted, with DataFusion's
  own expression code, so there is nothing to keep in agreement.
- **Indexed scans:** today the filters that produced the index query are evaluated again
  for every record (A3), although nearly all records pass them. Proposed, the planner
  reports them as answered (B0) and the scan evaluates only the remaining filters (B3,
  decision 3). Without an index, B0 does not exist and every pushed filter is evaluated.
- **Work done for a rejected row:** today A1 to A3; proposed B1 to B4, that is, the
  columns the filters read are built as arrays before it is dropped. No other column is
  decoded for a rejected row. This difference is the unmeasured cost discussed under Risks.

## Goals / Non-Goals

- Goals: a pushed filter cannot disagree with emitted values; one implementation of each
  concern above; a new format gets correct pushdown by implementing one small trait; a
  conformance test that every provider runs.
- Non-Goals: new pushdown capabilities, changes to column types, changes to what each
  format emits.

## Decisions

### 1. The filter is evaluated on the emitted batch, by DataFusion

```rust
pub struct ScanFilter { /* compiled physical expressions, split by stage */ }

impl ScanFilter {
    /// `scan_schema` is the full table schema; `answered` lists the filters an indexed
    /// scan already guarantees (decision 3), which are not evaluated again.
    pub fn try_new(filters: &[Expr], scan_schema: &SchemaRef, answered: &[usize]) -> Result<Self>;
    /// Columns the scan must decode: the projection plus every column a filter reads.
    pub fn decode_set(&self, projection: Option<&[usize]>) -> Vec<usize>;
    /// Rows that survive the predicates of one stage, given the columns that stage reads.
    pub fn keep(&self, group: u8, decoded: &RecordBatch) -> Result<BooleanArray>;
    /// Applies the remaining predicates and the final projection.
    pub fn finish(&self, batch: RecordBatch) -> Result<RecordBatch>;
}
```

Expressions are compiled with `datafusion::physical_expr::create_physical_expr`. NULL,
`IN`, `BETWEEN`, casts, NaN ordering and string functions are DataFusion's, not ours. A
predicate that cannot be compiled is not pushed. Alternatives considered:

- *Keep fixing the per-record evaluators.* Rejected: #282 shows the fixes do not converge.
- *Move GFF/GTF onto `core::record_filter`.* Removes two copies but keeps a hand-written
  evaluator on raw values, which is where #285 (pairs, already on the core path) comes from.

### 2. Records are tokenized into raw columns; only what is needed is decoded

A scan needs two things decoded: the columns its filters read, to decide, and the projected
columns of the rows that survive. To filter before decoding, a round of records has to be
kept. It is kept as **columns of raw bytes**, not as rows: each record is split into its
fields on arrival, and the needed fields go into one byte buffer per round with one offsets
array per column. This is the two-phase layout of the Arrow CSV reader (tokenize rows into
one buffer with field offsets, then build columns from the offsets).

```rust
/// One round of records as columns of raw bytes. Allocated once, cleared between rounds.
pub struct RawRound {
    data: Vec<u8>,          // bytes of the needed fields, in arrival order
    ends: Vec<Vec<u32>>,    // per needed field: end offset of each row's value
}

pub trait StagedDecoder {
    /// The decode group of a column; groups are tried in ascending order.
    /// The default puts every column in one group, which is always correct.
    fn group(&self, _column: usize) -> u8 { 0 }
    /// Splits one record into its fields and appends the needed ones to the round.
    /// `needed` is fixed per scan: the fields the filters or the projection use.
    fn tokenize(&mut self, record: &[u8], needed: &[usize], round: &mut RawRound) -> Result<()>;
    /// Builds one column, in output representation, from the raw fields of the selected
    /// rows (`None` means every row of the round).
    fn decode(&self, column: usize, round: &RawRound, rows: Option<&[u32]>) -> Result<ArrayRef>;
}
```

A column that lives inside a nested field (a GFF attribute, a VCF INFO key, a BAM tag) is
decoded from the raw field that contains it; that field is held once, however many of its
keys are used.

**Decode groups** give the order in which filter columns are decoded: a group is the set of
columns that one pass over a raw field yields. The cost of a single tag, INFO field or
attribute cannot be known in advance, but the cost of the pass is predictable, so the format
declares groups and their order and nothing is estimated per column.

| Format | Group 0 | Group 1 | Group 2 |
|---|---|---|---|
| GFF/GTF | fixed fields | attributes | |
| VCF/BCF | fixed fields | INFO | per-sample FORMAT |
| BAM/CRAM | fixed fields | tags; sequence and qualities | |

The core driver:

- **No filter to evaluate** (none pushed, or all answered by the index, decision 3): each
  record is decoded straight into the output builders, as today. No round is kept.
- **Otherwise**, in rounds:
  1. `tokenize` records until the round has `batch_size` rows. Nothing is decoded yet.
  2. Start with every row selected. For each group in order that a remaining predicate
     reads: `decode` that group's filter columns for the selected rows, evaluate every
     predicate whose columns are now all decoded, and shrink the selection. The round
     buffer is never compacted or copied; later steps simply visit fewer rows.
  3. `decode` the rest of the projection for the selected rows, directly into output
     builders that persist across rounds. Filter columns that are also selected are taken
     from the arrays already built.
  4. Emit an output batch whenever `batch_size` surviving rows are gathered, and at the end
     of the input. Clear the round.

Example, `SELECT gene_name FROM gff WHERE type = 'gene'`: only the `type` field and the
attributes field are written to the round; `type` is decoded for every row, `gene_name` only
for genes, and the other seven fixed fields are never stored or decoded. The "value of
column X" is still produced in exactly one place per format, and the filter reads that value.

#### What the columnar layout buys

- **No copy to hold a record.** Records are read into the round buffer once; nothing is
  moved afterwards. Of the copies a row-based hold would add, only one remains: compacting
  the filter columns after a filter rejects rows.
- **Unneeded fields are never stored.** The tokenizer does not write a field the query does
  not use, so the memory bound does not depend on each format remembering to discard data.
- **String fields are nearly free.** For `chrom`, `type` or `strand` the raw column is the
  value; when every row of a round survives it can be handed over as the output column.
- **Column-at-a-time parsing.** Numbers are parsed in one loop per column, without the
  per-record string allocations and expression walk of the current evaluators.
- **A smaller trait.** A format supplies "split a record into fields" and one conversion
  per column. There is no opaque per-record type.

#### Batch size and memory

- **One limit, DataFusion's.** Rounds and output batches both use
  `datafusion.execution.batch_size` (8192 by default) from the session configuration of the
  scan. No new setting or budget is added.
- **Held per partition, for one round:** the raw bytes of the needed fields; one offsets
  array per needed field (4 bytes per row); and the filter columns as arrays until their
  filter has run. For GFF lines of about 300 bytes that is roughly 2.5 MB of bytes and
  0.3 MB of offsets. Estimates, not measurements.
- **Bound:** about two copies of the bytes of the columns a query uses, for one batch.
  Scans that evaluate no filter hold nothing.
- **Not addressed here.** A filtered wide query over wide records (`SELECT *` on long reads,
  VCF with thousands of samples) holds a round of raw data next to the output being built,
  about twice today's use for that query. A byte-based batch limit would help the current
  readers as well and was left out as a separate change.

#### Limits

- **Nested fields still need a second parse.** An attribute or INFO key is searched inside
  its raw field for the selected rows; the decode groups exist for this.
- **CRAM does not split this way.** It is decoded record by record inside the library, so
  its round holds decoded records instead of raw fields. BAM records are sequences of
  fields at computable offsets and fit.
- **No order inside a group, no guess between groups of similar cost, no selectivity
  estimate.** BAM tags and sequence/qualities share a group until measured. The one case
  where selectivity is known without measuring is decision 3.
- **Performance is unmeasured.** Expected: no change without a filter, likely faster for
  selective filters on plain fields, about the same when most rows pass or when a nested
  field dominates. Decompression and I/O usually dominate a scan, so the total moves little
  either way. Task group 0 measures it on a prototype before anything else is built.

#### Worked example

`SELECT name, start FROM t WHERE gene = 'X' AND sequence = 'YYY'`, where `gene` is in the format's
first decode group and `sequence` in a later one. Per batch:

1. Tokenize the records of the round: the fields of `gene`, `sequence`, `name` and `start`
   go into the round buffer; no other field is stored.
2. Decode `gene` for every record; drop the rows where it is not `'X'`.
3. Decode `sequence` only for the rows that passed; drop the ones that are not `'YYY'`.
4. Decode `name` and `start` only for the survivors and emit them.

Rules the driver follows:

- **A column is decoded once.** If `gene` or `sequence` were also selected, the array built
  for filtering is reused. A column that is only filtered on is dropped from the output.
- **Early exit.** If step 2 keeps no row, steps 3 and 4 are skipped for that batch.
- **Only `AND` is split.** `gene = 'X' OR sequence = 'YYY'` cannot be decided from `gene`
  alone, so both columns are decoded for every row and filtered in one step.
- **The groups give the order.** `gene` runs first because its group comes first. Filter
  columns of the same group are decoded together in one step.

### 3. One indexed-scan planner

```rust
pub fn load_index(path: &str) -> Result<Box<dyn BinningIndex + Send + Sync>>; // TBI, CSI, BAI
pub struct ScanRegion {
    pub query: noodles_core::Region,   // what the index is asked for; may be wider
    pub owns: (u64, Option<u64>),      // record starts this region emits, 1-based
}
pub fn plan_indexed_scan(
    filters: &[Expr], index: &dyn BinningIndex, contigs: &[String],
    coordinates: CoordinateSystem, target_partitions: usize,
) -> Vec<Vec<ScanRegion>>;             // one list per partition; none are empty
```

It owns every rule that #282 and #286 had to fix separately: an unknown chromosome yields
no region, bounds are clamped to what the index accepts without losing its last base,
empty ranges yield no region, an index without chromosome names is reported as unusable,
splits keep the query bounds, and `owns` is checked on the `u64` file position before any
narrowing. CRAI needs its own adapter (it is not a binning index) behind the same
`ScanRegion` type.

#### Predicates the index already answers

On an indexed scan the predicates that produced the index query are the least selective
ones left: the index returns only the requested chromosome and range, and the ownership
check enforces the `start` bounds on the raw position, so `chrom = 'chr1' AND start >= 1000`
is true for practically every record that reaches the filter. Decoding `chrom` and `start`
for every row to confirm it, and doing so first because they are fixed fields, would be the
worst order.

```rust
pub struct IndexedScanPlan {
    pub partitions: Vec<Vec<ScanRegion>>, // as returned by `plan_indexed_scan`
    pub answered: Vec<usize>,             // filters the regions and the ownership check guarantee
}
```

- The planner reports the filters it can prove from the regions and the ownership check;
  `ScanFilter` skips them, and their columns are decoded only if they are selected.
- Only proven predicates are reported. An index returns records that *overlap* a region, so
  an upper bound on `end` is not implied and stays in the scan filter.
- Without an index nothing is answered: the same predicates are cheap and often the most
  selective, and group 0 evaluates them first.
- Safe under `Inexact` pushdown: DataFusion re-checks every predicate above the scan, so a
  skipped predicate can let extra rows through but can never drop one. Under `Exact`
  pushdown that re-check is gone and "answered" would have to be a strict proof, which is
  one more reason `Exact` is a separate decision (task 5.1).

### 4. Raw prefilter: optional and never trusted

`core::record_filter` may stay as a fast path in front of stage one for a format where the
benchmark shows a need. Rule: it may only say "certainly rejected"; unknown column, unknown
literal type, NaN, or a value it cannot convert means "keep". The conformance test runs
with the prefilter on and off.

### 5. Conformance harness in core, behind a feature

The harness is a module of `bio-format-core` compiled only with the `test-utils` feature.
Core already depends on `datafusion`, so no new crate is needed; a separate dev crate was
considered and rejected because it would add a crate to version and release for one module.
The cost is that the feature is visible to users of core; it is documented as unstable.

`bio_format_core::pushdown_conformance::assert_pushdown_matches_post_scan(provider_factory, fixtures)`
generates predicates from the emitted values of each column (comparisons, `BETWEEN`, `IN`
of four or more, negations, per-chromosome combinations), runs each against the provider
and against a materialized copy, at one and several partitions, and for `Exact` providers
checks both directions. A split scan is also compared row for row with a one-partition scan.

## Risks / Trade-offs

- **Cost of decoding dropped rows. Not measured yet.** Today a rejected record costs a
  line split and a comparison; no Arrow value is built for it. In this design the columns
  a filter reads are built as arrays for every record of the batch, the batch is filtered,
  and every other column is decoded for the survivors only. The extra work is therefore
  the filter columns of rejected rows plus one batch filter. Example: `type = 'gene'` keeps
  a small fraction of a GENCODE annotation; for the other lines one string (`type`) is
  built and thrown away, and nothing else is decoded. Whether that costs 1% or 30% is unknown until it is benchmarked.
  - *Gate.* Before a format is migrated, the queries of `tasks.md` section 3 are timed on
    the old and the new reader. If the new one is more than 5% slower on any of them, the
    format is not migrated as is. The 5% figure is a proposal, not a measurement.
  - *Fallback.* Such a format keeps a raw prefilter (decision 4): the cheap per-record
    check runs first and may only reject a row it is certain about. Results still come from
    `ScanFilter`, so a mistake in the prefilter's "keep" direction costs time, not rows.
- **Memory.** A round of raw fields is held until its filters have run, which today's
  readers never do: about one more copy of the columns a query uses (decision 2). Zero for
  scans that evaluate no filter. Unmeasured; checked by tasks 0.2 and 3.4.
- **Different errors.** Malformed values now fail where they are decoded for output, not
  where a filter happened to read them. Covered by the conformance fixtures.
- **`Exact` is tempting.** It is not part of this change; task 5.1 decides it per format
  after the conformance test has run on real data.

## Migration Plan

Conformance harness first, so every later step is checked against the current behaviour. Then the core
module, then one PR per format in the order of `tasks.md` section 4; each PR deletes the
code it replaces and must leave the conformance test with no differences. A format can be
reverted alone, because old and new code do not share state.

## Open Questions

- **`UInt64` for `start`/`end`?** The columns are `UInt32` (largest value 4,294,967,295).
  A tabix index stops at 2^29, but a CSI can index far beyond `u32::MAX`, so a valid file
  can hold a coordinate the schema cannot. Since #282 that is an error. Widening the columns
  removes the error but changes a column type for every user (`polars-bio` included) and
  doubles the size of two columns. Options: keep `UInt32` and the error; widen everywhere;
  widen only when the index says it is needed (two schemas for one format). No dataset
  that needs it has been reported, so the default is to keep `UInt32`.
- **The performance budget.** Is 5% the right threshold, on which queries, and on which
  machine? Hosted CI runners are too noisy for a 5% decision; the numbers have to come from
  a fixed machine or from the benchmark framework (`add-benchmark-framework`).
- **Order of groups of similar cost.** BAM tags and sequence/qualities share a group in
  this design. Whether one should come first is a question for the benchmark in task 3.3.
- **Run-time reordering.** A fixed group order ignores how many rows each step removes.
  The driver could time each step and count removed rows over the first batches, then
  reorder the groups. Left out until a benchmark shows the fixed order losing on real
  queries.
