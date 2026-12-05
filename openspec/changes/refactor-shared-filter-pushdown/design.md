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
    B0["Indexed scan only<br/>planner turns chrom, start, end filters into index regions<br/>and reports them as ANSWERED"] --> B1["Read record<br/>index query, ownership check on raw position"] --> B2["StagedDecoder.push<br/>record kept, nothing decoded"]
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

### 2. Only what is needed is decoded, one decode group at a time

A scan needs two things decoded: the columns its filters read, to decide, and the projected
columns of the rows that survive. Nothing else is built, and no column is built for all
rows unless a filter reads it.

The unit of ordering is a **decode group**: the columns that come out of the same pass over
a record. The cost of a single tag, INFO field or attribute cannot be known in advance (it
depends on its position in the record, on how many other fields there are and on the size
of its value), but the cost of the pass is predictable, and once the pass is made each
further field of the group costs little. So the format declares groups and their order;
nothing is estimated per column.

| Format | Group 0 | Group 1 | Group 2 |
|---|---|---|---|
| GFF/GTF | fixed fields | attributes | |
| VCF/BCF | fixed fields | INFO | per-sample FORMAT |
| BAM/CRAM | fixed fields | tags; sequence and qualities | |

```rust
pub trait StagedDecoder {
    /// Whatever the format keeps per record to decode it later (a line, a record).
    type Pending;
    /// The decode group of a column; groups are tried in ascending order.
    /// The default puts every column in one group, which is always correct.
    fn group(&self, _column: usize) -> u8 { 0 }
    /// Called once per scan with every column the filters or the projection can still
    /// need. `push` may discard every other part of a record immediately.
    fn prepare(&mut self, needed: &[usize]);
    /// Keeps the needed parts of one record for the current round, undecoded.
    fn push(&mut self, record: Self::Pending) -> Result<()>;
    /// Bytes currently held by `push`.
    fn held_bytes(&self) -> usize;
    /// Decodes the given columns, in output representation, for the kept rows of the
    /// current round (`None` means every row).
    fn decode(&mut self, columns: &[usize], keep: Option<&BooleanArray>) -> Result<Vec<ArrayRef>>;
}
```

The core driver:

- **No filter to evaluate** (none pushed, or all answered by the index, decision 3): each
  record is decoded straight into the output builders, as today. No record is held.
- **Otherwise**, in rounds:
  1. `push` records until `batch_size` rows or the byte budget is reached, whichever comes
     first. Nothing is decoded yet.
  2. For each group in order that a remaining predicate reads: `decode` that group's filter
     columns for the rows still kept, evaluate every predicate whose columns are now all
     decoded, and drop the rows it rejects.
  3. `decode` the rest of the projection for the surviving rows and append them to the
     output; the held records of the round are released.
  4. Emit an output batch whenever `batch_size` surviving rows are gathered, and at the end
     of the input.

#### Batch size and memory

- **Output batch size** is DataFusion's `datafusion.execution.batch_size` (8192 by default),
  taken from the session configuration of the scan. No new setting is added for it.
- **Held records are extra memory.** Today a record is decoded and dropped at once; here a
  round of records is held until its filters have run. For lines of a few hundred bytes
  that is a few megabytes per partition. For wide records it is not: 8192 long reads of
  tens of kilobytes, or VCF lines with thousands of samples, are hundreds of megabytes.
  The worst case is a narrow query over wide records, such as
  `SELECT chrom, start FROM bam WHERE mapping_quality > 30` on long reads.
- **Three rules bound it:**
  - nothing is held when no filter is evaluated (first branch above);
  - `prepare` tells the decoder which columns can still be needed, and `push` keeps only
    those parts; in the example the sequence, qualities and tags are dropped at once;
  - a round ends at the **byte budget** even if `batch_size` rows are not reached. Proposed
    default: 32 MiB per partition, a constant in core that a format's read options can
    override. The value is a starting point to be set by measurement (task 3.4).
- **Resulting bound per partition:** the byte budget, plus one record (a single record
  larger than the budget is processed alone), plus the output batch being built.

Example, `SELECT gene_name FROM gff WHERE type = 'gene'`: `type` is decoded for every row,
`gene_name` only for genes, and the other seven fixed columns never. The "value of column X"
is still produced in exactly one place per format, and the filter reads that value.

Deliberately left out:

- **No order inside a group.** All filter columns of a group are decoded together.
- **No guess between groups of similar cost.** BAM tags and sequence/qualities share a
  group until a measurement says otherwise.
- **No selectivity estimate.** The order is fixed per format. The one case where
  selectivity is known without measuring is handled in decision 3 (predicates the index
  already answers). Run-time reordering is an open question.

#### Worked example

`SELECT name, start FROM t WHERE gene = 'X' AND sequence = 'YYY'`, where `gene` is in the format's
first decode group and `sequence` in a later one. Per batch:

1. Hold all records of the batch undecoded.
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
- **Memory.** Records are held until their filters have run, which today's readers never
  do. Bounded by the byte budget of decision 2, zero for scans that evaluate no filter;
  the default budget is unmeasured.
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
- **The byte budget.** Is 32 MiB per partition the right default, and should it be a
  read option per format, a session setting, or both?
- **Order of groups of similar cost.** BAM tags and sequence/qualities share a group in
  this design. Whether one should come first is a question for the benchmark in task 3.3.
- **Run-time reordering.** A fixed group order ignores how many rows each step removes.
  The driver could time each step and count removed rows over the first batches, then
  reorder the groups. Left out until a benchmark shows the fixed order losing on real
  queries.
