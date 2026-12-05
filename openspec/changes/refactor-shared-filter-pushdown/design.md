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
    A1["Read record"] --> A2["Split and parse fixed fields"]
    A2 --> A3{"Hand-written evaluator on RAW values<br/>own rules for =, IN, NULL, floats<br/>own attribute lookup"}
    A3 -- reject --> A4["Row skipped"]
    A3 -- keep --> A5["Convert to OUTPUT values<br/>coordinate shift, decoding, joined keys<br/>parse attributes"]
    A5 --> A6["Append all columns to builders"]
    A6 --> A7["RecordBatch"]
  end
  subgraph NEW["Proposed: decided per batch, in core"]
    direction TB
    B1["Read record"] --> B2["StagedDecoder.push<br/>cheap columns, already as OUTPUT values"]
    B2 --> B3["Cheap RecordBatch"]
    B3 --> B4{"ScanFilter.keep_early<br/>DataFusion expressions<br/>on the emitted arrays"}
    B4 -- "keep mask" --> B5["StagedDecoder.rest<br/>expensive columns, kept rows only"]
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
- **Work done for a rejected row:** today A1 to A3; proposed B1 to B4, that is, its cheap
  columns are built before it is dropped. Expensive columns are skipped for rejected rows
  in both. This difference is the unmeasured cost discussed under Risks.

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
    /// `scan_schema` is the full table schema; `cheap` names the columns of stage one.
    pub fn try_new(filters: &[Expr], scan_schema: &SchemaRef, cheap: &[&str]) -> Result<Self>;
    /// Columns the scan must decode: the projection plus every column a filter reads.
    pub fn decode_set(&self, projection: Option<&[usize]>) -> Vec<usize>;
    /// Rows of the cheap batch that survive the predicates reading only cheap columns.
    pub fn keep_early(&self, cheap: &RecordBatch) -> Result<BooleanArray>;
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

### 2. Decoding is staged so that expensive columns are parsed for survivors only

```rust
pub trait StagedDecoder {
    /// Whatever the format keeps per record to decode the rest later (a line, a record).
    type Pending;
    fn cheap_columns(&self) -> &'static [&'static str];
    /// Appends the cheap columns of one record, in output representation.
    fn push(&mut self, record: Self::Pending) -> Result<()>;
    fn cheap_batch(&mut self) -> Result<RecordBatch>;
    /// Decodes the remaining requested columns for the kept records only.
    fn rest(&mut self, keep: &BooleanArray, columns: &[usize]) -> Result<Vec<ArrayRef>>;
}
```

The core driver runs: read records, `push`, `keep_early`, `rest`, `finish`. A format with no
expensive columns returns everything from `cheap_batch`. The "value of column X" is produced
in exactly one place per format, and the filter reads that value.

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
  line split and a comparison; no Arrow value is built for it. In this design every record
  first gets its cheap columns appended to the builders, then the batch is filtered, then
  the expensive columns are decoded for the survivors. The extra work is therefore the
  cheap columns of rejected rows plus one batch filter. Example: `type = 'gene'` keeps a
  small fraction of a GENCODE annotation; the other lines now have eight fixed values built
  and thrown away, while their attributes, which dominate parse time, are still never
  parsed. Whether that costs 1% or 30% is unknown until it is benchmarked.
  - *Gate.* Before a format is migrated, the queries of `tasks.md` section 3 are timed on
    the old and the new reader. If the new one is more than 5% slower on any of them, the
    format is not migrated as is. The 5% figure is a proposal, not a measurement.
  - *Fallback.* Such a format keeps a raw prefilter (decision 4): the cheap per-record
    check runs first and may only reject a row it is certain about. Results still come from
    `ScanFilter`, so a mistake in the prefilter's "keep" direction costs time, not rows.
- **Memory.** Stage two needs the pending records of one batch; bounded by batch size.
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
- **A third decode stage for VCF sample columns?** VCF has three cost classes: the fixed
  columns (cheap), INFO (moderate) and the per-sample FORMAT columns (very expensive, they
  grow with the number of samples). With two stages, a predicate on an INFO field such as
  `AF > 0.01` is evaluated only after INFO and all sample columns are decoded together, so
  genotypes are decoded for rows that are then dropped. A third stage (fixed, then INFO,
  then samples) avoids that. The question is whether `StagedDecoder` takes an ordered list
  of stages from the start or stays at two until VCF is migrated.
