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

### 5. Conformance test kit

`datafusion-bio-format-testkit::assert_pushdown_matches_post_scan(provider_factory, fixtures)`
generates predicates from the emitted values of each column (comparisons, `BETWEEN`, `IN`
of four or more, negations, per-chromosome combinations), runs each against the provider
and against a materialized copy, at one and several partitions, and for `Exact` providers
checks both directions. A split scan is also compared row for row with a one-partition scan.

## Risks / Trade-offs

- **Cost of decoding dropped rows.** Unmeasured. Gate: on the GENCODE benchmarks in
  `tasks.md` section 3 a migrated format may not be more than 5% slower than today on any
  query; otherwise it keeps a prefilter (decision 4) or gets a finer stage split.
- **Memory.** Stage two needs the pending records of one batch; bounded by batch size.
- **Different errors.** Malformed values now fail where they are decoded for output, not
  where a filter happened to read them. Covered by the conformance fixtures.
- **`Exact` is tempting.** It is not part of this change; task 5.1 decides it per format
  after the conformance test has run on real data.

## Migration Plan

Test kit first, so every later step is checked against the current behaviour. Then the core
module, then one PR per format in the order of `tasks.md` section 4; each PR deletes the
code it replaces and must leave the conformance test with no differences. A format can be
reverted alone, because old and new code do not share state.

## Open Questions

- Should `start`/`end` become `UInt64`? CSI can index positions past `u32::MAX`; #282 makes
  them an error.
- Is 5% the right performance budget, and on which machines is it measured?
- Should VCF sample (FORMAT) columns be a third decode stage?
