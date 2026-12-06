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
  decoded for a rejected row. This difference was measured on a GFF prototype; see
  "Prototype measurements".
- **Not in the diagram:** the raw prefilter of decision 4 sits between B1 and B2 and rejects
  a record before it enters the round.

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
    /// Whether the emitted value of a column is its raw field unchanged, so that an
    /// equality on it can be decided on raw bytes (decision 4). The default is always correct.
    fn raw_identical(&self, _column: usize) -> bool { false }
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
  record is decoded straight into the output builders, as today. No round is kept. (Keeping
  a round anyway changed the time by -8% to +4% in the prototype, so this case exists to
  hold nothing in memory, not for speed.)
- **Otherwise**, in rounds:
  1. `tokenize` records until the round has `batch_size` rows. Nothing is decoded yet.
  2. Start with every row selected. For each group in order that a remaining predicate
     reads: `decode` that group's filter columns for the selected rows, evaluate every
     predicate whose columns are now all decoded, and shrink the selection. The round
     buffer is never compacted or copied; later steps simply visit fewer rows.
     **A nested field is walked once:** when the group's columns come out of one raw field
     (attributes, INFO, tags) and the projection needs other columns of that field, they
     are decoded in the same pass, for the rows selected so far, and compacted afterwards.
     Walking the field a second time for the survivors was measured 38% slower than not
     pushing the filter at all when most rows survive (see "Prototype measurements").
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
- **Performance is measured for GFF only.** See "Prototype measurements". Formats whose
  records are binary or decoded inside a library (BAM, CRAM, BCF) may behave differently
  and are measured when they are migrated (task group 3).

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
- **One pass per nested field.** If `name` were an attribute and the filter were on another
  attribute, both would be decoded in one pass over the attributes field (step 2 of the
  driver), not `name` later for the survivors.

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
- Measured gain in the GFF prototype: 0 to 5% on region queries. Small, because `chrom`
  and `start` are cheap to decode in a text format; kept because it costs nothing.
- Safe under `Inexact` pushdown: DataFusion re-checks every predicate above the scan, so a
  skipped predicate can let extra rows through but can never drop one. Under `Exact`
  pushdown that re-check is gone and "answered" would have to be a strict proof, which is
  one more reason `Exact` is a separate decision (task 5.1).

### 4. Raw prefilter: part of the driver, never trusted

Before the prototype this was an optional fallback. It is now part of the driver, because it
gave the largest gain measured on selective filters (0.60 to 0.74 of the staged time for
`type = 'gene'` on plain input).

- **What it does.** For a pushed conjunct `column = 'literal'` on a column whose emitted
  value is the raw field unchanged, the driver compares the raw bytes while tokenizing. A
  record that differs never enters the round.
- **Which columns.** The format declares them (`fn raw_identical(&self, column) -> bool`,
  default `false`). In the GFF prototype: `chrom`, `type`, `source`, `strand`. A column
  that is shifted, decoded, joined or parsed is never declared.
- **Rule.** It may only say "certainly rejected". Any other operator, an unknown literal
  type or a column that is not declared means "keep", and `ScanFilter` still evaluates
  every predicate on the rows that enter the round. A mistake in the "keep" direction
  costs time, not rows.
- **Checked.** The conformance test runs with the prefilter on and off and requires the
  same rows.

Whether the remaining code of `core::record_filter` implements this or is deleted is decided
in task 2.2.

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

## Prototype measurements (task group 0)

A GFF-only prototype of decisions 1 to 4 (tokenizer, raw rounds, decode groups, `ScanFilter`
on DataFusion physical expressions, index-answered predicates) was built outside core and
compared with the current reader. The prototype and the raw results are not part of this
change.

- **Data:** GENCODE v50 annotation, 11,240,840 records, 4.76 GB as plain text; also as
  BGZF, as gzip, and sorted with a tabix index.
- **Setup:** one partition, `batch_size` 8192, release build, Apple M3 Max. Each query ran
  once untimed and seven times timed, readers interleaved; the tables give medians. Peak
  memory is the peak resident size of one process per query.
- **Correctness:** every query returned the same rows from every reader and variant
  (100 comparisons against the current reader).
- **Attribute columns:** unless "nested" is stated, the table exposes three attributes as
  columns (`ID`, `gene_name`, `gene_type`); `*` then means the eight fixed columns and
  those three.

### The design alone: same parser, pushdown off and on

Both sides use the prototype's parser. "Off" reports every filter as unsupported: the scan
decodes every row and DataFusion's `FilterExec` filters. "Staged" is the driver as first
designed, without the prefilter and with a second pass over a nested field. Plain input.

| Query | Rows kept | Off | Staged | Staged / off | Revised driver | Revised / off |
|---|---:|---:|---:|---:|---:|---:|
| `*` (nested attributes) `WHERE type = 'gene'` | 0.7% | 6.72 s | 1.58 s | 0.23 | 0.97 s | 0.15 |
| `*` `WHERE type = 'gene'` | 0.7% | 4.15 s | 1.59 s | 0.38 | 0.97 s | 0.23 |
| `ID, gene_name` `WHERE type = 'gene'` | 0.7% | 3.35 s | 1.52 s | 0.45 | 0.97 s | 0.29 |
| `chrom, start, end` `WHERE type = 'gene'` | 0.7% | 1.49 s | 1.31 s | 0.88 | 0.97 s | 0.65 |
| `*` `WHERE strand = '+'` | 50% | 4.37 s | 2.92 s | 0.67 | 2.61 s | 0.60 |
| `chrom, start, end, gene_name` `WHERE gene_type = 'lncRNA'` | 8% | 3.33 s | 3.08 s | 0.92 | 3.23 s | 0.97 |
| `chrom, start, end, gene_name` `WHERE gene_type = 'protein_coding'` | 91% | 3.29 s | 4.56 s | **1.38** | 3.44 s | 1.04 |
| `*` `WHERE start > 0` | 100% | 4.04 s | 4.07 s | 1.01 | | |
| `*` (nested attributes) `WHERE start > 0` | 100% | 6.36 s | 6.19 s | 0.97 | | |
| `chrom, start, end` `WHERE start > 0` | 100% | 1.23 s | 1.25 s | 1.01 | | |

"Revised driver" is the variant that applies to the query: the raw prefilter (decision 4)
for the `type` and `strand` filters, one pass over the attributes field (decision 2) for
the `gene_type` filters; neither applies to `start > 0`.

On BGZF the same queries give the same picture (staged / off): 0.28 to 0.92 for
`type = 'gene'`, 0.69 for `strand`, 0.92 and 1.35 for the two `gene_type` filters (0.96 and
1.03 with one pass), 1.01 to 1.02 for `start > 0`.

On the indexed file a filter that never reaches the scan cannot select index regions, so
"off" is a full scan there:

| Query (indexed file) | Rows out | Off | Staged | Regions only |
|---|---:|---:|---:|---:|
| `*` `WHERE chrom = 'chr1' AND start` between 1 and 2 Mb | 33,236 | 8.10 s | 34 ms | 34 ms |
| the same `AND type = 'gene'` | 97 | 8.32 s | 29 ms | 36 ms |
| `*` `WHERE chrom = 'chr1'` | 1.12 M | 8.25 s | 0.83 s | 0.83 s |
| `chrom, start, end` `WHERE chrom = 'chr1' AND start >= 1 Mb` | 1.11 M | 5.65 s | 0.56 s | 0.56 s |

"Regions only" uses the index to pick regions but evaluates no predicate in the scan. It
equals "staged" when the index answers every predicate, and is 24% slower when a `type`
filter is left for `FilterExec`.

- **Selective filter, expensive projection: large gain.** A fixed-column filter that keeps
  0.7% of the rows makes the scan 2.2 to 4.3 times faster when attributes are selected,
  and 3.4 to 7 times faster with the prefilter.
- **Selective filter, cheap projection: small gain.** With only coordinates selected there
  is little decoding left to avoid: 12% staged, 35% with the prefilter.
- **Filter on a nested field that keeps most rows: a loss as first designed.** Decoding the
  filter attribute for every row and the selected attribute for the survivors walks the
  attributes field twice, and at 91% kept almost every row pays for both walks: 38% slower
  than no pushdown. One pass brings that to 4% slower. At 8% kept, one pass is 5 to 7%
  slower than two but still faster than no pushdown, so it is the safer rule and
  decision 2 now uses it.
- **No gain is possible** from a nested-field filter that keeps most rows; the best result
  is a small loss. See "Predicates that keep most rows" under Open Questions.

### Other variants

| Variant | Effect on time |
|---|---|
| Keep a round although no filter is evaluated | -8% to +4% on unfiltered scans |
| Evaluate the predicates the index answered anyway (decision 3 off) | 0 to +5% on region queries |
| Raw prefilter on `type = 'gene'` | 0.60 to 0.74 of staged (plain), 0.68 to 0.79 (BGZF) |
| Raw prefilter on `strand = '+'` (50% kept) | 0.89 to 0.97 of staged |

### Current reader and prototype

This comparison mostly measures the parser, not the design: the prototype is as much faster
without any filter.

| Query (plain input) | Rows out | Current | Prototype (staged) | Ratio |
|---|---:|---:|---:|---:|
| `count(*)` | 1 | 6.17 s | 0.86 s | 0.14 |
| `*` (nested attributes) | 11.2 M | 24.96 s | 6.40 s | 0.26 |
| `*` | 11.2 M | 18.08 s | 4.00 s | 0.22 |
| `chrom, start, end, type` | 11.2 M | 7.27 s | 1.35 s | 0.19 |
| `*` `WHERE type = 'gene'` | 78,733 | 6.06 s | 1.51 s | 0.25 |
| `chrom, start, end, gene_name` `WHERE gene_type = 'protein_coding'` | 10.2 M | 19.57 s | 4.82 s | 0.25 |
| `*` `WHERE strand = '+'` | 5.7 M | 12.34 s | 2.84 s | 0.23 |

- **Other inputs.** The ratio is 0.22 to 0.29 on BGZF, 0.26 to 0.31 on gzip, and 0.38 to
  0.69 on the indexed file (region queries of 28 ms to 0.8 s in the prototype).
- **Why.** In a profile of the current reader, 29 to 44% of the samples are in the
  allocator, and 13% in hash maps when attribute columns are selected: each record is parsed into owned strings, the attributes
  string is cloned for the filter check, each field is cloned again into a per-column
  vector and once more when the batch is built, and attribute columns go through a
  per-record hash map. The prototype slices fields out of the read buffer and appends them
  to Arrow builders; its profile shows no allocator samples.
- **With mimalloc** the current reader is 15 to 25% faster and the prototype is unchanged
  (ratio 0.26 to 0.32), which agrees with the profile.
- **This gain does not depend on this change.** The current GFF reader could get most of it
  by borrowing fields and writing to builders directly. `StagedDecoder` has that shape, so
  a migrated format gets it as a side effect. Whether other readers have the same
  per-record allocations has not been checked.
- **Indexed input gains less** (about 2 times, not 4). The prototype reads index query
  results through the existing indexed reader, which returns one owned line per record;
  this is the likely cause and was not profiled. `IndexedScan` (decision 3) should hand out
  borrowed lines.

### Memory

Peak resident size, current reader against the staged prototype, system allocator:

- **Most queries:** both between 30 and 75 MiB; the prototype is from 11 MiB lower to
  18 MiB higher. The largest increase is `*` `WHERE strand = '+'` on BGZF (56 to 74 MiB).
- **Against the same parser with pushdown off,** peak resident size is lower with staged
  pushdown on selective queries (`*` `WHERE type = 'gene'`: 71 to 46 MiB, and 230 to
  51 MiB with nested attributes) and within 5 MiB otherwise. Peak footprint, which
  excludes memory the allocator keeps after freeing, differs by at most 10 MiB on every
  query (32 against 28 MiB on the nested one), so the design is neutral for live memory.
- **Nested attributes, unfiltered:** 195 MiB current, 228 MiB prototype. With mimalloc
  the same query peaks at 38 and 41 MiB, so most of this is memory the system allocator
  keeps, not live data.
- **The round itself** never allocated more than 4.9 MB in any query.

### Limits of these measurements

- One format, one file, one machine, one partition. Text formats with a long nested last
  field (GTF, VCF) are likely to behave alike; binary formats are not covered.
- During the first run of the current-reader comparison the machine slept twice (the timer
  does not advance during sleep) and another process used one core while the indexed
  queries ran. The indexed figures are the least reliable.
- The profiles are one sampling window per query, taken while other jobs ran; only the
  proportions are meaningful.
- The second pass (pushdown off and on) ran without sleep events but on a machine in
  interactive use. Ratios within one pass are reliable; seconds across passes differ by
  up to 8%.
- The prototype reports an error for a line whose `start`, `end` or `score` cannot be
  parsed, where the current reader skips it. The file has no such line, so this does not
  affect the timings, but a migration has to settle which behaviour is kept.

## Risks / Trade-offs

- **Cost of decoding dropped rows. Measured for GFF.** Today a rejected record costs a
  line split and a comparison; no Arrow value is built for it. In this design the columns
  a filter reads are built as arrays for every record of the batch, the batch is filtered,
  and every other column is decoded for the survivors only. On the prototype this is a
  gain wherever the filter removes rows, and a loss of up to 4% (38% before the one-pass
  rule) when a filter on a nested field keeps most of them.
  - *Gate.* Before a format is migrated, the queries of `tasks.md` section 3 are timed on
    the new reader with pushdown on and off, and on the old reader. If pushdown on is more
    than 5% slower than pushdown off on any of them, or the new reader is slower than the
    old one, the format is not migrated as is. Comparing only with the old reader would
    hide such a loss behind the parser gain. For GFF and GTF the measured loss is 6 to 9%
    where a filter keeps nearly every row. This is accepted up to 10% for such filters
    until the copy into the round is removed (#294); 5% stays the limit for every other
    query.
  - *Prefilter.* The raw prefilter (decision 4) is now part of the driver. It may only
    reject a row it is certain about; results still come from `ScanFilter`.
- **Memory.** A round of raw fields is held until its filters have run, which today's
  readers never do: about one more copy of the columns a query uses (decision 2). Zero for
  scans that evaluate no filter. Measured for GFF: at most 18 MiB more peak resident size
  on a filtered query, and less on some. Wide records are still unmeasured (task 3.4).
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
- **The performance budget.** Set for GFF and GTF: 5%, and 10% for a filter that keeps
  nearly every row (see the gate above). Still open: on which machine? Hosted CI runners are too noisy for a 5% decision; the numbers have to come from
  a fixed machine or from the benchmark framework (`add-benchmark-framework`). The
  prototype settled one part: the baseline has to be the same reader with pushdown off.
  Against the old reader every filtered query looked 3 to 5 times faster, including the
  one that pushdown made 38% slower.
- **Order of groups of similar cost.** BAM tags and sequence/qualities share a group in
  this design. Whether one should come first is a question for the benchmark in task 3.3.
- **Predicates that keep most rows.** Evaluating a filter in the scan cannot pay off when
  it removes almost nothing. Measured: from 3% faster to 2% slower for `start > 0` (keeps every row)
  and 2 to 4% slower for an attribute filter that keeps 91%, both inside the proposed budget
  with the one-pass rule. The driver could count the rows each predicate removes over the
  first rounds and stop evaluating one that removes too few; `Inexact` pushdown allows it,
  because DataFusion re-checks every predicate. Not prototyped. The same counters could
  reorder the groups. Left out unless a format misses the budget without it.
- **Fix the current GFF reader first?** Most of the measured gain over the current reader
  comes from the parser and could be shipped as a small separate change before any of
  this. It would be replaced when GFF is migrated (task 4.1), so it is only worth doing if
  the migration is far off.
