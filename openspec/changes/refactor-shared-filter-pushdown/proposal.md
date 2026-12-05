# Shared filter pushdown for all format providers

## Why

Filter pushdown is implemented separately in each format crate, and the copies disagree with
DataFusion and with each other. PR #282 fixed 19 such defects in GFF and GTF alone, and the
audit behind it found the same shape in most other readers (#283, #285, #286, #287, #288,
#290). All of them are one of three mistakes:

- **A hand-written predicate evaluator.** GFF (440 lines), GTF (378) and pairs (262) each
  carry their own; BAM, CRAM, VCF/BCF and pairs use `core::record_filter`. Every one of them
  re-implements comparison, `IN`, NULL and float ordering on the raw record, not on the
  values the scan emits (coordinate shift, percent decoding, joined keys). Where the two
  differ, the scan drops rows and DataFusion never sees them.
- **A private copy of indexed-region handling.** Six crates contain the same
  `build_noodles_region`, and each handles unknown chromosomes, position 0, empty ranges,
  index limits, CSI versus tabix and sub-region ownership on its own.
- **No conformance test.** Nothing checked that a pushed predicate returns the rows a
  post-scan filter returns, until the differential test added in #282.

Patching did not converge: several fixes in #282 introduced new edge cases that review then
caught. The defect class has to be removed by construction.

## What Changes

- **New `bio-format-core::pushdown` module**, used by every provider that pushes filters:
  - `ScanFilter`: pushed `Expr`s compiled once per scan to DataFusion physical expressions
    and evaluated on the Arrow batch the scan is about to emit. The filter sees the emitted
    values and uses DataFusion's semantics, so the two cannot disagree.
  - `StagedDecoder`: a small per-format trait with two jobs: split a record into its fields,
    and convert one column. The core driver tokenizes a round of records into columns of
    raw bytes (one buffer and one offsets array per needed field, as the Arrow CSV reader
    does), decodes only the columns the filters read, one decode group at a time, narrows
    a row selection, and decodes the rest of the projection for the selected rows. No
    column is built for all rows unless a filter reads it, fields a query does not use are
    never stored, and scans without a filter to evaluate decode directly as today. A
    nested field (attributes, INFO, tags) is walked once per row, and an equality on a
    column whose emitted value is the raw field is first checked on raw bytes, so a
    record that fails it is never held. Rounds
    and output batches use DataFusion's `batch_size`; no new limit is introduced.
  - `IndexedScan`: region derivation, clamping to the index, chromosome validation, index
    loading by format (TBI, CSI, BAI, CRAI), balanced splitting, and one definition of which
    sub-region owns a record. Positions stay `u64` until the final column conversion.
  - `classify_filters`: one implementation of `supports_filters_pushdown`.
  - Predicates that an index query and the ownership check already guarantee (`chrom`,
    `start` bounds) are reported by the planner and not evaluated again in the scan.
- **New `test-utils` feature in `bio-format-core`** holding the differential harness from
  #282 as a module. Format crates enable it only as a dev-dependency, and every provider
  that pushes filters runs it. No new crate is added.
- **BREAKING (internal API):** the per-format evaluators (`gff::filter_utils`,
  `gtf::filter_utils`, `pairs::filter_utils`), the six `build_noodles_region` copies and the
  per-format index-size estimators are removed. `core::record_filter` is reduced to the raw
  prefilter of `design.md` decision 4, or deleted if the driver implements it directly.
- No change to SQL results except where a current result is wrong.

## Impact

- Affected specs: new capability `filter-pushdown`.
- Affected code: `bio-format-core` (new module), `bio-format-gff`, `-gtf`, `-pairs`, `-vcf`
  (text and BCF), `-bam`, `-cram`, `-bbi`, `-ensembl-cache`.
- Downstream: `polars-bio` needs no API change; it gains correct results on the queries in
  the issues above.
- Risk: evaluating on the batch decodes rows that are then dropped. `StagedDecoder` is the
  mitigation. Measured on a GFF prototype against the same parser with pushdown off: up
  to 7 times faster when a fixed-column filter removes most rows, about the same for a
  filter on an attribute, and at most 4% slower when a filter keeps nearly all rows.
  Other formats are gated by a benchmark (see `design.md`).
- Measured side effect: the prototype reads GFF 3 to 7 times faster than the current
  reader on sequential input (about 2 times on indexed input), with or without a filter,
  because it does not allocate per record. That gain comes from the parser, not from
  this design.
- Out of scope: widening `start`/`end` beyond `UInt32`, one rule for repeated attribute
  keys across GFF and GTF, and attributes on remote GFF reads. Each needs its own decision.
