## 0. Prototype and measure before building
- [x] 0.1 Prototype the columnar tokenizer and round driver for GFF only, outside core
- [x] 0.2 Compare with the current reader on a GENCODE file, time and peak memory: no filter, `type = 'gene'`, attribute equality, `chrom` plus range on an indexed file; also against the prototype with pushdown off (results in `design.md`, "Prototype measurements")
- [x] 0.3 Decide from the numbers: proceed as designed, adjust the design, or stop; set the performance budget used in section 3. Proposed: adjust (one pass per nested field, raw prefilter in the driver, gate against pushdown off); both adjustments are already written into `design.md`. Decided: proceed with the adjusted design (core, GFF and GTF in #293). Budget: pushdown on at most 5% slower than pushdown off, and at most 10% for a filter that keeps nearly every row, until #294 removes the copy into the round

## 1. Conformance harness first
- [x] 1.1 Add a `test-utils` feature to `bio-format-core` with a `pushdown_conformance` module built from the harness in `bio-format-gff/tests/pushdown_differential_test.rs`; format crates enable the feature under `[dev-dependencies]` only (#293)
- [x] 1.2 Point the GFF and GTF differential tests at it; results unchanged (#293)
- [ ] 1.3 Add differential tests for pairs, VCF, BCF, BAM, CRAM, BigBed; record the failures as the baseline (expected: #283, #285, #286, #288, #290)

## 2. Core module
- [x] 2.1 `pushdown::ScanFilter` (compile, early/late evaluation, decode set = projection plus filter columns) (#293)
- [x] 2.2 `pushdown::RawRound` and the `StagedDecoder` trait (`tokenize`, `decode`, decode groups, `raw_identical`), and the round driver (group order, row selection without compaction, early exit, columns decoded once, one pass per nested field, raw prefilter for equality on raw-identical columns, rounds of `batch_size` rows, no round when no filter is evaluated); decide whether `core::record_filter` implements the prefilter or is deleted (#293: the prefilter is part of the driver; `core::record_filter` is left for the formats not migrated yet and goes with 4.6)
- [x] 2.3 `pushdown::IndexedScan` (index loading by format, clamp, chromosome check, split, ownership, `u64` positions); reports the filters the regions and the ownership check already answer; hands out index query results as borrowed lines, not one owned string per record (#293, for TBI and CSI)
- [x] 2.4 `pushdown::classify_filters` (#293). Narrower than `design.md`: after review, the scan removes rows only with predicates that cannot fail, and only when every filter of the query is one; `design.md` does not describe this rule yet
- [x] 2.5 Unit tests for each; `IndexedScan` reuses the cases fixed in #282 (#293)
- [ ] 2.6 `IndexedScan`: BAI and CRAI loading (with 4.4)

## 3. Benchmark gate
- [ ] 3.1 Benchmark GFF and GTF on GENCODE: full scan, `chrom` plus range, `type = 'gene'`, attribute equality at low and high selectivity; local, BGZF and indexed; three readers: old, new with pushdown off, new with pushdown on. Status: GFF measured (table in #293); GTF not timed. Where a filter keeps nearly every row, pushdown on is slower than the 5% first proposed: `start > 0` with all columns by 6 to 9%, `gene_type = 'protein_coding'` on an indexed file by 5%. Accepted under the budget of 0.3; follow-up #294
- [ ] 3.2 Per format, declare the raw-identical columns for the prefilter and measure its gain (rule in `design.md`). Status: declared for GFF and GTF (`chrom`, `type`, `source`, `strand`) in #293; the gain is measured on the GFF prototype only
- [ ] 3.3 Per format, time decoding each group on a fixture and confirm the declared group order
- [ ] 3.4 Measure peak memory for a narrow filtered query over wide records (long-read BAM, many-sample VCF) against today's reader; expected at most about one more copy of the columns the query uses

## 4. Migrate formats, one PR each
- [x] 4.1 GFF and GTF; delete both `filter_utils` evaluators and region helpers (#293, open)
- [ ] 4.2 pairs (closes #285)
- [ ] 4.3 VCF and BCF (closes #288 items 2, 3 and 5; item 4 through `IndexedScan`)
- [ ] 4.4 BAM and CRAM (closes #286; #283 ownership part)
- [ ] 4.5 BigBed/BigWig and ensembl-cache (closes #290, #287 item 1)
- [ ] 4.6 Remove unused parts of `core::record_filter`, `genomic_filter` and the six `build_noodles_region` copies

## 5. Follow-up decision
- [ ] 5.1 For each migrated format, evaluate declaring `Exact` pushdown (removes the second filter and lets `LIMIT` reach filtered scans)
- [ ] 5.2 Update the pushdown section of the docs and the changelog. Status: changelog entries for GFF and GTF are in #293; the docs are not updated
