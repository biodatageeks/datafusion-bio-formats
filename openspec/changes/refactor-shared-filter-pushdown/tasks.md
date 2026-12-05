## 0. Prototype and measure before building
- [x] 0.1 Prototype the columnar tokenizer and round driver for GFF only, outside core
- [x] 0.2 Compare with the current reader on a GENCODE file, time and peak memory: no filter, `type = 'gene'`, attribute equality, `chrom` plus range on an indexed file; also against the prototype with pushdown off (results in `design.md`, "Prototype measurements")
- [ ] 0.3 Decide from the numbers: proceed as designed, adjust the design, or stop; set the performance budget used in section 3. Proposed: adjust (one pass per nested field, raw prefilter in the driver, gate against pushdown off); both adjustments are already written into `design.md`

## 1. Conformance harness first
- [ ] 1.1 Add a `test-utils` feature to `bio-format-core` with a `pushdown_conformance` module built from the harness in `bio-format-gff/tests/pushdown_differential_test.rs`; format crates enable the feature under `[dev-dependencies]` only
- [ ] 1.2 Point the GFF and GTF differential tests at it; results unchanged
- [ ] 1.3 Add differential tests for pairs, VCF, BCF, BAM, CRAM, BigBed; record the failures as the baseline (expected: #283, #285, #286, #288, #290)

## 2. Core module
- [ ] 2.1 `pushdown::ScanFilter` (compile, early/late evaluation, decode set = projection plus filter columns)
- [ ] 2.2 `pushdown::RawRound` and the `StagedDecoder` trait (`tokenize`, `decode`, decode groups, `raw_identical`), and the round driver (group order, row selection without compaction, early exit, columns decoded once, one pass per nested field, raw prefilter for equality on raw-identical columns, rounds of `batch_size` rows, no round when no filter is evaluated); decide whether `core::record_filter` implements the prefilter or is deleted
- [ ] 2.3 `pushdown::IndexedScan` (index loading by format, clamp, chromosome check, split, ownership, `u64` positions); reports the filters the regions and the ownership check already answer; hands out index query results as borrowed lines, not one owned string per record
- [ ] 2.4 `pushdown::classify_filters`
- [ ] 2.5 Unit tests for each; `IndexedScan` reuses the cases fixed in #282

## 3. Benchmark gate
- [ ] 3.1 Benchmark GFF and GTF on GENCODE: full scan, `chrom` plus range, `type = 'gene'`, attribute equality at low and high selectivity; local, BGZF and indexed; three readers: old, new with pushdown off, new with pushdown on
- [ ] 3.2 Per format, declare the raw-identical columns for the prefilter and measure its gain (rule in `design.md`)
- [ ] 3.3 Per format, time decoding each group on a fixture and confirm the declared group order
- [ ] 3.4 Measure peak memory for a narrow filtered query over wide records (long-read BAM, many-sample VCF) against today's reader; expected at most about one more copy of the columns the query uses

## 4. Migrate formats, one PR each
- [ ] 4.1 GFF and GTF; delete both `filter_utils` evaluators and region helpers
- [ ] 4.2 pairs (closes #285)
- [ ] 4.3 VCF and BCF (closes #288 items 2, 3 and 5; item 4 through `IndexedScan`)
- [ ] 4.4 BAM and CRAM (closes #286; #283 ownership part)
- [ ] 4.5 BigBed/BigWig and ensembl-cache (closes #290, #287 item 1)
- [ ] 4.6 Remove unused parts of `core::record_filter`, `genomic_filter` and the six `build_noodles_region` copies

## 5. Follow-up decision
- [ ] 5.1 For each migrated format, evaluate declaring `Exact` pushdown (removes the second filter and lets `LIMIT` reach filtered scans)
- [ ] 5.2 Update the pushdown section of the docs and the changelog
