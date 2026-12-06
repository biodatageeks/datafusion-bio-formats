# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Fixed

- GFF and GTF: a start or end larger than 4,294,967,295 (the limit of the `UInt32`
  columns) now fails a query on every read path, unless a filter the scan evaluates
  shows that the query does not return that record. Sequential GFF reads used to drop such records silently, GTF reads
  failed on them for every query, and indexed GFF reads failed even when another
  filter excluded the record.
- GFF and GTF: a region query on an indexed file that is split over several partitions
  keeps the bounds of the query in every partition, also when one chromosome is queried
  with several ranges.
- GFF and GTF: files read through object storage (S3, GCS, Azure, HTTP) now return
  their attributes. They used to come back as NULL, and filters on attribute columns
  matched nothing.
- GFF: an indexed read no longer turns an unreadable start into 0, no longer drops
  records that have no attributes column, and keeps tabs inside the attributes column.
  All read paths now apply the same rules to a line: lines with fewer than eight
  fields, or with a start, end or score that is not a number, are skipped.
- GTF: reads through object storage and through an index now apply the rules of a
  local read to a line (they trimmed lines and reported errors differently), and
  `object_storage_options = None` is accepted for a remote file.
- GFF: a pushed filter on `start` now uses the output coordinate system, so
  0-based reads no longer lose rows at the boundary (#279).
- GFF: every percent escape in an attribute value is decoded once, identically
  in the nested column, the flattened columns and pushed filters (#280).
- GFF: pushed filters on `phase` (#281) and `score IN (...)` use the record
  field instead of looking for an attribute of that name, which returned no
  rows.
- GFF/GTF: a pushed filter on an attribute whose key is repeated in a record
  compares against the value that is emitted (GFF: the last one; GTF: the
  values joined with commas) instead of the first occurrence.
- GFF/GTF indexed reads: a chromosome that is not in the index, `start >= 0`,
  an empty range such as `end <= 0`, or a bound beyond what the index can
  address now give the matching rows (possibly none) instead of an error.
- GFF/GTF indexed reads: a feature on the last base a tabix index can hold
  (2^29) is no longer skipped.
- GFF/GTF: an index without chromosome names (a CSI may omit them) is treated
  as unusable and the file is read sequentially; a chromosome filter on such a
  file returned no rows. GFF also reads sequentially when its index cannot be
  opened.
- GFF: a `.csi` index is read as CSI. It was read as tabix, failed, and every
  query scanned the whole file. Region sizes are estimated from the CSI too,
  so a single large chromosome is split across partitions.
- GFF indexed reads: a `start` or `end` beyond the UInt32 column range
  (reachable through a CSI) is an error instead of being emitted as 0. The error
  is raised only for a record the query can return: an overlapping record
  that the region does not own, or that a pushed `end` comparison rejects, is
  skipped.
- GFF/GTF: pushed `score` filters leave NaN and signed-zero scores, and NaN
  literals, to DataFusion, whose total float order differs from plain float
  comparison; such rows were dropped in the scan.
- GFF/GTF indexed reads: when a region is split across partitions, each part
  keeps the bounds of the query, so a bounded query no longer reads (or fails
  on) the rest of the chromosome.

### Removed

- GFF and GTF: the per-format filter evaluation (`filter_utils.rs`), the per-record
  batch building, the per-format index size estimators and the `IndexedGffReader` /
  `IndexedGtfReader` types. `datafusion_bio_format_core::pushdown::IndexedScan`
  replaces them. The `GffTableProvider::new` and `GtfTableProvider::new` signatures and
  the table schemas are unchanged.

### Changed

- GFF and GTF read through a new shared module, `datafusion_bio_format_core::pushdown`.
  Filters are compiled by DataFusion and evaluated inside the scan on the values the
  scan emits, so a pushed filter returns exactly the rows a filter after the scan
  returns. Only the columns a query uses are decoded, and lines are no longer copied
  into a `String` per record. On GENCODE v50 (11.2 million records) `SELECT count(*)`
  on a GFF takes 0.7 s instead of 6.0 s, `SELECT *` with three attribute columns 3.4 s
  instead of 17 s, `WHERE type = 'gene'` 0.7 s instead of 5.9 s, and one chromosome of
  an indexed file 0.44 s instead of 2.0 s.
- GFF and GTF: `supports_filters_pushdown` now reports `Inexact` for every filter built
  from comparisons, `IN`, `BETWEEN`, `LIKE`, `IS NULL`, a few string functions that
  cannot fail (`upper`, `lower`, `length`, `starts_with`, `ends_with`, `contains`,
  `trim`) and their `AND`/`OR`/`NOT` combinations on the table's columns (it reported
  `Unsupported` for `IS NULL`, `OR`, `LIKE` and `NOT IN` before). When a query also
  filters with anything else (another function, a function a session registered under
  one of these names, arithmetic, a cast that can fail), the scan removes no row and
  selects no index region: DataFusion filters alone, so that an error such a filter
  raises is neither hidden nor raised early by the scan. The filters of such a query
  are still reported `Inexact`; the scan uses the ones it can evaluate only to drop a
  record whose start or end does not fit its column. This covers the filters DataFusion
  shows the table: it keeps a volatile filter (one that calls `random()`, for example)
  to itself, so the scan cannot take such a filter into account.
- GFF and GTF: on an indexed file, filters on `chrom` (equality or `IN`) and on `start`
  are answered by the index and not evaluated again by the scan.
- GFF and GTF: text is checked for valid UTF-8 only in the columns a query returns. A
  file with an invalid byte in a column the query does not read used to fail.
- GFF and GTF: an indexed scan whose filters select no region (a chromosome the index
  does not list, or an empty range) is planned as an empty scan and opens no file.
- GTF: the compression of a local file is detected from its first bytes, as for GFF. A
  file was read as plain text unless its name ended in `.gz` or `.gzip`.
- Local FASTQ files read as one partition are decoded synchronously, by the
  same batch loop as the parallel BGZF and byte-range strategies, instead of
  through a per-record async stream. This covers plain gzip (now decompressed
  with `flate2`'s multi-member decoder, zlib-rs backend), BGZF without a
  `.gzi` index, and uncompressed files at `target_partitions = 1`. On a
  4.25M-read file at one partition: gzip 4.1-4.4 s -> 2.0-2.1 s, BGZF without
  an index -15%, uncompressed -35%; indexed BGZF is unchanged. Remote files
  keep the async path. The new `scan_throughput` example measures this.
- Bumped DataFusion from 53.0.0 to 55.2.0 (arrow/parquet 59.3.2, MSRV 1.94).
  DataFusion 55 removes `as_any` from its provider/plan traits, makes
  `ExecutionPlan::apply_expressions` required, and returns
  `Arc<Statistics>` from `partition_statistics`; every table provider and
  execution plan in this workspace was updated accordingly. The bump also
  picks up DataFusion's fix for external-sort merge reservation starvation
  under `FairSpillPool` (apache/datafusion#20642).
- S3 reads honour `chunk_size` / `concurrent_fetches` like GCS and HTTP already
  did: with `concurrent_fetches > 1` a whole-object read is split into parallel
  ranged GETs (the AWS CLI's strategy), which read a public 89 MB A3M about
  1.7x faster than the single sequential GET that was hard-coded for S3.
  `concurrent_fetches <= 1` (or `None`) keeps the one streaming GET, so nothing changes
  for callers on the default and no HEAD preflight is introduced for them;
  when a backend refuses the HEAD, the read falls back to one request. This
  fallback now applies to full-object streams on every remote backend (S3,
  GCS, HTTP, and Azure), as it already did for BGZF readers.
- The S3 region is no longer re-detected on every open: `AWS_REGION` /
  `AWS_DEFAULT_REGION` short-circuit detection (the old `unwrap_or` chain
  evaluated `detect_region` eagerly); empty values count as unset. A detected
  region is cached per bucket for the process, and concurrent opens of the
  same bucket share the detection. Failed or cancelled detections can be retried.
- PGEN text companions are now streamed: the `.pvar` (plain, gzip, or zstd) is
  decoded and parsed in bounded, newline-aligned blocks on a worker pool, and
  the parsed variants live in a columnar `PvarTable` (interned contigs,
  positions, and one byte arena for IDs and alleles) instead of one heap
  struct per row. Transient memory no longer grows with the companion, and
  the resident table costs tens of bytes per variant rather than hundreds.
- PGEN `PgenReadOptions` defaults: `max_companion_bytes` 512 MiB → 4 GiB,
  `max_decompressed_companion_bytes` 1 GiB → 16 GiB, `max_variants`
  100M → 250M, so the published PGS Catalog 1000 Genomes panels
  (`pgsc_1000G_v1`, 75–85M variants, 541–592 MiB `.pvar.zst`) open with
  default options. `max_variants` above `u32::MAX` is rejected.
- PGEN scans represent their variant selection compactly (`All`, `Range`,
  or `u32` indices) instead of a `Vec<usize>` of every selected row.

### Fixed

- Remote reads no longer retry forever when a request fails mid-stream (for
  example a truncated body, a timeout or a connection reset). The OpenDAL
  revision we pinned reported almost every read error as
  `io::ErrorKind::Interrupted`. tokio 1.54, which DataFusion 55 requires,
  retries `Interrupted` inside `read_until` / `read_exact` / `read_to_end`, the
  same as std. Each retry made OpenDAL reopen a ranged GET, so the error never
  reached the caller and `max_retries` was ignored. This is what hung the BED
  remote-reader test in CI. Moved `opendal` from git rev `1755db1` to the
  0.59.5 release, which maps these errors to `Other` (apache/opendal#7940).
  The release no longer pulls the `reqsign 0.16` / `jsonwebtoken` chain that
  the git pin was avoiding.
- GCS with `allow_anonymous = true` (the default) still signs with ambient
  credentials when they exist (`GOOGLE_APPLICATION_CREDENTIALS` or the gcloud
  ADC file), and goes anonymous only when there are none. OpenDAL 0.57
  replaced that fallback with `skip_signature`, which never signs, so it is now
  decided in `bio-format-core`. S3 already never signed with `allow_anonymous`
  and is unchanged.
- Ensembl cache transcripts take `cds_start`/`cds_end` from the translation
  (`start`/`end` on the unedited `start_exon`/`end_exon`), as Ensembl's
  `Transcript::coding_region_start/end` does, instead of mapping
  `cdna_coding_start/end` through the raw exons. RefSeq transcripts with a cDNA
  indel `_rna_edit` upstream of a bound no longer get that bound shifted by the
  edit length (614 transcripts in the VEP 116 merged cache, e.g. PTEN
  NM_001304718.2, HTT NM_002111.8, ALMS1 NM_015120.4). The translation-derived
  bound is no longer dropped when it lies outside the transcript span, since
  Ensembl applies no such check (biodatageeks/vepyr#214).
- PGEN companion limit errors name the option to raise
  (`max_companion_bytes`, `max_decompressed_companion_bytes`) and its
  configured value, as `max_variants` and `max_samples` already did
  (biodatageeks/polars-bio#453).
- FASTQ gzip reader now decodes all members of multi-member (concatenated /
  block) gzip files (pigz, bgzip-as-gzip, fastp, etc.). Previously only the first
  gzip member was read, causing silent truncation or an `UnexpectedEof` crash
  depending on where the member boundary fell. Covers local and remote gz paths.
- FASTA, VCF, GFF, GTF, BED, and Pairs readers now also decode all members of
  multi-member gzip files (follow-up to the FASTQ fix). The async local gz
  readers (FASTA/VCF/GFF/BED) use `gzip_multi_member_decoder` and the sync gz
  readers (GFF/GTF/Pairs) use `flate2::read::MultiGzDecoder`. As part of this,
  BED's local and remote readers gained the previously-missing (and unwired)
  GZIP branch, and the Pairs header reader now distinguishes plain gzip from
  BGZF (by the BGZF `BC` extra subfield) so plain-gzip Pairs files load
  correctly. Each format has multi-member gzip regression tests.

### Added

- Ensembl cache transcripts gain a `translation_seq_edits` column,
  `List<Struct<code, start, end, alt_seq>>`, read from
  `_variation_effect_feature_cache->{seq_edits}`: the translation SeqEdits
  (`initial_met`, `_selenocysteine`, `amino_acid_sub`, `_stop_codon_rt`) that
  VEP applies to the reference peptide. It is the only offline copy, since the
  VEP dumper deletes the translation's attributes. NULL when the key is absent
  (untranslated transcripts), `[]` when present and empty; entries keep source
  order and an empty `alt_seq` stays `""`. The column is additive and nothing
  reads it yet (biodatageeks/vepyr#241, #205).
- `gzip_multi_member_decoder` helper in `bio-format-core` for multi-member gzip decoding
- CRAM file format support with reference-based compression
- FASTA file format support for biological sequences
- GFF file format support for genome annotations
- BED file format support for genomic intervals
- BAM file format support for sequence alignments
- VCF file format support for genetic variants with case-sensitive INFO/FORMAT fields
- FASTQ file format support with parallel BGZF reading
- Ensembl VEP cache source metadata for explicit `ensembl`, `merged`, and
  `refseq` cache modes, including RefSeq cache schema support
- Core utilities crate with object storage support (GCS, S3, Azure)
- Comprehensive documentation for all crates with usage examples
- CI workflow with formatting, linting, documentation, and testing checks
- Dependabot configuration for automated dependency updates
- Apache-2.0 licensing
- Workspace metadata inheritance across all crates

### Changed

- Upgraded DataFusion to version 50.3.0
- **BREAKING**: `datafusion-bio-format-ensembl-cache` table providers now
  require an explicit `EnsemblCacheOptions::with_cache_source_type(...)` value,
  and `translation_core_schema` / `translation_sift_schema` require a
  `CacheSourceType` argument so generated schemas carry cache source metadata
- Enhanced README with badges, quick start examples, and development instructions
- Improved crate-level documentation with `#![warn(missing_docs)]` lint

### Fixed

- Preserved case sensitivity for VCF INFO and FORMAT fields
- GTF `attr_fields` now concatenates duplicate attribute keys with commas instead of silently dropping subsequent values (#164)

## [0.1.0] - 2025-01-XX

### Added

- Initial release of datafusion-bio-formats workspace
- Support for 8 bioinformatics file formats (FASTQ, VCF, BAM, BED, GFF, FASTA, CRAM)
- Integration with Apache DataFusion query engine
- Cloud storage support via OpenDAL
- BGZF parallel reading for compressed genomic files

[Unreleased]: https://github.com/biodatageeks/datafusion-bio-formats/compare/v0.1.0...HEAD
[0.1.0]: https://github.com/biodatageeks/datafusion-bio-formats/releases/tag/v0.1.0
