## ADDED Requirements

### Requirement: Pushed filters agree with emitted values
A table provider that accepts a filter in `supports_filters_pushdown` SHALL return, for every
query, the same rows as the same query evaluated on a fully materialized copy of the table.

#### Scenario: Predicate on a converted column
- **WHEN** a 0-based GFF table is queried with `start = 99` and the file holds a feature starting at 1-based position 100
- **THEN** the feature is returned

#### Scenario: Predicate the scan cannot evaluate
- **WHEN** a pushed predicate uses a function, literal type or column the scan does not understand
- **THEN** the scan keeps the row and DataFusion's own filter decides

#### Scenario: Float ordering
- **WHEN** a `score` column holds NaN and the query is `score > 30`
- **THEN** the result is the one DataFusion gives on the materialized table

### Requirement: One shared filter evaluation
Format crates SHALL evaluate pushed filters only through `bio-format-core::pushdown`, on the
Arrow values the scan emits, and SHALL NOT contain their own predicate evaluation.

#### Scenario: New format
- **WHEN** a new format provider implements `StagedDecoder`
- **THEN** filter pushdown works for every column of its schema without format-specific predicate code

#### Scenario: Expensive columns
- **WHEN** a query filters on a fixed column and selects an attribute column
- **THEN** attributes are decoded only for the rows the fixed-column predicate keeps

#### Scenario: Narrow query over wide records
- **WHEN** a filtered query selects two fixed columns from a file whose records are tens of kilobytes each
- **THEN** the scan holds, per partition, only the parts of at most `batch_size` records that the filters or the projection can still need, and emits batches of the session's `batch_size`

#### Scenario: Scan without a filter to evaluate
- **WHEN** no filter is pushed, or every pushed filter is answered by the index
- **THEN** records are decoded directly into the output and none is held

#### Scenario: Predicate answered by the index
- **WHEN** an indexed scan is planned from `chrom = 'chr1' AND start >= 1000` and the query also filters on `type`
- **THEN** the scan evaluates only the `type` predicate, and the result equals the one from the materialized table

#### Scenario: Several fields of one decode group
- **WHEN** a query filters on two INFO fields of a VCF
- **THEN** both are decoded in one pass over the record and no per-sample column is decoded for a rejected row

#### Scenario: Filter and projection in one nested field
- **WHEN** a query filters on one GFF attribute and selects another
- **THEN** the attributes field of a row is parsed once, not once for the filter and again for the projection

#### Scenario: Equality on a column emitted unchanged
- **WHEN** a query filters with `type = 'gene'` and the format declares that `type` is emitted as its raw field
- **THEN** a record with another type may be rejected before it is held, and the result equals the one obtained with that check disabled

### Requirement: One shared indexed-scan planner
Providers that read through a TBI, CSI, BAI or CRAI index SHALL obtain their index queries
and sub-region ownership from `bio-format-core::pushdown`.

#### Scenario: Chromosome not in the index
- **WHEN** a query names a chromosome the index does not list, alone or inside an `IN` list
- **THEN** that chromosome contributes zero rows and the query does not fail

#### Scenario: Bound outside the index range
- **WHEN** a query bound is 0, is above the largest position the index accepts, or makes the range empty
- **THEN** the matching rows (possibly none) are returned and the query does not fail

#### Scenario: Region split across partitions
- **WHEN** one chromosome is split into several sub-regions
- **THEN** every record is returned exactly once, and no sub-region reads past the bounds of the query

#### Scenario: CSI index
- **WHEN** a file has only a `.csi` index
- **THEN** the indexed path is used, including size estimates for splitting

### Requirement: Pushdown conformance test
Every provider that accepts a pushed filter SHALL run the shared differential test in CI on
at least one plain, one compressed and one indexed fixture.

#### Scenario: Regression in a format reader
- **WHEN** a change makes a pushed predicate return different rows than the materialized table
- **THEN** the conformance test of that format fails and names the predicate and both row counts

#### Scenario: Split scan baseline
- **WHEN** the conformance test runs with several partitions
- **THEN** the rows are also compared, including duplicates, with a one-partition scan
