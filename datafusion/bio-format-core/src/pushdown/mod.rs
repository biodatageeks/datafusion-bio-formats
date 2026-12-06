//! Shared filter pushdown for format providers.
//!
//! A provider that accepts a filter in `supports_filters_pushdown` must return the rows
//! a post-scan filter returns. This module makes that hold by construction:
//!
//! - `ScanFilter` compiles the pushed predicates to DataFusion physical expressions and
//!   evaluates them on the Arrow arrays the scan emits, so the scan and DataFusion cannot
//!   disagree on NULL, `IN`, float ordering or converted values.
//! - `StagedDecoder` is the small per-format trait: split a record into raw fields and
//!   convert the columns of one raw field. `RoundDriver` keeps a round of records as
//!   columns of raw bytes (`RawRound`), decodes only what the filters read, one decode
//!   group at a time, narrows a row selection and decodes the rest of the projection for
//!   the surviving rows.
//! - `IndexedScan` plans TBI/CSI region queries: which regions to ask the index for,
//!   which record starts each of them owns, and which filters they already answer.
//! - `classify_filters` is the one implementation of `supports_filters_pushdown`.
//! - `LineReader`, `AsyncLineReader` and `IndexedLines` hand out borrowed lines of
//!   plain, gzip and BGZF input and of index query results.
//!
//! The pushdown is always `Inexact`: DataFusion re-checks every predicate above the scan,
//! so the scan may pass a row too many but must never drop one the predicate keeps.

mod driver;
mod indexed;
mod lines;
mod numbers;
mod round;
mod scan_filter;
mod stream;

pub use driver::{RoundDriver, ScanCounters, ScanSpec};
pub use indexed::{IndexedScan, IndexedScanPlan, QueryRegion, ScanRegion};
pub use lines::{AsyncLineReader, IndexedLines, LineReader, split_tab_fields, trim_line_end};
pub use numbers::{coordinate_beyond_u32, is_coordinate, parse_u32};
pub use round::{FieldDecoder, RawRound, Rows, StagedDecoder};
pub use scan_filter::{FilterStage, ScanFilter, classify_filters, region_filters};
pub use stream::{indexed_stream, remote_stream, sequential_stream};
