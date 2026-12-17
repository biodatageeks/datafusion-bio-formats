//! Record batch streams of the three read paths: a local file read sequentially, any
//! input read through object storage, and the regions of an index.
//!
//! All three feed borrowed lines to one [`RoundDriver`], so a format behaves the same
//! whichever way its file is read.

use super::driver::{RoundDriver, ScanSpec};
use super::indexed::{IndexedScan, ScanRegion};
use super::lines::{AsyncLineReader, IndexedLines, LineReader};
use super::round::StagedDecoder;
use crate::object_storage::ObjectStorageOptions;
use async_stream::try_stream;
use datafusion::arrow::array::RecordBatch;
use datafusion::common::{DataFusionError, Result};
use futures::Stream;
use std::sync::Arc;

/// Lines a scan takes in before it lets the runtime run other tasks, whether or not it
/// emitted a batch meanwhile. A scan whose filter rejects every record emits none, so
/// without this bound it would read its whole input in one poll, and could not be
/// cancelled before the end.
const LINES_PER_POLL: usize = 65_536;

/// Reads a local plain, gzip or BGZF file from its first to its last record.
pub fn sequential_stream<D: StagedDecoder>(
    path: String,
    options: ObjectStorageOptions,
    spec: Arc<ScanSpec<D>>,
    batch_size: usize,
) -> impl Stream<Item = Result<RecordBatch>> + Send {
    try_stream! {
        let mut reader = LineReader::open(&path, &options).await?;
        let mut driver = RoundDriver::new(spec, batch_size);
        let mut taken = 0usize;
        loop {
            let mut full = false;
            let end = reader
                .feed(|line: &[u8]| -> Result<bool> {
                    full = driver.push_line(line)?;
                    taken += 1;
                    Ok(full || taken >= LINES_PER_POLL)
                })?;
            if end {
                break;
            }
            if full {
                driver.process()?;
                while let Some(batch) = driver.pop_batch() {
                    yield batch;
                }
            }
            if taken >= LINES_PER_POLL {
                taken = 0;
                tokio::task::yield_now().await;
            }
        }
        driver.finish()?;
        while let Some(batch) = driver.pop_batch() {
            yield batch;
        }
    }
}

/// Reads any input the object storage layer can open, from its first to its last
/// record. The records go through the same tokenizer and decoder as a local file.
pub fn remote_stream<D: StagedDecoder>(
    path: String,
    options: ObjectStorageOptions,
    spec: Arc<ScanSpec<D>>,
    batch_size: usize,
) -> impl Stream<Item = Result<RecordBatch>> + Send {
    try_stream! {
        let mut reader = AsyncLineReader::open(&path, &options).await?;
        let mut driver = RoundDriver::new(spec, batch_size);
        let mut taken = 0usize;
        loop {
            let mut full = false;
            let end = reader
                .feed(|line: &[u8]| -> Result<bool> {
                    full = driver.push_line(line)?;
                    taken += 1;
                    Ok(full || taken >= LINES_PER_POLL)
                })
                .await?;
            if end {
                break;
            }
            if full {
                driver.process()?;
                while let Some(batch) = driver.pop_batch() {
                    yield batch;
                }
            }
            if taken >= LINES_PER_POLL {
                taken = 0;
                tokio::task::yield_now().await;
            }
        }
        driver.finish()?;
        while let Some(batch) = driver.pop_batch() {
            yield batch;
        }
    }
}

/// Reads the regions of one partition of an indexed scan of a local BGZF file.
///
/// For each region the index names the chunks to read; a record is emitted when it is
/// on the region's reference sequence and the region owns its start.
pub fn indexed_stream<D: StagedDecoder>(
    path: String,
    index: Arc<IndexedScan>,
    regions: Vec<ScanRegion>,
    spec: Arc<ScanSpec<D>>,
    batch_size: usize,
) -> impl Stream<Item = Result<RecordBatch>> + Send {
    try_stream! {
        let mut lines = IndexedLines::open(&path)?;
        let mut driver = RoundDriver::new(spec, batch_size);
        // One budget for the partition: many small regions yield as often as a large one.
        let mut taken = 0usize;
        for region in &regions {
            let chunks = index.chunks(region).map_err(|error| {
                DataFusionError::Execution(format!(
                    "index query for '{}' failed: {error}",
                    region.chrom
                ))
            })?;
            lines.query(chunks);
            loop {
                let mut full = false;
                let end = lines
                    .feed(|line: &[u8]| -> Result<bool> {
                        full = driver.push_region_line(line, region)?;
                        taken += 1;
                        Ok(full || taken >= LINES_PER_POLL)
                    })?;
                if end {
                    break;
                }
                if full {
                    driver.process()?;
                    while let Some(batch) = driver.pop_batch() {
                        yield batch;
                    }
                }
                if taken >= LINES_PER_POLL {
                    taken = 0;
                    tokio::task::yield_now().await;
                }
            }
        }
        driver.finish()?;
        while let Some(batch) = driver.pop_batch() {
            yield batch;
        }
    }
}
