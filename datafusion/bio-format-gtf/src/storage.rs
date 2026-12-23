use async_compression::tokio::bufread::GzipDecoder;
use bytes::Bytes;
use datafusion_bio_format_core::object_storage::{
    ObjectStorageOptions, get_compression_type, get_remote_stream, get_remote_stream_bgzf_async,
    get_remote_stream_gz_async,
};
use flate2::read::MultiGzDecoder;
use opendal::FuturesBytesStream;
use std::fs::File;
use std::io::{BufRead, BufReader, Error};
use std::path::Path;
use tokio::io::AsyncBufReadExt;
use tokio_util::io::StreamReader;

/// A parsed GTF record with all 9 fields
pub struct GtfRecord {
    /// Sequence ID (chromosome/contig name)
    pub seqid: String,
    /// Source of the annotation
    pub source: String,
    /// Feature type
    pub ty: String,
    /// Start position (1-based, inclusive)
    pub start: u32,
    /// End position (1-based, inclusive)
    pub end: u32,
    /// Score or None if not provided
    pub score: Option<f32>,
    /// Strand direction
    pub strand: String,
    /// Phase as a string for parsing flexibility
    pub phase: String,
    /// Raw attribute string in GTF format
    pub attributes: String,
}

/// Trait for unified GTF record access
///
/// Returns borrowed `&str` references to avoid per-record allocations in hot paths.
pub trait GtfRecordTrait {
    /// Returns the reference sequence name (seqid) field
    fn reference_sequence_name(&self) -> &str;
    /// Returns the start position (1-based, inclusive)
    fn start(&self) -> u32;
    /// Returns the end position (1-based, inclusive)
    fn end(&self) -> u32;
    /// Returns the feature type
    fn ty(&self) -> &str;
    /// Returns the source of this annotation
    fn source(&self) -> &str;
    /// Returns the score, or None if score is not available
    fn score(&self) -> Option<f32>;
    /// Returns the strand ('+', '-', or '.')
    fn strand(&self) -> &str;
    /// Returns the phase (0, 1, 2) for coding features, or None if not applicable
    fn phase(&self) -> Option<u8>;
    /// Returns the raw attributes string
    fn attributes_string(&self) -> &str;
}

impl GtfRecordTrait for GtfRecord {
    fn reference_sequence_name(&self) -> &str {
        &self.seqid
    }

    fn start(&self) -> u32 {
        self.start
    }

    fn end(&self) -> u32 {
        self.end
    }

    fn ty(&self) -> &str {
        &self.ty
    }

    fn source(&self) -> &str {
        &self.source
    }

    fn score(&self) -> Option<f32> {
        self.score
    }

    fn strand(&self) -> &str {
        &self.strand
    }

    fn phase(&self) -> Option<u8> {
        self.phase.parse().ok()
    }

    fn attributes_string(&self) -> &str {
        &self.attributes
    }
}

/// Local GTF file reader supporting plain, GZIP, and BGZF compressed files
pub enum GtfLocalReader {
    /// Plain text reader
    Plain(BufReader<File>),
    /// GZIP compressed reader
    Gzip(Box<BufReader<MultiGzDecoder<File>>>),
    /// BGZF compressed reader (block-gzipped, used with tabix indexes)
    Bgzf(Box<BufReader<noodles_bgzf::io::Reader<File>>>),
}

impl GtfLocalReader {
    /// Create a new GTF local reader, auto-detecting compression.
    ///
    /// For `.gz` files, checks the BGZF magic bytes to distinguish BGZF from plain GZIP.
    pub fn new(file_path: &str) -> Result<Self, Error> {
        let path = Path::new(file_path);

        if file_path.ends_with(".gz") || file_path.ends_with(".gzip") {
            // Check if this is BGZF by reading the first few bytes
            if is_bgzf(path)? {
                let file = File::open(path)?;
                let bgzf_reader = noodles_bgzf::io::Reader::new(file);
                Ok(GtfLocalReader::Bgzf(Box::new(BufReader::new(bgzf_reader))))
            } else {
                let file = File::open(path)?;
                let decoder = MultiGzDecoder::new(file);
                Ok(GtfLocalReader::Gzip(Box::new(BufReader::new(decoder))))
            }
        } else {
            let file = File::open(path)?;
            Ok(GtfLocalReader::Plain(BufReader::new(file)))
        }
    }

    /// Convert into a synchronous iterator of GTF records
    pub fn into_sync_iterator(self) -> GtfSyncIterator {
        match self {
            GtfLocalReader::Plain(reader) => GtfSyncIterator {
                lines: Box::new(reader.lines()),
            },
            GtfLocalReader::Gzip(reader) => GtfSyncIterator {
                lines: Box::new((*reader).lines()),
            },
            GtfLocalReader::Bgzf(reader) => GtfSyncIterator {
                lines: Box::new((*reader).lines()),
            },
        }
    }
}

/// Async remote GTF file reader supporting plain, GZIP, and BGZF compressed streams
#[allow(clippy::large_enum_variant)]
pub enum GtfRemoteReader {
    /// Plain text remote reader
    Plain(tokio::io::BufReader<StreamReader<FuturesBytesStream, Bytes>>),
    /// GZIP compressed remote reader
    Gzip(tokio::io::BufReader<GzipDecoder<StreamReader<FuturesBytesStream, Bytes>>>),
    /// BGZF compressed remote reader
    Bgzf(
        tokio::io::BufReader<
            noodles_bgzf::r#async::io::Reader<StreamReader<FuturesBytesStream, Bytes>>,
        >,
    ),
}

impl GtfRemoteReader {
    /// Create a new remote GTF reader, auto-detecting compression.
    pub async fn new(
        file_path: String,
        object_storage_options: ObjectStorageOptions,
    ) -> Result<Self, Error> {
        use datafusion_bio_format_core::object_storage::CompressionType;

        let compression =
            get_compression_type(file_path.clone(), None, object_storage_options.clone())
                .await
                .map_err(Error::other)?;

        match compression {
            CompressionType::BGZF => {
                let inner = get_remote_stream_bgzf_async(file_path, object_storage_options)
                    .await
                    .map_err(Error::other)?;
                Ok(GtfRemoteReader::Bgzf(tokio::io::BufReader::new(inner)))
            }
            CompressionType::GZIP => {
                let inner = get_remote_stream_gz_async(file_path, object_storage_options)
                    .await
                    .map_err(Error::other)?;
                Ok(GtfRemoteReader::Gzip(tokio::io::BufReader::new(inner)))
            }
            _ => {
                let stream = get_remote_stream(file_path, object_storage_options, None)
                    .await
                    .map_err(Error::other)?;
                Ok(GtfRemoteReader::Plain(tokio::io::BufReader::new(
                    StreamReader::new(stream),
                )))
            }
        }
    }

    /// Read a line from the remote stream.
    pub async fn read_line(&mut self, buf: &mut String) -> Result<usize, Error> {
        match self {
            GtfRemoteReader::Plain(r) => r.read_line(buf).await,
            GtfRemoteReader::Gzip(r) => r.read_line(buf).await,
            GtfRemoteReader::Bgzf(r) => r.read_line(buf).await,
        }
    }
}

/// Check if a file is BGZF by examining magic bytes.
/// BGZF files start with `1f 8b 08 04` (gzip with FEXTRA) and contain
/// the BGZF extra field `42 43` at offset 12.
fn is_bgzf(path: &Path) -> Result<bool, Error> {
    use std::io::Read;
    let mut file = File::open(path)?;
    let mut buf = [0u8; 18];
    let n = file.read(&mut buf)?;
    if n < 18 {
        return Ok(false);
    }
    // Check gzip magic + FEXTRA flag
    if buf[0] != 0x1f || buf[1] != 0x8b || buf[2] != 0x08 || (buf[3] & 0x04) == 0 {
        return Ok(false);
    }
    // Check for BC extra field (BGZF signature)
    // Extra field starts at offset 12, first 2 bytes are subfield ID
    Ok(buf[12] == b'B' && buf[13] == b'C')
}

/// Synchronous iterator over GTF records
pub struct GtfSyncIterator {
    lines: Box<dyn Iterator<Item = Result<String, Error>> + Send>,
}

impl Iterator for GtfSyncIterator {
    type Item = Result<GtfRecord, Error>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            let line = match self.lines.next()? {
                Ok(line) => line,
                Err(e) => return Some(Err(e)),
            };

            // Skip comment lines and empty lines
            if line.starts_with('#') || line.is_empty() {
                continue;
            }

            return Some(parse_gtf_line(&line));
        }
    }
}

/// Parse a single GTF line into a GtfRecord
fn parse_gtf_line(line: &str) -> Result<GtfRecord, Error> {
    let fields: Vec<&str> = line.split('\t').collect();
    if fields.len() < 9 {
        return Err(Error::new(
            std::io::ErrorKind::InvalidData,
            format!("GTF line has {} fields, expected 9", fields.len()),
        ));
    }

    let score = if fields[5] == "." {
        None
    } else {
        fields[5].parse().ok()
    };

    Ok(GtfRecord {
        seqid: fields[0].to_string(),
        source: fields[1].to_string(),
        ty: fields[2].to_string(),
        start: fields[3].parse().map_err(|e| {
            Error::new(
                std::io::ErrorKind::InvalidData,
                format!("Invalid start position '{}': {e}", fields[3]),
            )
        })?,
        end: fields[4].parse().map_err(|e| {
            Error::new(
                std::io::ErrorKind::InvalidData,
                format!("Invalid end position '{}': {e}", fields[4]),
            )
        })?,
        score,
        strand: fields[6].to_string(),
        phase: fields[7].to_string(),
        attributes: fields[8].to_string(),
    })
}
