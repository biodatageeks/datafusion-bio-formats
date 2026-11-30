use datafusion_bio_format_core::companion::{CompanionRule, companion_candidates};
use datafusion_bio_format_core::line_source::{
    LineSource, is_local, local_path, open_lines, resolve_compression,
};
use datafusion_bio_format_core::object_storage::{
    CompressionType, ObjectStorageOptions, RemoteObject, StorageType, get_storage_type,
    gzip_multi_member_decoder,
};
use noodles_bgzf as bgzf;
use std::{io, ops::Range, sync::Arc};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncSeekExt, BufReader};
use tokio_util::io::StreamReader;

const MAX_BOUNDARY_LOOKAHEAD: u64 = 64 * 1024;
const MAX_BGZF_BLOCK_SIZE: u64 = 65_536;

#[derive(Debug, Clone)]
enum Source {
    Local(String),
    Remote(RemoteObject),
}

impl Source {
    async fn bytes(&self, r: Range<u64>) -> io::Result<LineSource> {
        match self {
            Self::Local(path) => {
                let mut f = tokio::fs::File::open(path).await?;
                f.seek(io::SeekFrom::Start(r.start)).await?;
                Ok(Box::new(BufReader::new(f.take(r.end - r.start))))
            }
            Self::Remote(obj) => {
                let stream = obj.stream_range(r).await.map_err(io::Error::other)?;
                Ok(Box::new(BufReader::new(StreamReader::new(stream))))
            }
        }
    }
}

/// Pairs of uncompressed and compressed offsets at BGZF block starts.
#[derive(Debug)]
pub(crate) struct Layout {
    src: Source,
    physical: u64,
    logical: u64,
    blocks: Vec<(u64, u64)>,
}

impl Layout {
    fn compressed_range(&self, r: &Range<u64>) -> (u64, Range<u64>) {
        // Include the block containing r.start. A block starting at r.end
        // belongs to the next range.
        let first = self
            .blocks
            .partition_point(|&(u, _)| u <= r.start)
            .saturating_sub(1);
        let last = self.blocks.partition_point(|&(u, _)| u < r.end);
        let (logical, physical) = self.blocks[first];
        let end = self.blocks.get(last).map_or(self.physical, |p| p.1);
        (logical, physical..end)
    }
    async fn lines(&self, r: Range<u64>) -> io::Result<LineSource> {
        if self.blocks.is_empty() {
            return self.src.bytes(r).await;
        }
        let (logical, physical) = self.compressed_range(&r);
        let raw = self.src.bytes(physical).await?;
        let mut reader = bgzf::r#async::io::Reader::new(raw);
        tokio::io::copy(
            &mut (&mut reader).take(r.start - logical),
            &mut tokio::io::sink(),
        )
        .await?;
        Ok(Box::new(BufReader::new(reader.take(r.end - r.start))))
    }
    async fn align(&self, target: u64, lookahead: u64) -> io::Result<Option<u64>> {
        // Look back four bytes for "//\r\n" plus one for the preceding newline.
        // Discarding the first partial line then preserves a terminator ending
        // at the target and keeps an indented "//" from looking like one.
        let mut pos = target.saturating_sub(5);
        let end = target.saturating_add(lookahead).min(self.logical);
        if matches!(self.src, Source::Remote(_))
            && !self.blocks.is_empty()
            && self.compressed_range(&(pos..end)).1 == (0..self.physical)
        {
            return Ok(None);
        }
        let mut reader = self.lines(pos..end).await?;
        let mut line = Vec::new();
        if pos > 0 {
            pos += reader.read_until(b'\n', &mut line).await? as u64;
        }
        while pos < end {
            line.clear();
            let n = reader.read_until(b'\n', &mut line).await?;
            if n == 0 {
                break;
            }
            pos += n as u64;
            // A window ending in the middle of a line cannot establish a boundary.
            if pos >= target
                && pos < self.logical
                && line.ends_with(b"\n")
                && line.trim_ascii_end() == b"//"
            {
                return Ok(Some(pos));
            }
        }
        Ok(None)
    }
}

#[derive(Debug, Clone)]
pub(crate) enum Slice {
    Whole,
    Range(Arc<Layout>, Range<u64>),
    Sequential(RemoteObject, CompressionType),
}

impl Slice {
    pub(crate) fn starts_at_file_beginning(&self) -> bool {
        !matches!(self, Self::Range(_, range) if range.start != 0)
    }

    pub(crate) async fn open(
        &self,
        path: &str,
        opts: &ObjectStorageOptions,
    ) -> io::Result<LineSource> {
        match self {
            Self::Range(layout, r) => layout.lines(r.clone()).await,
            Self::Whole => open_lines(path, opts, None).await,
            Self::Sequential(obj, compression) => {
                let raw = BufReader::new(StreamReader::new(
                    obj.stream_single_request()
                        .await
                        .map_err(io::Error::other)?,
                ));
                match compression {
                    CompressionType::NONE => Ok(Box::new(raw)),
                    CompressionType::BGZF => Ok(Box::new(BufReader::new(
                        bgzf::r#async::io::Reader::new(raw),
                    ))),
                    CompressionType::GZIP => {
                        Ok(Box::new(BufReader::new(gzip_multi_member_decoder(raw))))
                    }
                    other => Err(io::Error::new(
                        io::ErrorKind::Unsupported,
                        format!("unsupported compression {other:?}"),
                    )),
                }
            }
        }
    }
}

/// Derive the same block offsets as a GZI from BSIZE and ISIZE, without
/// inflating the blocks. Retain only offsets and one compressed block.
async fn block_index(
    source: &Source,
    size: u64,
    index: Option<bgzf::gzi::Index>,
) -> io::Result<(Vec<(u64, u64)>, u64)> {
    let mut offsets = Vec::new();
    let (mut physical, mut logical) = (0u64, 0u64);
    if let Some(index) = index {
        for &(next_physical, next_logical) in index.as_ref() {
            if next_physical <= physical
                || next_physical >= size
                || next_logical <= logical
                || next_logical - logical > MAX_BGZF_BLOCK_SIZE
            {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "invalid GZI offset",
                ));
            }
            offsets.push((logical, physical));
            (physical, logical) = (next_physical, next_logical);
        }
    }
    let mut src = source.bytes(physical..size).await?;
    let mut block = Vec::new();
    while physical < size {
        let mut header = [0u8; 18];
        src.read_exact(&mut header).await?;
        // The noodles decoder expects an 18-byte BGZF header. XLEN is six,
        // with the BC subfield at byte 12 and its two-byte BSIZE at byte 16.
        if header[..4] != [31, 139, 8, 4] || header[10..16] != [6, 0, b'B', b'C', 2, 0] {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "invalid BGZF block header",
            ));
        }
        let n = usize::from(u16::from_le_bytes([header[16], header[17]])) + 1;
        if n < 26 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "invalid BGZF block size",
            ));
        }
        block.resize(n - 18, 0);
        src.read_exact(&mut block).await?;
        let length = u32::from_le_bytes(block[block.len() - 4..].try_into().unwrap());
        if u64::from(length) > MAX_BGZF_BLOCK_SIZE {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "invalid BGZF uncompressed size",
            ));
        }
        if length > 0 {
            offsets.push((logical, physical));
        }
        physical += n as u64;
        logical += u64::from(length);
    }
    Ok((offsets, logical))
}

/// Read a conventional remote index only if its size is consistent with a GZI for this object.
async fn remote_gzi(
    path: &str,
    opts: &ObjectStorageOptions,
    size: u64,
) -> Option<bgzf::gzi::Index> {
    let path = companion_candidates(path, &[CompanionRule::AppendSuffix(".gzi".into())])
        .ok()?
        .pop()?;
    let object = RemoteObject::open(path, opts.clone()).await.ok()?;
    // Probe the count first. Some HTTP servers serve the data object even at the
    // companion URL. Each GZI entry represents a BGZF block of at least 26 bytes.
    let stream = object.stream_range(0..8).await.ok()?;
    let entries = StreamReader::new(stream).read_u64_le().await.ok()?;
    if entries == 0 || entries > size / 26 {
        return None;
    }
    let index_size = 8 + 16 * entries;
    let bytes = object.read_range(0..index_size).await.ok()?;
    let index = bgzf::gzi::io::Reader::new(bytes.as_ref())
        .read_index()
        .ok()?;
    // A complete GZI leaves at most the last data block and the 28-byte EOF marker.
    let &(last, _) = index.as_ref().last()?;
    (last > 0 && last < size && size - last <= MAX_BGZF_BLOCK_SIZE + 28).then_some(index)
}

async fn remote_prefix(obj: &RemoteObject) -> Option<(u64, CompressionType)> {
    let size = obj.size().await.ok()?;
    if size < 2 {
        return None;
    }
    let end = size.min(18);
    let stream = obj.stream_range(0..end).await.ok()?;
    // Stop even if an HTTP server ignores the Range header and sends the whole object.
    let mut header = Vec::new();
    StreamReader::new(stream)
        .take(end + 1)
        .read_to_end(&mut header)
        .await
        .ok()?;
    (header.len() as u64 == end).then(|| (size, CompressionType::from_header(&header)))
}

pub(crate) async fn partitions(
    path: &str,
    opts: &ObjectStorageOptions,
    n: usize,
) -> io::Result<Vec<Slice>> {
    if n <= 1 && !matches!(get_storage_type(path.into()), StorageType::HTTP) {
        return Ok(vec![Slice::Whole]);
    }
    if is_local(path) {
        let compression = resolve_compression(path, opts).await?;
        if compression == CompressionType::GZIP {
            return Ok(vec![Slice::Whole]);
        }
        let path = local_path(path);
        let src = Source::Local(path.to_owned());
        let physical = tokio::fs::metadata(path).await?.len();
        let (blocks, logical) = if compression == CompressionType::BGZF {
            let index = match bgzf::gzi::r#async::fs::read(format!("{path}.gzi")).await {
                Ok(index) => Some(index),
                Err(e) if e.kind() == io::ErrorKind::NotFound => None,
                Err(e) => return Err(e),
            };
            block_index(&src, physical, index).await?
        } else {
            (Vec::new(), physical)
        };
        return split(
            Layout {
                src,
                physical,
                logical,
                blocks,
            },
            n,
            Slice::Whole,
        )
        .await;
    }

    let obj = RemoteObject::open(path.to_owned(), opts.clone())
        .await
        .map_err(io::Error::other)?;
    let probe = if n > 1 && opts.compression_type != Some(CompressionType::GZIP) {
        remote_prefix(&obj).await
    } else {
        None
    };
    let Some((physical, detected)) = probe else {
        let compression = resolve_compression(path, opts).await?;
        return Ok(vec![Slice::Sequential(obj, compression)]);
    };
    let compression = opts
        .compression_type
        .clone()
        .filter(|c| *c != CompressionType::AUTO)
        .unwrap_or(detected);
    let src = Source::Remote(obj.clone());
    let sequential = Slice::Sequential(obj, compression.clone());
    let (blocks, logical) = match compression {
        CompressionType::NONE => (Vec::new(), physical),
        CompressionType::BGZF => {
            let Some(index) = remote_gzi(path, opts, physical).await else {
                return Ok(vec![sequential]);
            };
            let Ok(layout) = block_index(&src, physical, Some(index)).await else {
                // A stale optional index must not prevent a sequential scan.
                return Ok(vec![sequential]);
            };
            layout
        }
        _ => return Ok(vec![sequential]),
    };
    split(
        Layout {
            src,
            physical,
            logical,
            blocks,
        },
        n,
        sequential,
    )
    .await
}

async fn split(layout: Layout, n: usize, whole: Slice) -> io::Result<Vec<Slice>> {
    let logical = layout.logical;
    let layout = Arc::new(layout);
    let stride = logical.div_ceil(n as u64);
    let mut slices = Vec::new();
    let mut start = 0;
    for i in 1..n {
        let target = stride.saturating_mul(i as u64);
        if target >= logical {
            break;
        }
        if target <= start {
            continue;
        }
        let Some(end) = layout
            .align(target, stride.min(MAX_BOUNDARY_LOOKAHEAD))
            .await?
        else {
            continue;
        };
        slices.push(Slice::Range(layout.clone(), start..end));
        start = end;
    }
    if slices.is_empty() {
        return Ok(vec![whole]);
    }
    slices.push(Slice::Range(layout, start..logical));
    Ok(slices)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    #[tokio::test]
    async fn boundary_misses_leave_whole_records_in_their_partition() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("long.gb");
        let window = MAX_BOUNDARY_LOOKAHEAD as usize;
        let first = format!(
            "LOCUS A 1 bp\nCOMMENT     {}\n//\n",
            "x".repeat(6 * window + 1024)
        );
        let second = format!(
            "LOCUS B 1 bp\nCOMMENT     {}\n//\n",
            "y".repeat(2 * window - 1024)
        );
        let input = format!("{first}{second}");
        std::fs::write(&path, &input).unwrap();
        let path = path.to_str().unwrap();
        let opts = ObjectStorageOptions::default();

        // The middle of A is too far from its terminator to split there.
        assert!(matches!(
            partitions(path, &opts, 2).await.unwrap().as_slice(),
            [Slice::Whole]
        ));
        // The third candidate is close enough. The earlier misses still belong to A.
        let slices = partitions(path, &opts, 4).await.unwrap();
        assert_eq!(slices.len(), 2);
        for (slice, expected) in slices.iter().zip([first, second]) {
            let mut actual = String::new();
            slice
                .open(path, &opts)
                .await
                .unwrap()
                .read_to_string(&mut actual)
                .await
                .unwrap();
            assert_eq!(actual, expected);
        }
    }

    #[tokio::test]
    async fn bgzf_ranges_and_record_terminators_at_block_boundaries() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("blocks.bgz");
        let mut writer = bgzf::io::Writer::new(std::fs::File::create(&path).unwrap());
        let blocks: &[&[u8]] = &[b"x\r\n//\r\n", b"  //\r\n//\r\n", b"end"];
        for block in blocks {
            writer.write_all(block).unwrap();
            writer.flush().unwrap();
        }
        writer.finish().unwrap();
        let physical = std::fs::metadata(&path).unwrap().len();
        let src = Source::Local(path.display().to_string());
        let (offsets, logical) = block_index(&src, physical, None).await.unwrap();
        assert_eq!(offsets.iter().map(|p| p.0).collect::<Vec<_>>(), [0, 7, 17]);
        let layout = Layout {
            src,
            physical,
            logical,
            blocks: offsets,
        };

        let data = blocks.concat();
        for range in [0..7, 7..17, 17..20, 6..8] {
            let mut bytes = Vec::new();
            layout
                .lines(range.clone())
                .await
                .unwrap()
                .read_to_end(&mut bytes)
                .await
                .unwrap();
            assert_eq!(bytes, data[range.start as usize..range.end as usize]);
        }
        assert_eq!(
            layout.align(7, MAX_BOUNDARY_LOOKAHEAD).await.unwrap(),
            Some(7)
        );
        // Offset 13 follows an indented "//". The next real terminator ends at 17.
        assert_eq!(layout.align(13, 4).await.unwrap(), Some(17));
        // The window ends just after the slashes, before the CRLF.
        assert_eq!(layout.align(13, 2).await.unwrap(), None);
        assert_eq!(
            layout.align(17, MAX_BOUNDARY_LOOKAHEAD).await.unwrap(),
            Some(17)
        );
    }
}
