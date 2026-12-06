//! Line sources that hand out borrowed lines.
//!
//! A line that lies inside one read buffer is passed to the consumer as a slice of that
//! buffer; only a line that crosses a buffer (or BGZF block) boundary is copied. No
//! `String` is allocated per record, for sequential input and for index query results
//! alike.

use crate::line_source::{LineSource, local_path, open_lines};
use crate::object_storage::{CompressionType, ObjectStorageOptions};
use noodles_bgzf as bgzf;
use noodles_csi::binning_index::index::reference_sequence::bin::Chunk;
use std::fs::File;
use std::io::{self, BufRead, BufReader, Read};
use std::ops::Range;
use tokio::io::AsyncBufReadExt;

/// Read buffer of plain and gzip input.
const BUFFER_CAPACITY: usize = 256 * 1024;

/// Why [`feed_buffer`] returned.
enum Stop {
    /// The consumer asked to stop.
    Full,
    /// The next line starts at or past the limit.
    Limit,
    /// The buffer holds no further newline; its tail was moved to the spill.
    Exhausted,
}

/// Passes the lines of `buffer` (without the newline) to `consumer`.
///
/// Only lines that start before `limit` are passed; a line already begun in `spill` is
/// always completed. Returns the number of bytes used and why the loop ended.
#[inline]
fn feed_buffer<E, F>(
    buffer: &[u8],
    limit: usize,
    spill: &mut Vec<u8>,
    consumer: &mut F,
) -> Result<(usize, Stop), E>
where
    F: FnMut(&[u8]) -> Result<bool, E>,
{
    let mut position = 0usize;
    loop {
        if position == buffer.len() {
            // The buffer ends with a line end: read on, the limit may lie further.
            return Ok((position, Stop::Exhausted));
        }
        if spill.is_empty() && position >= limit {
            return Ok((position, Stop::Limit));
        }
        let Some(offset) = memchr::memchr(b'\n', &buffer[position..]) else {
            // No newline in the rest of the buffer: keep the partial line and read on.
            spill.extend_from_slice(&buffer[position..]);
            return Ok((buffer.len(), Stop::Exhausted));
        };
        let line = &buffer[position..position + offset];
        position += offset + 1;
        let full = if spill.is_empty() {
            consumer(line)?
        } else {
            spill.extend_from_slice(line);
            let full = consumer(spill)?;
            spill.clear();
            full
        };
        if full {
            return Ok((position, Stop::Full));
        }
    }
}

/// Passes a last line that has no newline, at the end of the input.
fn flush_spill<E, F>(spill: &mut Vec<u8>, consumer: &mut F) -> Result<(), E>
where
    F: FnMut(&[u8]) -> Result<bool, E>,
{
    if !spill.is_empty() {
        consumer(spill)?;
        spill.clear();
    }
    Ok(())
}

/// The decompressed byte stream of a local file.
#[allow(clippy::large_enum_variant)]
enum Source {
    Plain(BufReader<Input>),
    Gzip(BufReader<flate2::read::MultiGzDecoder<Input>>),
    Bgzf(bgzf::io::Reader<Input>),
}

/// A local file behind the bytes that were read from it to detect its compression.
type Input = io::Chain<io::Cursor<Vec<u8>>, File>;

/// Bytes [`CompressionType::from_header`] looks at.
const HEADER_LEN: u64 = 18;

/// Sequential lines of a local plain, gzip (multi-member) or BGZF file.
pub struct LineReader {
    source: Source,
    spill: Vec<u8>,
    eof: bool,
}

impl LineReader {
    /// Opens a local file. The compression is the one given in `options`, or detected
    /// from the first bytes of the file.
    ///
    /// The file is opened once, and the bytes read for the detection are read again
    /// first: a pipe (`/dev/stdin`, a FIFO) cannot be opened or read a second time.
    ///
    /// Opening a FIFO waits for its writer and reading its first bytes waits for data,
    /// so both run on a blocking thread: a writer on the same runtime can then run.
    /// The lines themselves are read where the scan is polled, as for a regular file.
    pub async fn open(path: &str, options: &ObjectStorageOptions) -> io::Result<Self> {
        let (path, options) = (path.to_string(), options.clone());
        tokio::task::spawn_blocking(move || Self::open_blocking(&path, &options))
            .await
            .map_err(io::Error::other)?
    }

    fn open_blocking(path: &str, options: &ObjectStorageOptions) -> io::Result<Self> {
        let mut file = File::open(local_path(path))?;
        let mut header = Vec::new();
        let compression = match &options.compression_type {
            Some(given) if *given != CompressionType::AUTO => given.clone(),
            _ => {
                (&mut file).take(HEADER_LEN).read_to_end(&mut header)?;
                CompressionType::from_header(&header)
            }
        };
        let file: Input = io::Cursor::new(header).chain(file);
        let source = match compression {
            CompressionType::NONE => Source::Plain(BufReader::with_capacity(BUFFER_CAPACITY, file)),
            CompressionType::GZIP => Source::Gzip(BufReader::with_capacity(
                BUFFER_CAPACITY,
                flate2::read::MultiGzDecoder::new(file),
            )),
            CompressionType::BGZF => Source::Bgzf(bgzf::io::Reader::new(file)),
            other => {
                return Err(io::Error::new(
                    io::ErrorKind::Unsupported,
                    format!("unsupported compression {other:?} for {path}"),
                ));
            }
        };
        Ok(Self {
            source,
            spill: Vec::new(),
            eof: false,
        })
    }

    /// Passes lines (without the newline) to `consumer` until it returns `Ok(true)`
    /// ("stop, I am full") or the input ends. Returns `true` at the end of the input.
    pub fn feed<E, F>(&mut self, mut consumer: F) -> Result<bool, E>
    where
        E: From<io::Error>,
        F: FnMut(&[u8]) -> Result<bool, E>,
    {
        if self.eof {
            return Ok(true);
        }
        loop {
            let buffer = match &mut self.source {
                Source::Plain(reader) => reader.fill_buf(),
                Source::Gzip(reader) => reader.fill_buf(),
                Source::Bgzf(reader) => reader.fill_buf(),
            }?;
            if buffer.is_empty() {
                self.eof = true;
                flush_spill(&mut self.spill, &mut consumer)?;
                return Ok(true);
            }
            let (used, stop) = feed_buffer(buffer, usize::MAX, &mut self.spill, &mut consumer)?;
            match &mut self.source {
                Source::Plain(reader) => reader.consume(used),
                Source::Gzip(reader) => reader.consume(used),
                Source::Bgzf(reader) => reader.consume(used),
            }
            if matches!(stop, Stop::Full) {
                return Ok(false);
            }
        }
    }
}

/// Sequential lines of any input [`open_lines`] can open: local or object storage,
/// plain, gzip or BGZF. Reading is asynchronous; lines are still borrowed from the
/// read buffer and consumed synchronously.
pub struct AsyncLineReader {
    source: LineSource,
    spill: Vec<u8>,
    eof: bool,
}

impl AsyncLineReader {
    /// Opens `path` with the storage backend and decoder it needs.
    pub async fn open(path: &str, options: &ObjectStorageOptions) -> io::Result<Self> {
        Ok(Self::new(open_lines(path, options, None).await?))
    }

    /// Reads lines from an already opened source.
    pub fn new(source: LineSource) -> Self {
        Self {
            source,
            spill: Vec::new(),
            eof: false,
        }
    }

    /// Passes lines (without the newline) to `consumer` until it returns `Ok(true)` or
    /// the input ends. Returns `true` at the end of the input.
    pub async fn feed<E, F>(&mut self, mut consumer: F) -> Result<bool, E>
    where
        E: From<io::Error>,
        F: FnMut(&[u8]) -> Result<bool, E>,
    {
        if self.eof {
            return Ok(true);
        }
        loop {
            let buffer = self.source.fill_buf().await?;
            if buffer.is_empty() {
                self.eof = true;
                flush_spill(&mut self.spill, &mut consumer)?;
                return Ok(true);
            }
            let (used, stop) = feed_buffer(buffer, usize::MAX, &mut self.spill, &mut consumer)?;
            self.source.consume(used);
            if matches!(stop, Stop::Full) {
                return Ok(false);
            }
        }
    }
}

/// Lines of the chunks an index query returned, read from a local BGZF file.
///
/// A line belongs to a chunk when it starts before the chunk's end, which is how the
/// index defines a chunk; it is read to its end even when that lies in a later block.
/// The caller still has to drop the records of a chunk that the query does not own: a
/// chunk covers whole bins, not the queried range.
pub struct IndexedLines {
    reader: bgzf::io::Reader<File>,
    chunks: std::vec::IntoIter<Chunk>,
    chunk_end: Option<bgzf::VirtualPosition>,
    spill: Vec<u8>,
}

impl IndexedLines {
    /// Opens a local BGZF file. It yields no line until [`Self::query`] is called.
    pub fn open(path: &str) -> io::Result<Self> {
        Ok(Self {
            reader: bgzf::io::Reader::new(File::open(local_path(path))?),
            chunks: Vec::new().into_iter(),
            chunk_end: None,
            spill: Vec::new(),
        })
    }

    /// Starts reading the given chunks, in order.
    pub fn query(&mut self, chunks: Vec<Chunk>) {
        self.chunks = chunks.into_iter();
        self.chunk_end = None;
        self.spill.clear();
    }

    /// Passes lines (without the newline) to `consumer` until it returns `Ok(true)` or
    /// the chunks end. Returns `true` at the end of the chunks.
    pub fn feed<E, F>(&mut self, mut consumer: F) -> Result<bool, E>
    where
        E: From<io::Error>,
        F: FnMut(&[u8]) -> Result<bool, E>,
    {
        loop {
            let Some(chunk_end) = self.chunk_end else {
                match self.chunks.next() {
                    Some(chunk) => {
                        self.reader.seek(chunk.start())?;
                        self.chunk_end = Some(chunk.end());
                        continue;
                    }
                    None => {
                        flush_spill(&mut self.spill, &mut consumer)?;
                        return Ok(true);
                    }
                }
            };
            let available = self.reader.fill_buf()?.len();
            if available == 0 {
                // The file ends inside the chunk: the chunk ends with it.
                self.chunk_end = None;
                flush_spill(&mut self.spill, &mut consumer)?;
                continue;
            }
            // The buffer is the rest of the current block and starts at `position`.
            let position = self.reader.virtual_position();
            let limit = if position >= chunk_end {
                0
            } else if position.compressed() == chunk_end.compressed() {
                usize::from(chunk_end.uncompressed() - position.uncompressed())
            } else {
                available
            };
            let buffer = self.reader.fill_buf()?;
            let (used, stop) = feed_buffer(buffer, limit, &mut self.spill, &mut consumer)?;
            self.reader.consume(used);
            match stop {
                Stop::Full => return Ok(false),
                Stop::Limit => self.chunk_end = None,
                Stop::Exhausted => {}
            }
        }
    }
}

/// Removes trailing whitespace the way `str::trim_end` does.
#[inline]
pub fn trim_line_end(line: &[u8]) -> &[u8] {
    let mut end = line.len();
    while end > 0 {
        let byte = line[end - 1];
        if matches!(byte, b'\n' | b'\r' | b' ' | b'\t' | 0x0b | 0x0c) {
            end -= 1;
        } else if byte >= 0x80 {
            // A non-ASCII tail is rare; defer to `str` for the Unicode whitespace rules.
            return match std::str::from_utf8(&line[..end]) {
                Ok(text) => text.trim_end().as_bytes(),
                Err(_) => &line[..end],
            };
        } else {
            break;
        }
    }
    &line[..end]
}

/// Splits a line on tabs into at most `fields.len()` fields, like `splitn`: the last
/// field takes the rest of the line, tabs included. Returns the number of fields found;
/// the ranges past it are left empty at the end of the line.
#[inline]
pub fn split_tab_fields(line: &[u8], fields: &mut [Range<usize>]) -> usize {
    let wanted = fields.len();
    let mut start = 0usize;
    let mut found = 0usize;
    if wanted > 1 {
        for tab in memchr::memchr_iter(b'\t', line) {
            fields[found] = start..tab;
            start = tab + 1;
            found += 1;
            if found == wanted - 1 {
                break;
            }
        }
    }
    if found < wanted {
        fields[found] = start..line.len();
        found += 1;
    }
    for field in &mut fields[found..] {
        *field = line.len()..line.len();
    }
    found
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    fn collect_all(
        mut feed: impl FnMut(&mut dyn FnMut(&[u8]) -> io::Result<bool>) -> io::Result<bool>,
    ) -> Vec<String> {
        let mut seen = Vec::new();
        loop {
            let mut taken = 0;
            let end = feed(&mut |line: &[u8]| {
                seen.push(String::from_utf8(line.to_vec()).unwrap());
                taken += 1;
                // Stop every few lines, so that resuming inside a buffer is exercised.
                Ok(taken == 7)
            })
            .unwrap();
            if end {
                return seen;
            }
        }
    }

    fn sample_lines() -> Vec<String> {
        let mut lines: Vec<String> = (0..20_000)
            .map(|index| format!("line-{index}-{}", "x".repeat(index % 97)))
            .collect();
        lines.push("no trailing newline".to_string());
        lines
    }

    fn write_plain(path: &std::path::Path, lines: &[String]) {
        std::fs::write(path, lines.join("\n")).unwrap();
    }

    #[test]
    fn splits_like_splitn() {
        let line = b"chr1\tsrc\tgene\t1\t2\t.\t+\t.\tID=a;x=b\tc";
        let mut fields = vec![0..0; 9];
        assert_eq!(split_tab_fields(line, &mut fields), 9);
        let text = |range: &Range<usize>| std::str::from_utf8(&line[range.clone()]).unwrap();
        assert_eq!(text(&fields[0]), "chr1");
        assert_eq!(text(&fields[7]), ".");
        assert_eq!(text(&fields[8]), "ID=a;x=b\tc");

        let short = b"chr1\tsrc\tgene";
        assert_eq!(split_tab_fields(short, &mut fields), 3);
        assert_eq!(&short[fields[2].clone()], b"gene");
        assert!(fields[3..].iter().all(|field| field.is_empty()));

        assert_eq!(split_tab_fields(b"", &mut fields), 1);
        assert!(fields[0].is_empty());
        let mut one = vec![0..0; 1];
        assert_eq!(split_tab_fields(b"a\tb", &mut one), 1);
        assert_eq!(one[0], 0..3);
    }

    #[test]
    fn trims_like_str_trim_end() {
        for line in ["a\tb \r\n", "a\t\t", "a\u{a0}", "a\u{e9}", "", " \t "] {
            assert_eq!(trim_line_end(line.as_bytes()), line.trim_end().as_bytes());
        }
    }

    #[tokio::test]
    async fn reads_plain_gzip_and_bgzf_lines() {
        let dir = tempfile::tempdir().unwrap();
        let lines = sample_lines();
        let options = ObjectStorageOptions::default();

        let plain = dir.path().join("lines.txt");
        write_plain(&plain, &lines);

        // Two gzip members: the reader must not stop after the first.
        let gzip = dir.path().join("lines.txt.gz");
        {
            let file = File::create(&gzip).unwrap();
            let half = lines.len() / 2;
            let mut encoder = flate2::write::GzEncoder::new(file, flate2::Compression::fast());
            encoder
                .write_all((lines[..half].join("\n") + "\n").as_bytes())
                .unwrap();
            let file = encoder.finish().unwrap();
            let mut encoder = flate2::write::GzEncoder::new(file, flate2::Compression::fast());
            encoder
                .write_all(lines[half..].join("\n").as_bytes())
                .unwrap();
            encoder.finish().unwrap();
        }

        let bgzf = dir.path().join("lines.txt.bgz");
        {
            let mut writer = bgzf::io::Writer::new(File::create(&bgzf).unwrap());
            writer.write_all(lines.join("\n").as_bytes()).unwrap();
            writer.finish().unwrap();
        }

        for path in [&plain, &gzip, &bgzf] {
            let path = path.to_str().unwrap();
            let mut reader = LineReader::open(path, &options).await.unwrap();
            assert_eq!(
                collect_all(|consumer| reader.feed(consumer)),
                lines,
                "{path}"
            );
            // After the end nothing more is produced.
            assert!(
                reader
                    .feed(|_: &[u8]| -> io::Result<bool> { Ok(false) })
                    .unwrap()
            );

            let mut reader = AsyncLineReader::open(path, &options).await.unwrap();
            let mut seen = Vec::new();
            loop {
                let mut taken = 0;
                let end = reader
                    .feed(|line: &[u8]| -> io::Result<bool> {
                        seen.push(String::from_utf8(line.to_vec()).unwrap());
                        taken += 1;
                        Ok(taken == 5)
                    })
                    .await
                    .unwrap();
                if end {
                    break;
                }
            }
            assert_eq!(seen, lines, "async {path}");
        }
    }

    #[test]
    fn indexed_lines_stop_at_the_chunk_end_and_finish_the_last_line() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("lines.txt.bgz");
        let lines = sample_lines();
        // Record the virtual position of every line start while writing.
        let mut starts = Vec::new();
        {
            let mut writer = bgzf::io::Writer::new(File::create(&path).unwrap());
            for (index, line) in lines.iter().enumerate() {
                starts.push(writer.virtual_position());
                writer.write_all(line.as_bytes()).unwrap();
                writer.write_all(b"\n").unwrap();
                // Some blocks end exactly at a line end, as those of `bgzip` often do.
                if index % 1000 == 999 {
                    writer.flush().unwrap();
                }
            }
            starts.push(writer.virtual_position());
            writer.finish().unwrap();
        }
        let mut reader = IndexedLines::open(path.to_str().unwrap()).unwrap();
        // Nothing is queried yet.
        assert!(collect_all(|consumer| reader.feed(consumer)).is_empty());

        // Two chunks, the second starting where the first ends plus a gap; chunk ends
        // inside a block, at a block boundary and at the end of the file.
        for (first, second) in [
            ((0usize, 10usize), (10usize, 25usize)),
            ((5, 1500), (3000, 3001)),
            ((100, 100), (19_990, 20_001)),
            ((0, 20_001), (7, 9)),
        ] {
            let chunk = |(from, to): (usize, usize)| Chunk::new(starts[from], starts[to]);
            reader.query(vec![chunk(first), chunk(second)]);
            let seen = collect_all(|consumer| reader.feed(consumer));
            let expected: Vec<String> = lines[first.0..first.1]
                .iter()
                .chain(&lines[second.0..second.1])
                .cloned()
                .collect();
            assert_eq!(seen.len(), expected.len(), "{first:?} {second:?}");
            assert_eq!(seen, expected, "{first:?} {second:?}");
        }
    }
}
