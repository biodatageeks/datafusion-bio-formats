//! Split planning and record synchronization for parallel FASTQ reads.
//!
//! # Ownership rule
//!
//! Every record is read by exactly one partition, by construction:
//!
//! * **BGZF**: a split owns the compressed byte range `[start, end)`, where both ends are
//!   BGZF block starts. A record belongs to the split whose range contains the block that
//!   holds the first byte of its `@` header line (`virtual_position().compressed()` before
//!   the header is read). Block starts come from the `.gzi` index when present, otherwise
//!   from a scan of the BGZF block headers (18 bytes per block, no decompression).
//! * **Plain text**: a split owns the byte range `[start, end)`; a record belongs to the
//!   split containing the offset of its `@` header byte.
//!
//! A split that does not start at offset 0 begins decoding *before* its range (one BGZF
//! block early, or one byte early for plain text), so the first line it sees at or after
//! `start` is a true line start. It then synchronizes to the first record whose four lines
//! look like `@header / sequence / +... / quality` with `len(sequence) == len(quality)`.
//! Because a sequence line never starts with `+`, a quality line that happens to start
//! with `@` can never pass this test (its line 3 would be the next record's sequence).
//! The last record of a split is read to completion even when it runs past `end`; reading
//! stops at the first record whose header starts at or after `end`.

use std::collections::VecDeque;
use std::fs::File;
use std::io::{self, BufRead, Read, Seek, SeekFrom};

use noodles_bgzf as bgzf;
use noodles_fastq as fastq;

/// The 28-byte BGZF end-of-file marker block (SAM/BAM spec section 4.1.2).
pub(crate) const BGZF_EOF: [u8; 28] = [
    0x1f, 0x8b, 0x08, 0x04, 0x00, 0x00, 0x00, 0x00, 0x00, 0xff, 0x06, 0x00, 0x42, 0x43, 0x02, 0x00,
    0x1b, 0x00, 0x03, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
];

/// One BGZF split: decode from `prev_block`, own records whose header starts in a block
/// in `[start, end)` (compressed offsets).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct BgzfSplit {
    pub prev_block: u64,
    pub start: u64,
    pub end: u64,
}

fn is_bgzf_block_header(hdr: &[u8; 18]) -> bool {
    hdr[..4] == [0x1f, 0x8b, 0x08, 0x04] && hdr[12] == b'B' && hdr[13] == b'C'
}

/// Returns `true` when the file ends with the BGZF EOF marker block.
fn has_eof_marker(f: &mut File, len: u64) -> io::Result<bool> {
    if len < BGZF_EOF.len() as u64 {
        return Ok(false);
    }
    let mut tail = [0u8; 28];
    f.seek(SeekFrom::Start(len - BGZF_EOF.len() as u64))?;
    f.read_exact(&mut tail)?;
    Ok(tail == BGZF_EOF)
}

/// Compressed offsets of every BGZF data block (EOF marker excluded) plus the end offset
/// of the data blocks (the EOF marker offset, or the file length without a marker).
///
/// Reads only the 18-byte header of each block. Returns `Ok(None)` when the file is not
/// a well-formed chain of BGZF blocks (e.g. a plain multi-member gzip whose first member
/// happens to look like BGZF), so the caller can fall back to a sequential read.
pub(crate) fn scan_bgzf_blocks(path: &str) -> io::Result<Option<(Vec<u64>, u64)>> {
    let mut f = File::open(path)?;
    let len = f.metadata()?.len();
    let mut blocks = Vec::new();
    let mut pos = 0u64;
    let mut hdr = [0u8; 18];
    while pos < len {
        f.seek(SeekFrom::Start(pos))?;
        if f.read_exact(&mut hdr).is_err() || !is_bgzf_block_header(&hdr) {
            return Ok(None);
        }
        let size = u64::from(u16::from_le_bytes([hdr[16], hdr[17]])) + 1;
        if pos + size > len {
            return Ok(None);
        }
        blocks.push(pos);
        pos += size;
    }
    let eof = if has_eof_marker(&mut f, len)? {
        blocks.pop();
        len - BGZF_EOF.len() as u64
    } else {
        len
    };
    if blocks.is_empty() {
        return Ok(None);
    }
    Ok(Some((blocks, eof)))
}

/// Block starts from a `.gzi` index (which lists every block start except the first).
pub(crate) fn blocks_from_gzi(path: &str, index: &bgzf::gzi::Index) -> io::Result<(Vec<u64>, u64)> {
    let mut f = File::open(path)?;
    let len = f.metadata()?.len();
    let eof = if has_eof_marker(&mut f, len)? {
        len - BGZF_EOF.len() as u64
    } else {
        len
    };
    let mut blocks: Vec<u64> = std::iter::once(0)
        .chain(index.as_ref().iter().map(|&(c, _)| c))
        .filter(|&c| c < eof)
        .collect();
    blocks.sort_unstable();
    blocks.dedup();
    Ok((blocks, eof))
}

/// Cut `blocks` (data block offsets, data end at `eof`) into `min(n, blocks.len())`
/// contiguous splits of roughly equal compressed size. The splits cover every block exactly once.
pub(crate) fn plan_bgzf_splits(blocks: &[u64], eof: u64, n: usize) -> Vec<BgzfSplit> {
    if blocks.is_empty() {
        return Vec::new();
    }
    let n = n.max(1).min(blocks.len());
    let mut starts: Vec<usize> = vec![0];
    for k in 1..n {
        let target = (u128::from(eof) * k as u128 / n as u128) as u64;
        // First block at/after the target, kept at least one block past the previous
        // split start and leaving one block for each remaining split, so exactly `n`
        // splits are produced (`n` is already capped by the block count).
        let last = *starts.last().expect("non-empty");
        let i = blocks
            .partition_point(|&b| b < target)
            .max(last + 1)
            .min(blocks.len() - (n - k));
        starts.push(i);
    }
    starts
        .iter()
        .enumerate()
        .map(|(k, &i)| BgzfSplit {
            prev_block: blocks[i.saturating_sub(1)],
            start: blocks[i],
            end: starts.get(k + 1).map(|&j| blocks[j]).unwrap_or(eof),
        })
        .collect()
}

/// A `BufRead` that counts consumed bytes, so a plain-text split knows the offset of the
/// next unread byte without a seek syscall.
pub(crate) struct CountingReader<R> {
    inner: R,
    pos: u64,
}

impl<R> CountingReader<R> {
    pub(crate) fn new(inner: R, pos: u64) -> Self {
        Self { inner, pos }
    }

    /// Offset of the next unread byte.
    pub(crate) fn position(&self) -> u64 {
        self.pos
    }
}

impl<R: Read> Read for CountingReader<R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let n = self.inner.read(buf)?;
        self.pos += n as u64;
        Ok(n)
    }
}

impl<R: BufRead> BufRead for CountingReader<R> {
    fn fill_buf(&mut self) -> io::Result<&[u8]> {
        self.inner.fill_buf()
    }

    fn consume(&mut self, amt: usize) {
        self.pos += amt as u64;
        self.inner.consume(amt);
    }
}

fn trim_eol(line: &[u8]) -> &[u8] {
    let line = line.strip_suffix(b"\n").unwrap_or(line);
    line.strip_suffix(b"\r").unwrap_or(line)
}

/// Four consecutive true lines that form a FASTQ record.
fn looks_like_record(w: &VecDeque<(Vec<u8>, u64)>) -> bool {
    w[0].0.starts_with(b"@")
        && w[2].0.starts_with(b"+")
        && trim_eol(&w[1].0).len() == trim_eol(&w[3].0).len()
}

/// Skip to the first record owned by `[start, end)` and return it (already consumed).
///
/// `pos` reports the ownership offset of the next unread byte. Lines starting before
/// `start` are skipped (the caller positions the reader before `start` so the first line
/// at or after `start` is a true line start). Returns `Ok(None)` when the range owns no
/// record.
pub(crate) fn sync_to_first_record<R: BufRead>(
    reader: &mut R,
    pos: impl Fn(&R) -> u64,
    start: u64,
    end: u64,
) -> io::Result<Option<fastq::Record>> {
    let mut window: VecDeque<(Vec<u8>, u64)> = VecDeque::with_capacity(5);
    loop {
        let at = pos(reader);
        if window.is_empty() && at >= end {
            return Ok(None);
        }
        let mut line = Vec::new();
        if reader.read_until(b'\n', &mut line)? == 0 {
            return Ok(None);
        }
        if at < start {
            continue;
        }
        window.push_back((line, at));
        if window.len() > 4 {
            window.pop_front();
        }
        if window.len() == 4 {
            if window[0].1 >= end {
                return Ok(None);
            }
            if looks_like_record(&window) {
                let mut bytes = Vec::new();
                for (l, _) in &window {
                    bytes.extend_from_slice(l);
                }
                let mut record = fastq::Record::default();
                fastq::io::Reader::new(&bytes[..]).read_record(&mut record)?;
                return Ok(Some(record));
            }
        }
    }
}

/// Open a BGZF reader positioned for `split`, returning the reader and the split's first
/// record (`None` with `owns_nothing = true` when the split owns no record).
pub(crate) fn open_bgzf_split<R: Read + Seek>(
    inner: R,
    split: BgzfSplit,
) -> io::Result<(bgzf::io::Reader<R>, Option<fastq::Record>, bool)> {
    let mut reader = bgzf::io::Reader::new(inner);
    if split.start == 0 {
        return Ok((reader, None, false));
    }
    let vp = bgzf::VirtualPosition::try_from((split.prev_block, 0u16))
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e.to_string()))?;
    reader.seek(vp)?;
    let first = sync_to_first_record(
        &mut reader,
        |r| r.virtual_position().compressed(),
        split.start,
        split.end,
    )?;
    let owns_nothing = first.is_none();
    Ok((reader, first, owns_nothing))
}

/// Open a plain-text reader for the byte range `[start, end)`, returning the reader and
/// the range's first record (`None` with `owns_nothing = true` when it owns no record).
pub(crate) fn open_plain_split<R: BufRead + Seek>(
    mut inner: R,
    start: u64,
    end: u64,
) -> io::Result<(CountingReader<R>, Option<fastq::Record>, bool)> {
    if start == 0 {
        return Ok((CountingReader::new(inner, 0), None, false));
    }
    // Start one byte early: the line containing that byte starts before `start`, so it is
    // skipped, and the next line is a true line start at or after `start`.
    inner.seek(SeekFrom::Start(start - 1))?;
    let mut reader = CountingReader::new(inner, start - 1);
    let first = sync_to_first_record(&mut reader, CountingReader::position, start, end)?;
    let owns_nothing = first.is_none();
    Ok((reader, first, owns_nothing))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{BufReader, Write};

    /// Records exercising the synchronization corner cases: '@' at the start of quality
    /// lines, '@' inside headers, '+' lines with repeated names, an empty read.
    fn records(n: usize) -> Vec<(String, String, String)> {
        (0..n)
            .map(|i| {
                let len = 5 + (i * 7) % 23;
                let seq: String = (0..len).map(|j| b"ACGTN"[(i + j) % 5] as char).collect();
                let qual: String = (0..len)
                    .map(|j| {
                        if j == 0 && i % 3 == 0 {
                            '@'
                        } else {
                            (b'!' + ((i * 3 + j) % 40) as u8) as char
                        }
                    })
                    .collect();
                let (seq, qual) = if i % 17 == 5 {
                    (String::new(), String::new())
                } else {
                    (seq, qual)
                };
                (format!("r{i}@lane{} desc@{i}", i % 4), seq, qual)
            })
            .collect()
    }

    fn fastq_text(recs: &[(String, String, String)]) -> Vec<u8> {
        let mut out = Vec::new();
        for (i, (h, s, q)) in recs.iter().enumerate() {
            let plus = if i % 2 == 0 {
                "+".to_string()
            } else {
                format!("+{h}")
            };
            write!(out, "@{h}\n{s}\n{plus}\n{q}\n").unwrap();
        }
        out
    }

    /// Write `text` as BGZF with a block boundary every `block` uncompressed bytes.
    fn bgzf_bytes(text: &[u8], block: usize) -> Vec<u8> {
        let mut w = bgzf::io::Writer::new(Vec::new());
        for chunk in text.chunks(block) {
            w.write_all(chunk).unwrap();
            w.flush().unwrap();
        }
        w.finish().unwrap()
    }

    fn read_split_bgzf(bytes: &[u8], split: BgzfSplit) -> Vec<fastq::Record> {
        let (reader, first, owns_nothing) =
            open_bgzf_split(io::Cursor::new(bytes.to_vec()), split).unwrap();
        let mut out = Vec::new();
        if owns_nothing {
            return out;
        }
        out.extend(first);
        let mut r = fastq::io::Reader::new(reader);
        loop {
            if r.get_ref().virtual_position().compressed() >= split.end {
                break;
            }
            let mut rec = fastq::Record::default();
            if r.read_record(&mut rec).unwrap() == 0 {
                break;
            }
            out.push(rec);
        }
        out
    }

    fn read_split_plain(text: &[u8], start: u64, end: u64) -> Vec<fastq::Record> {
        let (reader, first, owns_nothing) =
            open_plain_split(BufReader::new(io::Cursor::new(text.to_vec())), start, end).unwrap();
        let mut out = Vec::new();
        if owns_nothing {
            return out;
        }
        out.extend(first);
        let mut r = fastq::io::Reader::new(reader);
        loop {
            if r.get_ref().position() >= end {
                break;
            }
            let mut rec = fastq::Record::default();
            if r.read_record(&mut rec).unwrap() == 0 {
                break;
            }
            out.push(rec);
        }
        out
    }

    fn all_records(text: &[u8]) -> Vec<fastq::Record> {
        let mut r = fastq::io::Reader::new(text);
        r.records().map(|x| x.unwrap()).collect()
    }

    fn block_offsets(bytes: &[u8]) -> (Vec<u64>, u64) {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("x.fastq.bgz");
        std::fs::write(&p, bytes).unwrap();
        scan_bgzf_blocks(p.to_str().unwrap()).unwrap().unwrap()
    }

    #[test]
    fn scan_finds_every_block_and_eof() {
        let text = fastq_text(&records(50));
        let bytes = bgzf_bytes(&text, 97);
        let (blocks, eof) = block_offsets(&bytes);
        assert_eq!(blocks.len(), text.len().div_ceil(97));
        assert_eq!(eof as usize + BGZF_EOF.len(), bytes.len());
        assert_eq!(blocks[0], 0);
    }

    #[test]
    fn scan_rejects_non_bgzf() {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("x.fastq.gz");
        let mut gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
        gz.write_all(b"@r\nA\n+\nI\n").unwrap();
        std::fs::write(&p, gz.finish().unwrap()).unwrap();
        assert!(scan_bgzf_blocks(p.to_str().unwrap()).unwrap().is_none());
    }

    #[test]
    fn plan_covers_all_blocks_once() {
        let blocks: Vec<u64> = (0..37).map(|i| i * 100 + (i % 5) * 7).collect();
        let eof = 3800;
        for n in 1..=12 {
            let s = plan_bgzf_splits(&blocks, eof, n);
            assert!(s.len() <= n);
            assert_eq!(s[0].start, 0);
            assert_eq!(s.last().unwrap().end, eof);
            for w in s.windows(2) {
                assert_eq!(w[0].end, w[1].start, "contiguous");
                assert!(w[1].prev_block < w[1].start);
            }
        }
        assert_eq!(plan_bgzf_splits(&blocks, eof, 1000).len(), blocks.len());
        for n in 1..=blocks.len() {
            assert_eq!(plan_bgzf_splits(&blocks, eof, n).len(), n, "n={n}");
        }
    }

    /// Every block size (cut points land mid-line, mid-record, exactly on record starts,
    /// right after an '@') and every partition count read each record exactly once.
    #[test]
    fn bgzf_splits_read_every_record_once() {
        let recs = records(120);
        let text = fastq_text(&recs);
        let expected = all_records(&text);
        assert_eq!(expected.len(), 120);
        for block in [1usize, 2, 3, 7, 13, 31, 64, 100, 257, 1000] {
            let bytes = bgzf_bytes(&text, block);
            let (blocks, eof) = block_offsets(&bytes);
            for n in 1..=8 {
                let splits = plan_bgzf_splits(&blocks, eof, n);
                let got: Vec<_> = splits
                    .iter()
                    .flat_map(|&s| read_split_bgzf(&bytes, s))
                    .collect();
                assert_eq!(got, expected, "block={block} n={n}");
            }
        }
    }

    /// Splits that start exactly at every block boundary (one split per block).
    #[test]
    fn bgzf_one_split_per_block() {
        let text = fastq_text(&records(40));
        let expected = all_records(&text);
        for block in [5usize, 11, 29] {
            let bytes = bgzf_bytes(&text, block);
            let (blocks, eof) = block_offsets(&bytes);
            let splits = plan_bgzf_splits(&blocks, eof, blocks.len());
            assert_eq!(splits.len(), blocks.len());
            let got: Vec<_> = splits
                .iter()
                .flat_map(|&s| read_split_bgzf(&bytes, s))
                .collect();
            assert_eq!(got, expected, "block={block}");
        }
    }

    /// Plain-text byte-range splits at every possible cut offset.
    #[test]
    fn plain_splits_at_every_offset() {
        let text = fastq_text(&records(30));
        let expected = all_records(&text);
        let len = text.len() as u64;
        for cut in 0..=len {
            let mut got = read_split_plain(&text, 0, cut);
            got.extend(read_split_plain(&text, cut, len));
            assert_eq!(got, expected, "cut={cut}");
        }
    }

    /// A quality line beginning with '@' directly at a split start is not a record start.
    #[test]
    fn quality_line_starting_with_at_is_not_a_record() {
        let text = b"@r1\nACGT\n+\nIIII\n@r2\nACGT\n+\n@III\n@r3\nAC\n+\nII\n".to_vec();
        let cut = text.windows(5).position(|w| w == b"@III\n").unwrap() as u64;
        let got = read_split_plain(&text, cut, text.len() as u64);
        assert_eq!(got.len(), 1);
        assert_eq!(got[0].name(), b"r3");
        let head = read_split_plain(&text, 0, cut);
        assert_eq!(head.len(), 2);
    }
}
