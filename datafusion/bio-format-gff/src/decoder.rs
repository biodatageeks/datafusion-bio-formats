//! GFF3 as a [`StagedDecoder`]: how a line splits into its nine raw fields and how each
//! column is converted. Every conversion exists once and is used by every read path.

use crate::storage::decode_attribute_value;
use datafusion::arrow::array::{
    Array, ArrayRef, BinaryBuilder, Float32Builder, ListArray, StringArray, StructArray,
    UInt32Builder,
};
use datafusion::arrow::buffer::OffsetBuffer;
use datafusion::arrow::datatypes::{DataType, FieldRef, Fields, Schema};
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion_bio_format_core::pushdown::{
    FieldDecoder, RawRound, Rows, StagedDecoder, split_tab_fields, trim_line_end,
};
use std::ops::Range;
use std::sync::Arc;

/// Raw field numbers of a GFF line.
const SEQID: usize = 0;
const SOURCE: usize = 1;
const TYPE: usize = 2;
const START: usize = 3;
const END: usize = 4;
const SCORE: usize = 5;
const STRAND: usize = 6;
const PHASE: usize = 7;
const ATTRIBUTES: usize = 8;

/// What a table column is decoded from.
#[derive(Clone, Debug)]
enum ColumnKind {
    /// `chrom`, `type`, `source`, `strand`: the raw field is the value.
    Text(usize),
    /// `start`, shifted for the output coordinate system.
    Start,
    /// `end`.
    End,
    /// `score`: `.` is null.
    Score,
    /// `phase`: anything that is not a `u8` is null.
    Phase,
    /// One attribute key as a nullable string column.
    Attribute(Vec<u8>),
    /// All attributes as `List<Struct<tag, value>>`.
    NestedAttributes(FieldRef, Fields),
}

/// Runs `$body` with `$iter` bound to an iterator over the row numbers, monomorphized
/// for both row representations.
macro_rules! for_rows {
    ($rows:expr, |$iter:ident| $body:expr) => {
        match $rows {
            Rows::Range(start, end) => {
                let $iter = start..end;
                $body
            }
            Rows::Indices(indices) => {
                let $iter = indices.iter().map(|&row| row as usize);
                $body
            }
        }
    };
}

fn invalid(message: String) -> DataFusionError {
    DataFusionError::Execution(message)
}

fn out_of_range(name: &str, value: impl std::fmt::Display) -> DataFusionError {
    invalid(format!(
        "GFF {name} {value} is out of range for a UInt32 column"
    ))
}

/// The GFF3 decoder of one table schema.
#[derive(Debug)]
pub(crate) struct GffDecoder {
    kinds: Vec<ColumnKind>,
    zero_based: bool,
}

impl GffDecoder {
    /// Derives the decoder from the table schema: the eight fixed columns, then one
    /// column per requested attribute key, a list column being the nested attributes.
    pub(crate) fn new(schema: &Schema, zero_based: bool) -> Self {
        let mut kinds = vec![
            ColumnKind::Text(SEQID),
            ColumnKind::Start,
            ColumnKind::End,
            ColumnKind::Text(TYPE),
            ColumnKind::Text(SOURCE),
            ColumnKind::Score,
            ColumnKind::Text(STRAND),
            ColumnKind::Phase,
        ];
        for field in schema.fields().iter().skip(kinds.len()) {
            kinds.push(match field.data_type() {
                DataType::List(item) => match item.data_type() {
                    DataType::Struct(fields) => {
                        ColumnKind::NestedAttributes(FieldRef::clone(item), fields.clone())
                    }
                    _ => ColumnKind::Attribute(field.name().as_bytes().to_vec()),
                },
                _ => ColumnKind::Attribute(field.name().as_bytes().to_vec()),
            });
        }
        Self { kinds, zero_based }
    }
}

impl StagedDecoder for GffDecoder {
    type Fields = GffFields;

    fn raw_field_count(&self) -> usize {
        9
    }

    fn raw_field(&self, column: usize) -> usize {
        match &self.kinds[column] {
            ColumnKind::Text(field) => *field,
            ColumnKind::Start => START,
            ColumnKind::End => END,
            ColumnKind::Score => SCORE,
            ColumnKind::Phase => PHASE,
            ColumnKind::Attribute(_) | ColumnKind::NestedAttributes(..) => ATTRIBUTES,
        }
    }

    /// The eight fixed fields are cheap and come first; the attributes field is walked
    /// only for the rows the fixed fields keep.
    fn group(&self, column: usize) -> u8 {
        u8::from(self.raw_field(column) == ATTRIBUTES)
    }

    fn raw_identical(&self, column: usize) -> bool {
        matches!(self.kinds[column], ColumnKind::Text(_))
    }

    fn wide_type(&self, column: usize) -> Option<DataType> {
        matches!(self.kinds[column], ColumnKind::Start | ColumnKind::End)
            .then_some(DataType::UInt64)
    }

    fn out_of_range(&self, column: usize, value: &ScalarValue) -> DataFusionError {
        let name = match self.kinds[column] {
            ColumnKind::Start => "start",
            _ => "end",
        };
        out_of_range(name, value)
    }

    #[inline]
    fn tokenize(&self, record: &[u8], fields: &mut [Range<usize>]) -> Result<bool> {
        let line = trim_line_end(record);
        if line.is_empty() || line[0] == b'#' {
            return Ok(false);
        }
        // Eight fields are a record without attributes; fewer are not a record (the
        // sequence lines of a `##FASTA` section, for one).
        if split_tab_fields(line, fields) < 8 {
            log::debug!("Skipping GFF line with fewer than 8 fields");
            return Ok(false);
        }
        // A line whose start, end or score is not a number is not a record either. It is
        // skipped here, for every query alike, so no later conversion can fail on it.
        if !is_coordinate(line, &fields[START])
            || !is_coordinate(line, &fields[END])
            || !is_score(&line[fields[SCORE].start..fields[SCORE].end])
        {
            log::debug!("Skipping GFF line with an invalid start, end or score");
            return Ok(false);
        }
        Ok(true)
    }

    #[inline]
    fn wide_values(
        &self,
        record: &[u8],
        fields: &[Range<usize>],
        wide: &mut Vec<(usize, ScalarValue)>,
    ) {
        // Nine digits always fit a `u32`.
        if fields[START].len() > 9 || fields[END].len() > 9 {
            for (column, field, shift) in [(1, START, u64::from(self.zero_based)), (2, END, 0)] {
                let value = std::str::from_utf8(&record[fields[field].start..fields[field].end])
                    .ok()
                    .and_then(|text| text.parse::<u64>().ok())
                    .map(|value| value.saturating_sub(shift));
                if let Some(value) = value
                    && value > u64::from(u32::MAX)
                {
                    wide.push((column, ScalarValue::UInt64(Some(value))));
                }
            }
        }
    }

    fn field_decoder(&self, raw_field: usize, columns: &[usize], lenient: bool) -> GffFields {
        match raw_field {
            START | END => {
                let start = raw_field == START;
                GffFields::Coordinate(CoordinateDecoder {
                    builder: UInt32Builder::new(),
                    shift: u32::from(start && self.zero_based),
                    name: if start { "start" } else { "end" },
                    lenient,
                })
            }
            SCORE => GffFields::Score(Float32Builder::new()),
            PHASE => GffFields::Phase(UInt32Builder::new()),
            ATTRIBUTES => {
                GffFields::Attributes(AttributesDecoder::new(columns.iter().map(|&column| {
                    match &self.kinds[column] {
                        ColumnKind::NestedAttributes(item, fields) => {
                            Err((FieldRef::clone(item), fields.clone()))
                        }
                        ColumnKind::Attribute(name) => Ok(name.clone()),
                        _ => unreachable!("column is not decoded from the attributes field"),
                    }
                })))
            }
            _ => GffFields::Text(BinaryBuilder::new()),
        }
    }

    #[inline]
    fn locus<'a>(&self, record: &'a [u8], fields: &[Range<usize>]) -> (&'a [u8], Option<u64>) {
        let start = &record[fields[START].start..fields[START].end];
        (
            &record[fields[SEQID].start..fields[SEQID].end],
            std::str::from_utf8(start)
                .ok()
                .and_then(|text| text.parse().ok()),
        )
    }
}

/// Whether `str::parse::<u64>` accepts the bytes: the test of a start or end field. A
/// value past `u32::MAX` is a coordinate too; the scan fails if such a record is emitted.
///
/// Every record passes through here, so the usual case (up to sixteen digits, with
/// sixteen bytes of line to load) is tested on one 128-bit word, without a branch that
/// depends on the number of digits.
#[inline(always)]
fn is_coordinate(line: &[u8], field: &Range<usize>) -> bool {
    const ZEROS: u128 = u128::from_le_bytes([b'0'; 16]);
    const HIGH: u128 = u128::from_le_bytes([0xf0; 16]);
    const SIX: u128 = u128::from_le_bytes([6; 16]);
    let len = field.end - field.start;
    if let Some(bytes) = line.get(field.start..field.start + 16)
        && (1..=16).contains(&len)
    {
        let word = u128::from_le_bytes(bytes.try_into().expect("sixteen bytes"));
        // Keep the field's bytes and read every byte after it as the digit zero.
        let mask = u128::MAX >> (8 * (16 - len));
        let word = (word & mask) | (ZEROS & !mask);
        // A digit has the high half 3, and still has it after adding six.
        if word & HIGH == ZEROS && word.wrapping_add(SIX) & HIGH == ZEROS {
            return true;
        }
    }
    parses_as_u64(&line[field.start..field.end])
}

/// `str::parse::<u64>` on bytes, for the fields the fast test does not settle.
#[inline(never)]
fn parses_as_u64(bytes: &[u8]) -> bool {
    std::str::from_utf8(bytes).is_ok_and(|text| text.parse::<u64>().is_ok())
}

/// Whether the bytes are a score: `.` or what `str::parse::<f32>` accepts.
#[inline(always)]
fn is_score(bytes: &[u8]) -> bool {
    (bytes.len() == 1 && bytes[0] == b'.') || parses_as_f32(bytes)
}

/// `str::parse::<f32>` on bytes.
#[inline(never)]
fn parses_as_f32(bytes: &[u8]) -> bool {
    std::str::from_utf8(bytes).is_ok_and(|text| text.parse::<f32>().is_ok())
}

/// `str::parse::<u32>` on bytes, with a fast path for plain digits.
#[inline]
fn parse_u32(bytes: &[u8]) -> Option<u32> {
    if bytes.is_empty() || bytes.len() > 9 {
        return std::str::from_utf8(bytes).ok()?.parse().ok();
    }
    let mut value = 0u32;
    for &byte in bytes {
        let digit = byte.wrapping_sub(b'0');
        if digit > 9 {
            return std::str::from_utf8(bytes).ok()?.parse().ok();
        }
        value = value * 10 + u32::from(digit);
    }
    Some(value)
}

/// Builder of `start` or `end`.
pub(crate) struct CoordinateDecoder {
    builder: UInt32Builder,
    /// One for a zero-based `start`.
    shift: u32,
    name: &'static str,
    lenient: bool,
}

impl CoordinateDecoder {
    #[inline]
    fn append(&mut self, bytes: &[u8]) -> Result<()> {
        match parse_u32(bytes) {
            Some(value) => {
                self.builder.append_value(value.saturating_sub(self.shift));
                Ok(())
            }
            None => self.append_wide(bytes),
        }
    }

    /// A value `u32` cannot hold: the file may carry it (a CSI indexes past `u32::MAX`),
    /// the column cannot. The driver knows the row from `wide_values`; a lenient decoder
    /// leaves NULL in its place.
    #[cold]
    fn append_wide(&mut self, bytes: &[u8]) -> Result<()> {
        let value = std::str::from_utf8(bytes)
            .ok()
            .and_then(|text| text.parse::<u64>().ok())
            .ok_or_else(|| {
                invalid(format!(
                    "invalid GFF {} '{}'",
                    self.name,
                    String::from_utf8_lossy(bytes)
                ))
            })?
            .saturating_sub(u64::from(self.shift));
        if let Ok(value) = u32::try_from(value) {
            self.builder.append_value(value);
        } else if self.lenient {
            self.builder.append_null();
        } else {
            return Err(out_of_range(self.name, value));
        }
        Ok(())
    }
}

#[inline]
fn append_score(builder: &mut Float32Builder, bytes: &[u8]) -> Result<()> {
    if bytes == b"." {
        builder.append_null();
        return Ok(());
    }
    let value = std::str::from_utf8(bytes)
        .ok()
        .and_then(|text| text.parse::<f32>().ok())
        .ok_or_else(|| {
            invalid(format!(
                "invalid GFF score '{}'",
                String::from_utf8_lossy(bytes)
            ))
        })?;
    builder.append_value(value);
    Ok(())
}

#[inline]
fn append_phase(builder: &mut UInt32Builder, bytes: &[u8]) {
    let value = if bytes.len() == 1 && bytes[0].is_ascii_digit() {
        Some(u32::from(bytes[0] - b'0'))
    } else {
        std::str::from_utf8(bytes)
            .ok()
            .and_then(|text| text.parse::<u8>().ok())
            .map(u32::from)
    };
    builder.append_option(value);
}

/// Appends an attribute value as [`decode_attribute_value`] returns it.
#[inline]
fn append_attribute_value(builder: &mut BinaryBuilder, value: &[u8]) -> Result<()> {
    if value.first() != Some(&b'"') && memchr::memchr(b'%', value).is_none() {
        // The helper returns such a value unchanged.
        builder.append_value(value);
        return Ok(());
    }
    let text = std::str::from_utf8(value)
        .map_err(|_| invalid("GFF attribute value is not valid UTF-8".to_string()))?;
    builder.append_value(decode_attribute_value(text).as_bytes());
    Ok(())
}

/// Visits the `key=value` pairs of an attributes field in file order: empty pairs and
/// pairs without `=` are skipped, the key ends at the first `=`.
#[inline]
fn for_each_attribute<'a>(
    attributes: &'a [u8],
    mut visit: impl FnMut(&'a [u8], &'a [u8]) -> Result<()>,
) -> Result<()> {
    if attributes.is_empty() || attributes == b"." {
        return Ok(());
    }
    let mut start = 0usize;
    loop {
        let end = memchr::memchr(b';', &attributes[start..])
            .map(|offset| start + offset)
            .unwrap_or(attributes.len());
        let pair = &attributes[start..end];
        if !pair.is_empty()
            && let Some(equals) = memchr::memchr(b'=', pair)
        {
            visit(&pair[..equals], &pair[equals + 1..])?;
        }
        if end == attributes.len() {
            return Ok(());
        }
        start = end + 1;
    }
}

/// Finishes a string builder and leaves it sized like the batch it just built.
fn finish_text(builder: &mut BinaryBuilder) -> Result<ArrayRef> {
    let binary = builder.finish();
    let (rows, bytes) = (binary.len(), binary.value_data().len());
    *builder = BinaryBuilder::with_capacity(rows, bytes + bytes / 8);
    // One UTF-8 validation per column and batch instead of one per value.
    Ok(Arc::new(StringArray::try_from_binary(binary)?))
}

/// Builder of the nested `attributes` column.
struct NestedBuilder {
    item: FieldRef,
    fields: Fields,
    offsets: Vec<i32>,
    tags: BinaryBuilder,
    values: BinaryBuilder,
    entries: i32,
}

impl NestedBuilder {
    fn finish(&mut self) -> Result<ArrayRef> {
        let tags = finish_text(&mut self.tags)?;
        let values = finish_text(&mut self.values)?;
        let entries = StructArray::try_new(self.fields.clone(), vec![tags, values], None)?;
        let offsets = std::mem::replace(&mut self.offsets, vec![0]);
        self.entries = 0;
        Ok(Arc::new(ListArray::try_new(
            FieldRef::clone(&self.item),
            OffsetBuffer::new(offsets.into()),
            Arc::new(entries),
            None,
        )?))
    }
}

/// Every requested column of the attributes field, built in one pass over the field.
///
/// A key column takes the last value of a repeated key and is null when the key is
/// missing. The nested column takes every pair in file order.
pub(crate) struct AttributesDecoder {
    /// Per requested column: a key (position in `names`) or the nested column.
    outputs: Vec<Option<usize>>,
    names: Vec<Vec<u8>>,
    builders: Vec<BinaryBuilder>,
    found: Vec<Option<(usize, usize)>>,
    nested: Option<NestedBuilder>,
}

impl AttributesDecoder {
    fn new(
        columns: impl Iterator<Item = std::result::Result<Vec<u8>, (FieldRef, Fields)>>,
    ) -> Self {
        let mut decoder = Self {
            outputs: Vec::new(),
            names: Vec::new(),
            builders: Vec::new(),
            found: Vec::new(),
            nested: None,
        };
        for column in columns {
            match column {
                Ok(name) => {
                    decoder.outputs.push(Some(decoder.names.len()));
                    decoder.names.push(name);
                    decoder.builders.push(BinaryBuilder::new());
                    decoder.found.push(None);
                }
                Err((item, fields)) => {
                    decoder.outputs.push(None);
                    decoder.nested.get_or_insert_with(|| NestedBuilder {
                        item,
                        fields,
                        offsets: vec![0],
                        tags: BinaryBuilder::new(),
                        values: BinaryBuilder::new(),
                        entries: 0,
                    });
                }
            }
        }
        decoder
    }

    #[inline]
    fn append(&mut self, attributes: &[u8]) -> Result<()> {
        let (names, found) = (&self.names, &mut self.found);
        found.fill(None);
        let base = attributes.as_ptr() as usize;
        match &mut self.nested {
            None => for_each_attribute(attributes, |key, value| {
                for (index, name) in names.iter().enumerate() {
                    if key == name.as_slice() {
                        let offset = value.as_ptr() as usize - base;
                        found[index] = Some((offset, offset + value.len()));
                    }
                }
                Ok(())
            })?,
            Some(nested) => {
                for_each_attribute(attributes, |key, value| {
                    nested.tags.append_value(key);
                    append_attribute_value(&mut nested.values, value)?;
                    nested.entries += 1;
                    for (index, name) in names.iter().enumerate() {
                        if key == name.as_slice() {
                            let offset = value.as_ptr() as usize - base;
                            found[index] = Some((offset, offset + value.len()));
                        }
                    }
                    Ok(())
                })?;
                nested.offsets.push(nested.entries);
            }
        }
        for (builder, found) in self.builders.iter_mut().zip(&self.found) {
            match *found {
                Some((start, end)) => append_attribute_value(builder, &attributes[start..end])?,
                None => builder.append_null(),
            }
        }
        Ok(())
    }

    fn finish(&mut self) -> Result<Vec<ArrayRef>> {
        let keys = self
            .builders
            .iter_mut()
            .map(finish_text)
            .collect::<Result<Vec<_>>>()?;
        let nested = match &mut self.nested {
            Some(nested) => Some(nested.finish()?),
            None => None,
        };
        Ok(self
            .outputs
            .iter()
            .map(|output| match output {
                Some(key) => Arc::clone(&keys[*key]),
                None => Arc::clone(nested.as_ref().expect("nested builder exists")),
            })
            .collect())
    }
}

/// The columns of one raw GFF field. A scan holds a handful of these for its lifetime,
/// so the size difference between the variants costs nothing.
#[allow(clippy::large_enum_variant)]
pub(crate) enum GffFields {
    Text(BinaryBuilder),
    Coordinate(CoordinateDecoder),
    Score(Float32Builder),
    Phase(UInt32Builder),
    Attributes(AttributesDecoder),
}

impl FieldDecoder for GffFields {
    #[inline]
    fn append(&mut self, raw: &[u8]) -> Result<()> {
        match self {
            Self::Text(builder) => builder.append_value(raw),
            Self::Coordinate(decoder) => decoder.append(raw)?,
            Self::Score(builder) => append_score(builder, raw)?,
            Self::Phase(builder) => append_phase(builder, raw),
            Self::Attributes(decoder) => decoder.append(raw)?,
        }
        Ok(())
    }

    fn append_rows(&mut self, round: &RawRound, slot: usize, rows: Rows<'_>) -> Result<()> {
        match self {
            Self::Text(builder) => for_rows!(rows, |iter| for row in iter {
                builder.append_value(round.field(slot, row));
            }),
            Self::Coordinate(decoder) => for_rows!(rows, |iter| for row in iter {
                decoder.append(round.field(slot, row))?;
            }),
            Self::Score(builder) => for_rows!(rows, |iter| for row in iter {
                append_score(builder, round.field(slot, row))?;
            }),
            Self::Phase(builder) => for_rows!(rows, |iter| for row in iter {
                append_phase(builder, round.field(slot, row));
            }),
            Self::Attributes(decoder) => for_rows!(rows, |iter| for row in iter {
                decoder.append(round.field(slot, row))?;
            }),
        }
        Ok(())
    }

    fn finish(&mut self) -> Result<Vec<ArrayRef>> {
        Ok(match self {
            Self::Text(builder) => vec![finish_text(builder)?],
            Self::Coordinate(decoder) => {
                let array = decoder.builder.finish();
                decoder.builder = UInt32Builder::with_capacity(array.len());
                vec![Arc::new(array)]
            }
            Self::Score(builder) => {
                let array = builder.finish();
                *builder = Float32Builder::with_capacity(array.len());
                vec![Arc::new(array)]
            }
            Self::Phase(builder) => {
                let array = builder.finish();
                *builder = UInt32Builder::with_capacity(array.len());
                vec![Arc::new(array)]
            }
            Self::Attributes(decoder) => decoder.finish()?,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{AsArray, UInt32Array};
    use datafusion::arrow::datatypes::Field;

    fn schema(attributes: &[&str]) -> Schema {
        let mut fields = vec![
            Field::new("chrom", DataType::Utf8, false),
            Field::new("start", DataType::UInt32, false),
            Field::new("end", DataType::UInt32, false),
            Field::new("type", DataType::Utf8, false),
            Field::new("source", DataType::Utf8, false),
            Field::new("score", DataType::Float32, true),
            Field::new("strand", DataType::Utf8, false),
            Field::new("phase", DataType::UInt32, true),
        ];
        for name in attributes {
            fields.push(if *name == "attributes" {
                Field::new(
                    "attributes",
                    DataType::List(Arc::new(Field::new(
                        "item",
                        DataType::Struct(Fields::from(vec![
                            Field::new("tag", DataType::Utf8, false),
                            Field::new("value", DataType::Utf8, true),
                        ])),
                        true,
                    ))),
                    true,
                )
            } else {
                Field::new(*name, DataType::Utf8, true)
            });
        }
        Schema::new(fields)
    }

    #[test]
    fn parses_u32_like_str_parse() {
        for text in [
            "0",
            "1",
            "007",
            "+5",
            "4294967295",
            "4294967296",
            "",
            "-1",
            "1 ",
            "12a",
            "999999999",
            "1000000000",
        ] {
            assert_eq!(
                parse_u32(text.as_bytes()),
                text.parse::<u32>().ok(),
                "{text}"
            );
        }
    }

    #[test]
    fn attribute_values_match_the_helper() {
        for value in ["plain", "\"quoted\"", "a%3Bb", "\"", "%", "100%25", ""] {
            let mut builder = BinaryBuilder::new();
            append_attribute_value(&mut builder, value.as_bytes()).unwrap();
            let array = builder.finish();
            assert_eq!(array.value(0), decode_attribute_value(value).as_bytes());
        }
    }

    #[test]
    fn a_coordinate_is_what_parses_as_u64() {
        let tail = "\t.\t+\t.\tID=a;Name=b;note=long enough";
        for (text, expected) in [
            ("0", true),
            ("7", true),
            ("123456789", true),
            ("1234567890123456", true),
            ("12345678901234567", true),
            ("18446744073709551615", true),
            ("18446744073709551616", false),
            ("+5", true),
            ("", false),
            ("-5", false),
            ("12a4", false),
            ("1:", false),
            ("1/", false),
            ("1 ", false),
            ("\u{0661}", false),
        ] {
            assert_eq!(
                text.parse::<u64>().is_ok(),
                expected,
                "reference for {text:?}"
            );
            // Once with a long line behind the field, once with the field at its end.
            for line in [format!("{text}{tail}"), text.to_string()] {
                assert_eq!(
                    is_coordinate(line.as_bytes(), &(0..text.len())),
                    expected,
                    "{line:?}"
                );
            }
        }
    }

    #[test]
    fn tokenizes_records_and_skips_everything_else() {
        let decoder = GffDecoder::new(&schema(&[]), false);
        let mut fields = vec![0..0; 9];
        let line = b"chr1\tsrc\tgene\t10\t20\t.\t+\t.\tID=a\textra  \r";
        assert!(decoder.tokenize(line, &mut fields).unwrap());
        assert_eq!(&line[fields[2].clone()], b"gene");
        // The ninth field is the rest of the line, trailing whitespace removed.
        assert_eq!(&line[fields[8].clone()], b"ID=a\textra");
        assert_eq!(decoder.locus(line, &fields), (&b"chr1"[..], Some(10)));

        let line = b"chr1\tsrc\tgene\t10\t20\t.\t+\t.";
        assert!(decoder.tokenize(line, &mut fields).unwrap());
        assert!(fields[8].is_empty());

        for line in [
            &b""[..],
            b"  ",
            b"##gff-version 3",
            b">chr1",
            b"ACGT",
            b"a\tb\tc",
            b"chr1\tsrc\tgene\tten\t20\t.\t+\t.\tID=a",
            b"chr1\tsrc\tgene\t10\t-20\t.\t+\t.\tID=a",
            b"chr1\tsrc\tgene\t10\t20\thigh\t+\t.\tID=a",
        ] {
            assert!(!decoder.tokenize(line, &mut fields).unwrap());
        }
    }

    #[test]
    fn one_pass_yields_keys_and_the_nested_column() {
        let schema = schema(&["ID", "attributes", "missing"]);
        let decoder = GffDecoder::new(&schema, false);
        assert_eq!(decoder.group(3), 0);
        assert_eq!(decoder.group(8), 1);
        assert!(decoder.raw_identical(0) && !decoder.raw_identical(1));
        assert!(!decoder.raw_identical(8), "attribute values are decoded");

        let mut fields = decoder.field_decoder(ATTRIBUTES, &[8, 9, 10], false);
        fields.append(b"ID=a;;flag;Name=x;ID=b%20c").unwrap();
        fields.append(b".").unwrap();
        let arrays = fields.finish().unwrap();
        let ids = arrays[0].as_string::<i32>();
        // The last value of a repeated key wins.
        assert_eq!(ids.value(0), "b c");
        assert!(ids.is_null(1));
        assert_eq!(arrays[2].null_count(), 2);
        let nested = arrays[1].as_list::<i32>();
        assert_eq!(nested.value(0).len(), 3);
        assert_eq!(nested.value(1).len(), 0);
        assert_eq!(nested.null_count(), 0);
        // The builders are empty again.
        assert_eq!(fields.finish().unwrap()[0].len(), 0);
    }

    #[test]
    fn a_coordinate_beyond_u32_is_an_error_or_a_wide_value() {
        let schema = schema(&[]);
        let zero_based = GffDecoder::new(&schema, true);

        let mut strict = zero_based.field_decoder(START, &[1], false);
        strict.append(b"1").unwrap();
        // 4294967296 is 4294967295 once shifted: the emitted value fits.
        strict.append(b"4294967296").unwrap();
        let error = strict.append(b"4294967297").unwrap_err().to_string();
        assert!(
            error.contains("GFF start 4294967296 is out of range for a UInt32 column"),
            "{error}"
        );
        assert!(
            strict
                .append(b"12x")
                .unwrap_err()
                .to_string()
                .contains("invalid GFF start")
        );
        let array = strict.finish().unwrap().remove(0);
        let array = array.as_any().downcast_ref::<UInt32Array>().unwrap();
        assert_eq!(array.values(), &[0, u32::MAX]);

        let mut lenient = zero_based.field_decoder(END, &[2], true);
        lenient.append(b"7").unwrap();
        lenient.append(b"4294967300").unwrap();
        assert!(lenient.append(b"x").is_err());
        assert_eq!(lenient.finish().unwrap()[0].null_count(), 1);

        // The driver learns of the value before anything is decoded.
        let line = b"chr1\ts\tgene\t4294967297\t4294967300\t.\t+\t.";
        let mut fields = vec![0..0; 9];
        assert!(zero_based.tokenize(line, &mut fields).unwrap());
        let mut wide = Vec::new();
        zero_based.wide_values(line, &fields, &mut wide);
        assert_eq!(
            wide,
            vec![
                (1, ScalarValue::UInt64(Some(4_294_967_296))),
                (2, ScalarValue::UInt64(Some(4_294_967_300)))
            ]
        );
        let line = b"chr1\ts\tgene\t4294967296\t0000000020\t.\t+\t.";
        assert!(zero_based.tokenize(line, &mut fields).unwrap());
        wide.clear();
        zero_based.wide_values(line, &fields, &mut wide);
        assert!(wide.is_empty(), "the shifted start fits");
        assert_eq!(zero_based.wide_type(2), Some(DataType::UInt64));
        assert_eq!(zero_based.wide_type(0), None);
    }
}
