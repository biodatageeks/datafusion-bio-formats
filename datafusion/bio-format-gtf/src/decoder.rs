//! GTF as a [`StagedDecoder`]: how a line splits into its nine raw fields and how each
//! column is converted. Every conversion exists once and is used by every read path.

use datafusion::arrow::array::{
    Array, ArrayRef, BinaryBuilder, Float32Builder, ListArray, StringArray, StructArray,
    UInt32Builder,
};
use datafusion::arrow::buffer::OffsetBuffer;
use datafusion::arrow::datatypes::{DataType, FieldRef, Fields, Schema};
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion_bio_format_core::pushdown::{
    FieldDecoder, RawRound, Rows, StagedDecoder, split_tab_fields,
};
use std::io::Write;
use std::ops::Range;
use std::sync::Arc;

/// Raw field numbers of a GTF line.
const SEQNAME: usize = 0;
const SOURCE: usize = 1;
const FEATURE: usize = 2;
const START: usize = 3;
const END: usize = 4;
const SCORE: usize = 5;
const STRAND: usize = 6;
const FRAME: usize = 7;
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
    /// `score`: anything that is not a number is null.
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

/// The error of a line that is neither skipped nor a record: the query fails, whichever
/// columns it reads.
fn invalid_line(message: String) -> DataFusionError {
    DataFusionError::IoError(std::io::Error::new(
        std::io::ErrorKind::InvalidData,
        message,
    ))
}

/// The error of a start or end field that is not an integer.
#[cold]
fn invalid_position(name: &str, bytes: &[u8]) -> DataFusionError {
    let text = String::from_utf8_lossy(bytes);
    let reason = match text.parse::<u64>() {
        Err(error) => error.to_string(),
        Ok(_) => "invalid digit found in string".to_string(),
    };
    invalid_line(format!("Invalid {name} position '{text}': {reason}"))
}

fn out_of_range(name: &str, value: impl std::fmt::Display) -> DataFusionError {
    DataFusionError::Execution(format!(
        "GTF {name} {value} is out of range for a UInt32 column"
    ))
}

/// The GTF decoder of one table schema.
#[derive(Debug)]
pub(crate) struct GtfDecoder {
    kinds: Vec<ColumnKind>,
    zero_based: bool,
}

impl GtfDecoder {
    /// Derives the decoder from the table schema: the eight fixed columns, then one
    /// column per requested attribute key, a list column being the nested attributes.
    pub(crate) fn new(schema: &Schema, zero_based: bool) -> Self {
        let mut kinds = vec![
            ColumnKind::Text(SEQNAME),
            ColumnKind::Start,
            ColumnKind::End,
            ColumnKind::Text(FEATURE),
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

impl StagedDecoder for GtfDecoder {
    type Fields = GtfFields;

    fn raw_field_count(&self) -> usize {
        9
    }

    fn raw_field(&self, column: usize) -> usize {
        match &self.kinds[column] {
            ColumnKind::Text(field) => *field,
            ColumnKind::Start => START,
            ColumnKind::End => END,
            ColumnKind::Score => SCORE,
            ColumnKind::Phase => FRAME,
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

    /// The line rules of GTF, the same on every read path:
    ///
    /// - a line ends at `\n` or `\r\n`; nothing else is trimmed;
    /// - an empty line and a line that starts with `#` are skipped;
    /// - any other line is a record and must have at least nine tab-separated fields
    ///   (the fields past the ninth are ignored) and an integer start and end, or the
    ///   query fails.
    ///
    /// A start or end beyond `u32::MAX` is still an integer: it is reported by
    /// [`Self::wide_values`], and the query fails only if the record is returned.
    #[inline]
    fn tokenize(&self, record: &[u8], fields: &mut [Range<usize>]) -> Result<bool> {
        let line = record.strip_suffix(b"\r").unwrap_or(record);
        if line.is_empty() || line[0] == b'#' {
            return Ok(false);
        }
        let found = split_tab_fields(line, fields);
        if found < 9 {
            return Err(invalid_line(format!(
                "GTF line has {found} fields, expected 9"
            )));
        }
        // The ninth field ends at the next tab, not at the end of the line.
        let attributes = &mut fields[ATTRIBUTES];
        if let Some(tab) = memchr::memchr(b'\t', &line[attributes.start..attributes.end]) {
            attributes.end = attributes.start + tab;
        }
        // Checked here, for every query alike, so that the outcome does not depend on
        // the columns a query reads.
        for (field, name) in [(START, "start"), (END, "end")] {
            let bytes = &line[fields[field].start..fields[field].end];
            if !is_coordinate(bytes) {
                return Err(invalid_position(name, bytes));
            }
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

    fn field_decoder(&self, raw_field: usize, columns: &[usize], lenient: bool) -> GtfFields {
        match raw_field {
            START | END => {
                let start = raw_field == START;
                GtfFields::Coordinate(CoordinateDecoder {
                    builder: UInt32Builder::new(),
                    shift: u32::from(start && self.zero_based),
                    name: if start { "start" } else { "end" },
                    lenient,
                })
            }
            SCORE => GtfFields::Score(Float32Builder::new()),
            FRAME => GtfFields::Phase(UInt32Builder::new()),
            ATTRIBUTES => {
                GtfFields::Attributes(AttributesDecoder::new(columns.iter().map(|&column| {
                    match &self.kinds[column] {
                        ColumnKind::NestedAttributes(item, fields) => {
                            AttributeColumn::Nested(item, fields)
                        }
                        ColumnKind::Attribute(name) => AttributeColumn::Key(name),
                        _ => unreachable!("column is not decoded from the attributes field"),
                    }
                })))
            }
            _ => GtfFields::Text(BinaryBuilder::new()),
        }
    }

    #[inline]
    fn locus<'a>(&self, record: &'a [u8], fields: &[Range<usize>]) -> (&'a [u8], Option<u64>) {
        let start = &record[fields[START].start..fields[START].end];
        (
            &record[fields[SEQNAME].start..fields[SEQNAME].end],
            std::str::from_utf8(start)
                .ok()
                .and_then(|text| text.parse().ok()),
        )
    }
}

/// Whether `str::parse::<u64>` accepts the bytes: the test of a start or end field. A
/// value past `u32::MAX` is a coordinate too; the scan fails if such a record is emitted.
#[inline]
fn is_coordinate(bytes: &[u8]) -> bool {
    if !bytes.is_empty() && bytes.len() <= 19 && bytes.iter().all(u8::is_ascii_digit) {
        return true;
    }
    std::str::from_utf8(bytes).is_ok_and(|text| text.parse::<u64>().is_ok())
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
            .ok_or_else(|| invalid_position(self.name, bytes))?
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

/// `.` is null, and so is anything `str::parse::<f32>` rejects.
#[inline]
fn append_score(builder: &mut Float32Builder, bytes: &[u8]) {
    let value = if bytes == b"." {
        None
    } else {
        std::str::from_utf8(bytes)
            .ok()
            .and_then(|text| text.parse::<f32>().ok())
    };
    builder.append_option(value);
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

/// `str::trim` on bytes: the ASCII whitespace of `char::is_whitespace` is removed
/// directly, a non-ASCII end defers to `str` for the Unicode rules.
#[inline]
fn trim(mut bytes: &[u8]) -> &[u8] {
    const fn is_space(byte: u8) -> bool {
        matches!(byte, b'\t'..=b'\r' | b' ')
    }
    while let [first, rest @ ..] = bytes {
        if !is_space(*first) {
            break;
        }
        bytes = rest;
    }
    while let [rest @ .., last] = bytes {
        if !is_space(*last) {
            break;
        }
        bytes = rest;
    }
    let non_ascii = |byte: Option<&u8>| byte.is_some_and(|byte| *byte >= 0x80);
    if (non_ascii(bytes.first()) || non_ascii(bytes.last()))
        && let Ok(text) = std::str::from_utf8(bytes)
    {
        return text.trim().as_bytes();
    }
    bytes
}

/// One `;`-separated piece of an attributes field as `(key, value)`.
///
/// The piece is trimmed; the key ends at its first space; the value is the rest,
/// trimmed and without one pair of enclosing double quotes. A piece that is empty or
/// has no space is not a pair. Nothing is unescaped.
#[inline]
fn parse_pair(pair: &[u8]) -> Option<(&[u8], &[u8])> {
    let trimmed = trim(pair);
    if trimmed.is_empty() {
        return None;
    }
    let space = memchr::memchr(b' ', trimmed)?;
    let value = trim(&trimmed[space + 1..]);
    let unquoted = match value {
        [b'"', inner @ .., b'"'] => inner,
        _ => value,
    };
    Some((&trimmed[..space], unquoted))
}

/// Visits the pairs of an attributes field in file order. The field is split on every
/// `;`, also one inside a quoted value.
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
        if let Some((key, value)) = parse_pair(&attributes[start..end]) {
            visit(key, value)?;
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

/// A requested column of the attributes field.
enum AttributeColumn<'a> {
    /// The values of one key.
    Key(&'a [u8]),
    /// Every pair, as a list of `(tag, value)`.
    Nested(&'a FieldRef, &'a Fields),
}

/// Every requested column of the attributes field, built in one pass over the field.
///
/// A key column joins the values of a repeated key with `,` in file order and is null
/// when the key is missing. The nested column takes every pair in file order.
pub(crate) struct AttributesDecoder {
    /// Per requested column: a key (position in `names`) or the nested column.
    outputs: Vec<Option<usize>>,
    names: Vec<Vec<u8>>,
    /// Per key: the values of the record being decoded are written straight into the
    /// builder; the row is closed once the whole field is read.
    builders: Vec<BinaryBuilder>,
    /// Per key: whether the record being decoded has the key.
    seen: Vec<bool>,
    nested: Option<NestedBuilder>,
}

impl AttributesDecoder {
    fn new<'a>(columns: impl Iterator<Item = AttributeColumn<'a>>) -> Self {
        let mut decoder = Self {
            outputs: Vec::new(),
            names: Vec::new(),
            builders: Vec::new(),
            seen: Vec::new(),
            nested: None,
        };
        for column in columns {
            match column {
                AttributeColumn::Key(name) => {
                    decoder.outputs.push(Some(decoder.names.len()));
                    decoder.names.push(name.to_vec());
                    decoder.builders.push(BinaryBuilder::new());
                    decoder.seen.push(false);
                }
                AttributeColumn::Nested(item, fields) => {
                    decoder.outputs.push(None);
                    decoder.nested.get_or_insert_with(|| NestedBuilder {
                        item: FieldRef::clone(item),
                        fields: fields.clone(),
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
        let (names, builders, seen) = (&self.names, &mut self.builders, &mut self.seen);
        seen.fill(false);
        let mut add_to_keys = |key: &[u8], value: &[u8]| -> Result<()> {
            for (index, name) in names.iter().enumerate() {
                if key == name.as_slice() {
                    let builder = &mut builders[index];
                    if std::mem::replace(&mut seen[index], true) {
                        builder.write_all(b",")?;
                    }
                    builder.write_all(value)?;
                }
            }
            Ok(())
        };
        match &mut self.nested {
            None => for_each_attribute(attributes, add_to_keys)?,
            Some(nested) => {
                for_each_attribute(attributes, |key, value| {
                    nested.tags.append_value(key);
                    nested.values.append_value(value);
                    nested.entries += 1;
                    add_to_keys(key, value)
                })?;
                nested.offsets.push(nested.entries);
            }
        }
        for (builder, seen) in self.builders.iter_mut().zip(&self.seen) {
            if *seen {
                // Closes the row over the bytes written above.
                builder.append_value(b"");
            } else {
                builder.append_null();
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

/// The columns of one raw GTF field. A scan holds a handful of these for its lifetime,
/// so the size difference between the variants costs nothing.
#[allow(clippy::large_enum_variant)]
pub(crate) enum GtfFields {
    Text(BinaryBuilder),
    Coordinate(CoordinateDecoder),
    Score(Float32Builder),
    Phase(UInt32Builder),
    Attributes(AttributesDecoder),
}

impl FieldDecoder for GtfFields {
    #[inline]
    fn append(&mut self, raw: &[u8]) -> Result<()> {
        match self {
            Self::Text(builder) => builder.append_value(raw),
            Self::Coordinate(decoder) => decoder.append(raw)?,
            Self::Score(builder) => append_score(builder, raw),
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
                append_score(builder, round.field(slot, row));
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
    use datafusion::arrow::array::{AsArray, Float32Array, UInt32Array};
    use datafusion::arrow::datatypes::Field;
    use std::collections::HashMap;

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

    /// The pair rule this crate has always applied, on `str`: the reference the byte
    /// parser is checked against.
    fn reference_pair(pair: &str) -> Option<(&str, &str)> {
        let trimmed = pair.trim();
        if trimmed.is_empty() {
            return None;
        }
        let space_pos = trimmed.find(' ')?;
        let key = &trimmed[..space_pos];
        let value = trimmed[space_pos + 1..].trim();
        let unquoted = if value.starts_with('"') && value.ends_with('"') && value.len() >= 2 {
            &value[1..value.len() - 1]
        } else {
            value
        };
        Some((key, unquoted))
    }

    /// The attribute columns as the reference rule gives them: every pair in file order,
    /// and per key its values joined with `,`.
    type ReferenceColumns = (Vec<(String, String)>, HashMap<String, String>);

    fn reference_columns(attributes: &str) -> ReferenceColumns {
        let mut pairs = Vec::new();
        let mut joined: HashMap<String, String> = HashMap::new();
        if attributes.is_empty() || attributes == "." {
            return (pairs, joined);
        }
        for pair in attributes.split(';') {
            if let Some((key, value)) = reference_pair(pair) {
                pairs.push((key.to_string(), value.to_string()));
                joined
                    .entry(key.to_string())
                    .and_modify(|existing| {
                        existing.push(',');
                        existing.push_str(value);
                    })
                    .or_insert_with(|| value.to_string());
            }
        }
        (pairs, joined)
    }

    const ATTRIBUTE_FIELDS: [&str; 16] = [
        "gene_id \"G1\"; transcript_id \"T1\"; level 2; tag \"basic\"; tag \"CCDS\";",
        "gene_id \"G1\";tag \"a\";tag \"\";tag b;  tag   \"c d\"  ;",
        "tag \"x; y\"; gene_id \"semicolon in quotes is split\"",
        "gene_id G1",
        "gene_id \"",
        "gene_id \"\"",
        "gene_id  \" padded \" ",
        "flag; gene_id \"G1\";; ;",
        ".",
        "",
        " . ",
        "gene_id\t\"tab is not a separator\"",
        "gene_id \"a%3Bb\"; note \"not = decoded\"; tag \"q\"uote\"",
        "\u{a0}gene_id \"nbsp\"\u{a0}; tag\u{a0}\"x\"; tag \u{3000}\"wide space\"\u{3000}",
        "gene_id \"\u{e9}t\u{e9}\"; \u{e9} \u{e9}; tag \u{e9}",
        "tag \"one\"; gene_id \"G\"; tag \"two\"; level 1; tag \"three\"\r",
    ];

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
            assert_eq!(
                is_coordinate(text.as_bytes()),
                text.parse::<u64>().is_ok(),
                "{text}"
            );
        }
        assert!(is_coordinate(b"18446744073709551615"));
        assert!(!is_coordinate(b"18446744073709551616"));
        assert!(!is_coordinate(b"\xff"));
    }

    #[test]
    fn trims_like_str_trim() {
        for text in [
            "",
            " ",
            " a ",
            "\t a\u{b}\u{c}\r\n",
            "\u{a0}a\u{a0}",
            " \u{a0} a b \u{2003}\t",
            "\u{e9}",
            " \u{e9} ",
            "\u{3000}",
        ] {
            assert_eq!(trim(text.as_bytes()), text.trim().as_bytes(), "{text:?}");
        }
        // Bytes that are not UTF-8 keep their non-ASCII ends.
        assert_eq!(trim(b" \xff a \xff "), b"\xff a \xff");
    }

    #[test]
    fn pairs_match_the_reference_rule() {
        let mut pairs = 0;
        for attributes in ATTRIBUTE_FIELDS {
            for pair in attributes.split(';') {
                let expected =
                    reference_pair(pair).map(|(key, value)| (key.as_bytes(), value.as_bytes()));
                assert_eq!(parse_pair(pair.as_bytes()), expected, "{pair:?}");
                pairs += usize::from(expected.is_some());
            }
        }
        assert!(pairs > 25);
    }

    #[test]
    fn attribute_columns_match_the_reference_rule() {
        let keys = ["gene_id", "tag", "level", "missing", "\u{e9}"];
        // Keys only, the nested column only, and both in one pass.
        let layouts: [&[&str]; 3] = [
            &keys,
            &["attributes"],
            &["tag", "attributes", "gene_id", "level", "missing", "\u{e9}"],
        ];
        for layout in layouts {
            let schema = schema(layout);
            let decoder = GtfDecoder::new(&schema, false);
            let columns: Vec<usize> = (8..8 + layout.len()).collect();
            let mut fields = decoder.field_decoder(ATTRIBUTES, &columns, false);
            for attributes in ATTRIBUTE_FIELDS {
                fields.append(attributes.as_bytes()).unwrap();
            }
            let arrays = fields.finish().unwrap();
            assert_eq!(arrays.len(), layout.len());
            for (row, attributes) in ATTRIBUTE_FIELDS.iter().enumerate() {
                let (pairs, joined) = reference_columns(attributes);
                for (name, array) in layout.iter().zip(&arrays) {
                    if *name == "attributes" {
                        let list = array.as_list::<i32>();
                        assert!(list.is_valid(row));
                        let entries = list.value(row);
                        let entries = entries.as_struct();
                        let tags = entries.column(0).as_string::<i32>();
                        let values = entries.column(1).as_string::<i32>();
                        let actual: Vec<(String, String)> = (0..entries.len())
                            .map(|entry| {
                                assert!(values.is_valid(entry));
                                (
                                    tags.value(entry).to_string(),
                                    values.value(entry).to_string(),
                                )
                            })
                            .collect();
                        assert_eq!(actual, pairs, "{attributes:?}");
                    } else {
                        let strings = array.as_string::<i32>();
                        let actual = strings.is_valid(row).then(|| strings.value(row));
                        assert_eq!(
                            actual,
                            joined.get(*name).map(String::as_str),
                            "{name} of {attributes:?}"
                        );
                    }
                }
            }
            // The builders are empty again.
            assert!(
                fields
                    .finish()
                    .unwrap()
                    .iter()
                    .all(|array| array.is_empty())
            );
        }
    }

    #[test]
    fn repeated_keys_are_joined_in_file_order() {
        let schema = schema(&["tag", "level"]);
        let decoder = GtfDecoder::new(&schema, false);
        assert_eq!(decoder.group(3), 0);
        assert_eq!(decoder.group(8), 1);
        assert!(decoder.raw_identical(0) && !decoder.raw_identical(1));
        assert!(!decoder.raw_identical(8), "attribute values are unquoted");

        let mut fields = decoder.field_decoder(ATTRIBUTES, &[8, 9], false);
        fields
            .append(b"tag \"basic\"; level 2; tag \"TAGENE\"; tag \"CCDS\";")
            .unwrap();
        fields.append(b"level 3;").unwrap();
        fields.append(b"tag \"\"; tag \"\";").unwrap();
        let arrays = fields.finish().unwrap();
        let tags = arrays[0].as_string::<i32>();
        assert_eq!(tags.value(0), "basic,TAGENE,CCDS");
        assert!(tags.is_null(1));
        assert!(tags.is_valid(2));
        assert_eq!(tags.value(2), ",");
        let levels = arrays[1].as_string::<i32>();
        assert_eq!((levels.value(0), levels.value(1)), ("2", "3"));
        assert!(levels.is_null(2));
    }

    #[test]
    fn tokenizes_records_skips_comments_and_fails_on_anything_else() {
        let decoder = GtfDecoder::new(&schema(&[]), false);
        let mut fields = vec![0..0; 9];
        let text = |line: &'static [u8], range: &Range<usize>| {
            std::str::from_utf8(&line[range.clone()]).unwrap()
        };

        // A CRLF line ending is removed; other trailing whitespace is part of the field.
        let line = b"chr1\tsrc\tgene\t10\t20\t.\t+\t.\tgene_id \"a\";  \r";
        assert!(decoder.tokenize(line, &mut fields).unwrap());
        assert_eq!(text(line, &fields[2]), "gene");
        assert_eq!(text(line, &fields[8]), "gene_id \"a\";  ");
        assert_eq!(decoder.locus(line, &fields), (&b"chr1"[..], Some(10)));

        // Fields past the ninth are ignored.
        let line = b"chr1\tsrc\tgene\t10\t20\t.\t+\t.\tgene_id \"a\";\tmore\tfields";
        assert!(decoder.tokenize(line, &mut fields).unwrap());
        assert_eq!(text(line, &fields[8]), "gene_id \"a\";");

        // An empty ninth field is a record without attributes; the score and the phase
        // are not checked (they decode to NULL).
        let line = b"chr1\tsrc\tgene\t+10\t20\thigh\t+\tx\t";
        assert!(decoder.tokenize(line, &mut fields).unwrap());
        assert!(fields[8].is_empty());
        assert_eq!(decoder.locus(line, &fields).1, Some(10));

        for line in [
            &b""[..],
            b"\r",
            b"#",
            b"##format: gtf",
            b"#!genome-build x\r",
        ] {
            assert!(!decoder.tokenize(line, &mut fields).unwrap());
        }

        for (line, message) in [
            ("  ", "GTF line has 1 fields, expected 9"),
            ("\r\r", "GTF line has 1 fields, expected 9"),
            (" #", "GTF line has 1 fields, expected 9"),
            ("a\tb\tc", "GTF line has 3 fields, expected 9"),
            (
                "chr1\tsrc\tgene\t10\t20\t.\t+\t.",
                "GTF line has 8 fields, expected 9",
            ),
            (
                "chr1\tsrc\tgene\tten\t20\t.\t+\t.\tgene_id \"a\";",
                "Invalid start position 'ten': invalid digit found in string",
            ),
            (
                "chr1\tsrc\tgene\t10\t-20\t.\t+\t.\tgene_id \"a\";",
                "Invalid end position '-20': invalid digit found in string",
            ),
            (
                "chr1\tsrc\tgene\t\t20\t.\t+\t.\tgene_id \"a\";",
                "Invalid start position '': cannot parse integer from empty string",
            ),
            (
                "chr1\tsrc\tgene\t10\t99999999999999999999\t.\t+\t.\tgene_id \"a\";",
                "Invalid end position '99999999999999999999': number too large to fit in target type",
            ),
        ] {
            let error = decoder
                .tokenize(line.as_bytes(), &mut fields)
                .unwrap_err()
                .to_string();
            assert!(error.contains(message), "{error}");
        }
    }

    #[test]
    fn scores_and_phases_that_are_not_numbers_are_null() {
        let decoder = GtfDecoder::new(&schema(&[]), false);
        let mut scores = decoder.field_decoder(SCORE, &[5], false);
        for raw in [".", "0.5", "1e2", "high", "", "NaN", "-0", " 1"] {
            scores.append(raw.as_bytes()).unwrap();
        }
        let array = scores.finish().unwrap().remove(0);
        let array = array.as_any().downcast_ref::<Float32Array>().unwrap();
        let nulls: Vec<bool> = (0..array.len()).map(|row| array.is_null(row)).collect();
        assert_eq!(nulls, [true, false, false, true, true, false, false, true]);
        assert_eq!((array.value(1), array.value(2)), (0.5, 100.0));
        assert!(array.value(5).is_nan() && array.value(6).is_sign_negative());

        let mut phases = decoder.field_decoder(FRAME, &[7], false);
        for raw in [".", "0", "2", "+1", "255", "256", "x", ""] {
            phases.append(raw.as_bytes()).unwrap();
        }
        let array = phases.finish().unwrap().remove(0);
        let array = array.as_any().downcast_ref::<UInt32Array>().unwrap();
        let values: Vec<Option<u32>> = array.iter().collect();
        assert_eq!(
            values,
            [None, Some(0), Some(2), Some(1), Some(255), None, None, None]
        );
    }

    #[test]
    fn a_coordinate_beyond_u32_is_an_error_or_a_wide_value() {
        let schema = schema(&[]);
        let zero_based = GtfDecoder::new(&schema, true);

        let mut strict = zero_based.field_decoder(START, &[1], false);
        strict.append(b"1").unwrap();
        strict.append(b"0").unwrap();
        // 4294967296 is 4294967295 once shifted: the emitted value fits.
        strict.append(b"4294967296").unwrap();
        let error = strict.append(b"4294967297").unwrap_err().to_string();
        assert!(
            error.contains("GTF start 4294967296 is out of range for a UInt32 column"),
            "{error}"
        );
        let array = strict.finish().unwrap().remove(0);
        let array = array.as_any().downcast_ref::<UInt32Array>().unwrap();
        assert_eq!(array.values(), &[0, 0, u32::MAX]);

        let mut lenient = zero_based.field_decoder(END, &[2], true);
        lenient.append(b"7").unwrap();
        lenient.append(b"4294967300").unwrap();
        assert_eq!(lenient.finish().unwrap()[0].null_count(), 1);
        let mut strict = zero_based.field_decoder(END, &[2], false);
        let error = strict.append(b"4294967300").unwrap_err().to_string();
        assert!(
            error.contains("GTF end 4294967300 is out of range for a UInt32 column"),
            "{error}"
        );

        // The driver learns of the value before anything is decoded.
        let line = b"chr1\ts\tgene\t4294967297\t4294967300\t.\t+\t.\tgene_id \"a\";";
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
        assert_eq!(
            zero_based.locus(line, &fields),
            (&b"chr1"[..], Some(4_294_967_297))
        );
        let line = b"chr1\ts\tgene\t4294967296\t0000000020\t.\t+\t.\tgene_id \"a\";";
        assert!(zero_based.tokenize(line, &mut fields).unwrap());
        wide.clear();
        zero_based.wide_values(line, &fields, &mut wide);
        assert!(wide.is_empty(), "the shifted start fits");
        assert_eq!(zero_based.wide_type(1), Some(DataType::UInt64));
        assert_eq!(zero_based.wide_type(2), Some(DataType::UInt64));
        assert_eq!(zero_based.wide_type(0), None);
        let error = zero_based
            .out_of_range(2, &ScalarValue::UInt64(Some(4_294_967_300)))
            .to_string();
        assert!(
            error.contains("GTF end 4294967300 is out of range for a UInt32 column"),
            "{error}"
        );
    }
}
