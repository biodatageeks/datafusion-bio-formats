//! The raw round and the per-format decoder traits.

use datafusion::arrow::array::ArrayRef;
use datafusion::arrow::datatypes::DataType;
use datafusion::common::{DataFusionError, Result, ScalarValue};
use std::ops::Range;

/// One round of records as columns of raw bytes.
///
/// `data` holds the bytes of the needed raw fields in arrival order (row by row, and
/// inside a row in raw-field order). `ends[row * slots + slot]` is the end offset of
/// that row's value of the needed field `slot`; a value starts where the previous one
/// ends. The buffers are allocated once and cleared between rounds, and a round is
/// never compacted: a filter only narrows the list of rows later steps visit.
#[derive(Debug, Default)]
pub struct RawRound {
    data: Vec<u8>,
    ends: Vec<u32>,
    slots: usize,
    rows: usize,
}

impl RawRound {
    /// Creates a round that stores `slots` raw fields per record.
    pub fn new(slots: usize) -> Self {
        Self {
            data: Vec::new(),
            ends: Vec::new(),
            slots,
            rows: 0,
        }
    }

    /// Number of records held.
    #[inline]
    pub fn rows(&self) -> usize {
        self.rows
    }

    /// Number of raw fields stored per record.
    pub fn slots(&self) -> usize {
        self.slots
    }

    /// Drops every record and keeps the allocations.
    pub fn clear(&mut self) {
        self.data.clear();
        self.ends.clear();
        self.rows = 0;
    }

    /// Bytes allocated by the round (raw data plus offsets).
    pub fn allocated_bytes(&self) -> usize {
        self.data.capacity() + self.ends.capacity() * std::mem::size_of::<u32>()
    }

    /// Appends one record: the bytes of every needed raw field, in raw-field order.
    ///
    /// `fields[f]` is the byte range of raw field `f` inside `record`, and `needed`
    /// lists the raw fields the scan uses, ascending; its position in the list is the
    /// field's slot.
    #[inline]
    pub fn push(&mut self, record: &[u8], fields: &[Range<usize>], needed: &[usize]) -> Result<()> {
        debug_assert_eq!(needed.len(), self.slots);
        let (data_len, ends_len) = (self.data.len(), self.ends.len());
        for &field in needed {
            let range = &fields[field];
            self.data.extend_from_slice(&record[range.start..range.end]);
            // Truncates only when the check below fails, which removes the record.
            self.ends.push(self.data.len() as u32);
        }
        // Offsets are `u32`: the data of a round may not pass `u32::MAX` bytes. Checked
        // once per record, after the copy, to keep the loop above free of branches.
        if self.data.len() > u32::MAX as usize {
            self.data.truncate(data_len);
            self.ends.truncate(ends_len);
            return Err(DataFusionError::Execution(
                "a round of records exceeds 4 GiB of raw field data; lower the batch size"
                    .to_string(),
            ));
        }
        self.rows += 1;
        Ok(())
    }

    /// The raw value of the needed field `slot` in `row`.
    #[inline(always)]
    pub fn field(&self, slot: usize, row: usize) -> &[u8] {
        let index = row * self.slots + slot;
        let start = if index > 0 {
            self.ends[index - 1] as usize
        } else {
            0
        };
        &self.data[start..self.ends[index] as usize]
    }
}

/// The rows of a round a decoder visits.
#[derive(Debug, Clone, Copy)]
pub enum Rows<'a> {
    /// Every row from the first (inclusive) to the second (exclusive).
    Range(usize, usize),
    /// The listed rows, ascending.
    Indices(&'a [u32]),
}

impl Rows<'_> {
    /// Number of rows visited.
    pub fn len(&self) -> usize {
        match self {
            Rows::Range(start, end) => end - start,
            Rows::Indices(indices) => indices.len(),
        }
    }

    /// Whether no row is visited.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// The round row at `position` of the visit.
    pub fn row(&self, position: usize) -> usize {
        match self {
            Rows::Range(start, _) => start + position,
            Rows::Indices(indices) => indices[position] as usize,
        }
    }
}

/// Builds the columns that one pass over one raw field yields.
///
/// For a fixed field this is one column. For a nested field (GFF attributes, VCF INFO,
/// BAM tags) it is every requested column of that field, so the field is walked once per
/// row however many of its keys are used.
pub trait FieldDecoder: Send {
    /// Appends one row to every column from the raw bytes of the field.
    fn append(&mut self, raw: &[u8]) -> Result<()>;

    /// Appends the given rows of a round; `slot` is the field's slot in the round.
    ///
    /// The default visits the rows one by one. A format overrides it to select the
    /// conversion once per column instead of once per value.
    fn append_rows(&mut self, round: &RawRound, slot: usize, rows: Rows<'_>) -> Result<()> {
        match rows {
            Rows::Range(start, end) => {
                for row in start..end {
                    self.append(round.field(slot, row))?;
                }
            }
            Rows::Indices(indices) => {
                for &row in indices {
                    self.append(round.field(slot, row as usize))?;
                }
            }
        }
        Ok(())
    }

    /// Builds the columns, in the order they were requested, and leaves the builders
    /// empty for the next batch.
    fn finish(&mut self) -> Result<Vec<ArrayRef>>;
}

/// What a format supplies to get staged decoding and filter pushdown: how to split a
/// record into raw fields, and how to convert the columns of one raw field.
///
/// The value of a column is produced in exactly one place (the [`FieldDecoder`]), and the
/// scan filter reads that value.
pub trait StagedDecoder: Send + Sync + 'static {
    /// Builder of the columns of one raw field.
    type Fields: FieldDecoder;

    /// Number of raw fields a record is split into.
    fn raw_field_count(&self) -> usize;

    /// The raw field a table column is decoded from.
    fn raw_field(&self, column: usize) -> usize;

    /// The decode group of a column; groups are tried in ascending order.
    ///
    /// A group is the set of columns one pass over a raw field yields; cheap fixed
    /// fields come first. The default puts every column in one group, which is always
    /// correct.
    fn group(&self, _column: usize) -> u8 {
        0
    }

    /// Whether the emitted value of a column is its raw field unchanged, so that an
    /// equality on it can be decided on raw bytes before the record is held.
    ///
    /// A column that is shifted, decoded, joined or parsed must not be declared. The
    /// default is always correct.
    fn raw_identical(&self, _column: usize) -> bool {
        false
    }

    /// A type that holds every value the file can carry for a column whose own type
    /// cannot (a `UInt32` coordinate of a file indexed past `u32::MAX`).
    ///
    /// [`Self::wide_values`] reports such values in this type.
    fn wide_type(&self, _column: usize) -> Option<DataType> {
        None
    }

    /// Appends to `wide` every `(column, value)` of the record whose value the type of
    /// its column cannot hold, whether or not the scan decodes that column.
    ///
    /// It is called for every record, so the common case must cost next to nothing (for
    /// a decimal coordinate: a length check). The driver decides the predicates that
    /// read such a column on the value itself, and fails the scan when the record
    /// survives them: a record the table cannot represent is never emitted in part.
    #[inline]
    fn wide_values(
        &self,
        _record: &[u8],
        _fields: &[Range<usize>],
        _wide: &mut Vec<(usize, ScalarValue)>,
    ) {
    }

    /// The error for a record that holds `value` in `column` and would be emitted.
    fn out_of_range(&self, column: usize, value: &ScalarValue) -> DataFusionError {
        DataFusionError::Execution(format!(
            "value {value} of column {column} is out of range for its type"
        ))
    }

    /// Splits one record into its raw fields: `fields[f]` receives the byte range of raw
    /// field `f` inside `record`. Returns `false` for a record that holds no row (a
    /// comment, a blank line).
    ///
    /// The driver stores the needed fields; nothing is decoded here.
    fn tokenize(&self, record: &[u8], fields: &mut [Range<usize>]) -> Result<bool>;

    /// Creates the decoder of `columns`, all of which come from `raw_field`.
    ///
    /// A `lenient` decoder appends NULL for a value [`Self::wide_values`] reports (the
    /// driver decides such a row itself); otherwise such a value is an error.
    fn field_decoder(&self, raw_field: usize, columns: &[usize], lenient: bool) -> Self::Fields;

    /// The reference sequence name and the 1-based start of a record, for the ownership
    /// check of an indexed scan. `None` as start means it cannot be read; the record is
    /// then kept and fails where its start is decoded.
    ///
    /// Only formats read through [`IndexedScan`](super::IndexedScan) implement this.
    fn locus<'a>(&self, _record: &'a [u8], _fields: &[Range<usize>]) -> (&'a [u8], Option<u64>) {
        (&[], None)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_keeps_only_needed_fields() {
        let needed = [1, 3];
        let mut round = RawRound::new(2);
        for record in [&b"aa|gene|x|ID=a"[..], b"b|exon|yy|ID=bb"] {
            let mut fields = Vec::new();
            let mut start = 0;
            for part in record.split(|&byte| byte == b'|') {
                fields.push(start..start + part.len());
                start += part.len() + 1;
            }
            round.push(record, &fields, &needed).unwrap();
        }
        assert_eq!(round.rows(), 2);
        assert_eq!(round.field(0, 0), b"gene");
        assert_eq!(round.field(1, 0), b"ID=a");
        assert_eq!(round.field(0, 1), b"exon");
        assert_eq!(round.field(1, 1), b"ID=bb");
        assert!(round.allocated_bytes() >= 16 + 4 * 4);

        round.clear();
        assert_eq!(round.rows(), 0);
        assert_eq!(round.slots(), 2);
    }

    #[test]
    fn rows_report_their_round_row() {
        assert_eq!(Rows::Range(3, 7).len(), 4);
        assert_eq!(Rows::Range(3, 7).row(2), 5);
        let indices = [1u32, 4, 9];
        assert_eq!(Rows::Indices(&indices).len(), 3);
        assert_eq!(Rows::Indices(&indices).row(2), 9);
        assert!(Rows::Range(2, 2).is_empty());
    }
}
