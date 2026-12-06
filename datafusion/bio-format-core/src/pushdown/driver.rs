//! The round driver: tokenize a round, filter it one decode group at a time, decode the
//! projection for the rows that survive.

use super::indexed::ScanRegion;
use super::round::{FieldDecoder, RawRound, Rows, StagedDecoder};
use super::scan_filter::ScanFilter;
use datafusion::arrow::array::{Array, ArrayRef, BooleanArray, RecordBatch, RecordBatchOptions};
use datafusion::arrow::compute::{concat, filter};
use datafusion::arrow::datatypes::{Schema, SchemaRef};
use datafusion::common::{Result, ScalarValue};
use std::collections::VecDeque;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

/// What the scans of one provider did, for tests and reports.
///
/// The counters describe the scan itself, below DataFusion's own filter: a test can
/// assert that a predicate removed rows inside the scan.
#[derive(Debug, Default)]
pub struct ScanCounters {
    /// Records read from the input, after the index and the ownership check and before
    /// any filter.
    pub records: AtomicUsize,
    /// Records the raw prefilter rejected before they were held.
    pub prefiltered: AtomicUsize,
    /// Rows the scan emitted.
    pub rows_out: AtomicUsize,
    /// Rounds processed (zero for a scan that evaluates no filter).
    pub rounds: AtomicUsize,
    /// Largest allocation of a round (raw bytes plus offsets), in bytes.
    pub max_round_bytes: AtomicUsize,
    /// Predicates (conjuncts) the last planned scan evaluates itself.
    pub filters_evaluated: AtomicUsize,
    /// Pushed filters the last planned scan left to the index.
    pub filters_answered: AtomicUsize,
}

impl ScanCounters {
    /// Resets every counter.
    pub fn reset(&self) {
        for counter in [
            &self.records,
            &self.prefiltered,
            &self.rows_out,
            &self.rounds,
            &self.max_round_bytes,
            &self.filters_evaluated,
            &self.filters_answered,
        ] {
            counter.store(0, Ordering::Relaxed);
        }
    }

    /// Records read from the input.
    pub fn records(&self) -> usize {
        self.records.load(Ordering::Relaxed)
    }

    /// Records rejected by the raw prefilter.
    pub fn prefiltered(&self) -> usize {
        self.prefiltered.load(Ordering::Relaxed)
    }

    /// Rows emitted by the scan.
    pub fn rows_out(&self) -> usize {
        self.rows_out.load(Ordering::Relaxed)
    }

    /// Rounds processed.
    pub fn rounds(&self) -> usize {
        self.rounds.load(Ordering::Relaxed)
    }
}

/// The columns one pass over one raw field decodes.
#[derive(Debug)]
struct FieldPlan {
    raw_field: usize,
    /// Slot of the raw field in the round (unused when no round is kept).
    slot: usize,
    columns: Vec<usize>,
}

/// What one filter stage decodes before its predicates run.
#[derive(Debug)]
struct StagePlan {
    fields: Vec<FieldPlan>,
    /// Per table column: needed after this stage (by the projection or a later stage).
    needed_later: Vec<bool>,
}

/// Where an output column comes from.
#[derive(Debug)]
enum OutputSource {
    /// Column `index` of output field decoder `field`.
    Field { field: usize, index: usize },
    /// The array a filter stage built for this table column.
    Stage { column: usize },
}

/// What one scan decodes and filters; shared by its partitions.
pub struct ScanSpec<D: StagedDecoder> {
    decoder: D,
    output_schema: SchemaRef,
    filter: Option<ScanFilter>,
    counters: Arc<ScanCounters>,
    /// The raw fields the scan uses, ascending; a field's position is its round slot.
    needed_fields: Vec<usize>,
    /// `(raw field, bytes)` pairs a record must match to enter the round.
    prefilter: Vec<(usize, Vec<u8>)>,
    /// Whether records go through rounds, where the filter removes rows.
    filters_rows: bool,
    stages: Vec<StagePlan>,
    output_fields: Vec<FieldPlan>,
    output: Vec<OutputSource>,
    /// Number of table columns.
    columns: usize,
}

impl<D: StagedDecoder> std::fmt::Debug for ScanSpec<D> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ScanSpec")
            .field("output_schema", &self.output_schema)
            .field("filter", &self.filter)
            .field("prefilter", &self.prefilter.len())
            .finish()
    }
}

impl<D: StagedDecoder> ScanSpec<D> {
    /// Plans a scan of `projection` (every column when `None`) under `filter`.
    ///
    /// With `raw_prefilter` the equalities [`ScanFilter::raw_equalities`] reports are
    /// checked on raw bytes before a record is held. It only rejects records the filter
    /// rejects as well, so switching it off changes the work done, never the rows.
    pub fn new(
        decoder: D,
        table_schema: &SchemaRef,
        projection: Option<&[usize]>,
        filter: Option<ScanFilter>,
        raw_prefilter: bool,
        counters: Arc<ScanCounters>,
    ) -> Self {
        let column_count = table_schema.fields().len();
        let projection: Vec<usize> = match projection {
            Some(indices) => indices.to_vec(),
            None => (0..column_count).collect(),
        };
        let output_schema = Arc::new(Schema::new_with_metadata(
            projection
                .iter()
                .map(|&column| table_schema.field(column).clone())
                .collect::<Vec<_>>(),
            table_schema.metadata().clone(),
        ));

        // The raw fields the scan uses, in raw-field order: projection plus filter columns.
        let mut needed = vec![false; decoder.raw_field_count()];
        for &column in &projection {
            needed[decoder.raw_field(column)] = true;
        }
        if let Some(filter) = &filter {
            for column in filter.columns() {
                needed[decoder.raw_field(column)] = true;
            }
        }
        let needed_fields: Vec<usize> = (0..needed.len()).filter(|&field| needed[field]).collect();
        let slot = |raw_field: usize| {
            needed_fields
                .iter()
                .position(|&field| field == raw_field)
                .unwrap_or(0)
        };

        // What each stage decodes. A raw field is walked once: the first stage that
        // reads a column of it also decodes every other column of that field the scan
        // still needs (for the projection or a later stage), for the rows selected so
        // far.
        let mut decoded = vec![false; column_count];
        let mut stages = Vec::new();
        let stage_columns: Vec<Vec<usize>> = filter
            .as_ref()
            .map(|filter| {
                filter
                    .stages()
                    .iter()
                    .map(|stage| stage.columns.clone())
                    .collect()
            })
            .unwrap_or_default();
        for (index, columns) in stage_columns.iter().enumerate() {
            let later = || {
                projection
                    .iter()
                    .chain(stage_columns[index + 1..].iter().flatten())
                    .copied()
            };
            let mut fields: Vec<FieldPlan> = Vec::new();
            for &column in columns {
                if decoded[column] {
                    continue;
                }
                decoded[column] = true;
                let raw_field = decoder.raw_field(column);
                match fields.iter_mut().find(|field| field.raw_field == raw_field) {
                    Some(field) => field.columns.push(column),
                    None => fields.push(FieldPlan {
                        raw_field,
                        slot: slot(raw_field),
                        columns: vec![column],
                    }),
                }
            }
            for field in &mut fields {
                for column in later() {
                    if !decoded[column] && decoder.raw_field(column) == field.raw_field {
                        decoded[column] = true;
                        field.columns.push(column);
                    }
                }
            }
            let mut needed_later = vec![false; column_count];
            for column in later() {
                needed_later[column] = true;
            }
            stages.push(StagePlan {
                fields,
                needed_later,
            });
        }

        // Without a filter that removes rows, records are decoded straight into the
        // output and no stage has decoded a column of theirs. The stages then serve
        // only the record the scan cannot emit, which never reaches the output.
        let filters_rows = filter.as_ref().is_some_and(ScanFilter::removes_rows);
        if !filters_rows {
            decoded.fill(false);
        }

        // The rest of the projection, decoded for surviving rows only.
        let mut output_fields: Vec<FieldPlan> = Vec::new();
        let mut output = Vec::with_capacity(projection.len());
        for &column in &projection {
            if decoded[column] {
                output.push(OutputSource::Stage { column });
                continue;
            }
            let raw_field = decoder.raw_field(column);
            let field = match output_fields
                .iter()
                .position(|field| field.raw_field == raw_field)
            {
                Some(field) => field,
                None => {
                    output_fields.push(FieldPlan {
                        raw_field,
                        slot: slot(raw_field),
                        columns: Vec::new(),
                    });
                    output_fields.len() - 1
                }
            };
            let columns = &mut output_fields[field].columns;
            let index = match columns.iter().position(|&other| other == column) {
                Some(index) => index,
                None => {
                    columns.push(column);
                    columns.len() - 1
                }
            };
            output.push(OutputSource::Field { field, index });
        }

        let prefilter = match &filter {
            Some(filter) if raw_prefilter => filter
                .raw_equalities()
                .iter()
                .map(|(column, literal)| (decoder.raw_field(*column), literal.clone()))
                .collect(),
            _ => Vec::new(),
        };

        Self {
            filters_rows,
            decoder,
            output_schema,
            filter,
            counters,
            needed_fields,
            prefilter,
            stages,
            output_fields,
            output,
            columns: column_count,
        }
    }

    /// Schema of the emitted batches: the projection of the table schema.
    pub fn output_schema(&self) -> &SchemaRef {
        &self.output_schema
    }

    /// The format decoder.
    pub fn decoder(&self) -> &D {
        &self.decoder
    }

    /// The predicates the scan evaluates, if any.
    pub fn filter(&self) -> Option<&ScanFilter> {
        self.filter.as_ref()
    }

    /// The counters the scan reports to.
    pub fn counters(&self) -> &Arc<ScanCounters> {
        &self.counters
    }
}

/// A value its column cannot hold, by round row.
struct WideRow {
    row: u32,
    column: usize,
    value: ScalarValue,
}

/// Decodes the records of one partition.
///
/// Feed it records with [`Self::push_line`] (or [`Self::push_region_line`] on an indexed
/// scan). When a push returns `true`, call [`Self::process`] and collect the batches with
/// [`Self::pop_batch`] before feeding more; at the end of the input call [`Self::finish`].
pub struct RoundDriver<D: StagedDecoder> {
    spec: Arc<ScanSpec<D>>,
    batch_size: usize,
    /// Scratch: the raw field ranges of the record being pushed.
    fields: Vec<Range<usize>>,
    round: RawRound,
    /// Per stage and field plan: scratch decoders, finished every round.
    stage_decoders: Vec<Vec<D::Fields>>,
    /// Per output field plan: decoders that persist across rounds.
    output_decoders: Vec<D::Fields>,
    /// Per output column taken from a stage: the arrays gathered for the next batch.
    pieces: Vec<Vec<ArrayRef>>,
    /// Per table column: the array built for filtering, aligned with the selection.
    decoded: Vec<Option<ArrayRef>>,
    /// Values of the current round their columns cannot hold.
    wide: Vec<WideRow>,
    wide_scratch: Vec<(usize, ScalarValue)>,
    pending_rows: usize,
    ready: VecDeque<RecordBatch>,
    // Counted locally and published per round or batch.
    records: usize,
    prefiltered: usize,
}

impl<D: StagedDecoder> RoundDriver<D> {
    /// Creates the driver of one partition. Rounds and output batches hold `batch_size`
    /// rows, the `batch_size` of the session that runs the scan.
    pub fn new(spec: Arc<ScanSpec<D>>, batch_size: usize) -> Self {
        let decoder = &spec.decoder;
        let stage_decoders = spec
            .stages
            .iter()
            .map(|stage| {
                stage
                    .fields
                    .iter()
                    .map(|field| decoder.field_decoder(field.raw_field, &field.columns, true))
                    .collect()
            })
            .collect();
        let output_decoders = spec
            .output_fields
            .iter()
            .map(|field| decoder.field_decoder(field.raw_field, &field.columns, false))
            .collect();
        Self {
            batch_size: batch_size.max(1),
            fields: vec![0..0; decoder.raw_field_count()],
            round: RawRound::new(spec.needed_fields.len()),
            stage_decoders,
            output_decoders,
            pieces: vec![Vec::new(); spec.output.len()],
            decoded: vec![None; spec.columns],
            wide: Vec::new(),
            wide_scratch: Vec::new(),
            pending_rows: 0,
            ready: VecDeque::new(),
            records: 0,
            prefiltered: 0,
            spec,
        }
    }

    /// Takes one record. Returns `true` when the caller should call [`Self::process`]
    /// and collect the ready batches before feeding more.
    #[inline]
    pub fn push_line(&mut self, record: &[u8]) -> Result<bool> {
        if !self.spec.decoder.tokenize(record, &mut self.fields)? {
            return Ok(false);
        }
        self.push_fields(record)
    }

    /// Takes one record an index query returned, if `region` owns it: the record is on
    /// the region's reference sequence and its start, as the file gives it, lies in the
    /// owned range. The check runs on the raw `u64` start, before anything is decoded.
    #[inline]
    pub fn push_region_line(&mut self, record: &[u8], region: &ScanRegion) -> Result<bool> {
        if !self.spec.decoder.tokenize(record, &mut self.fields)? {
            return Ok(false);
        }
        let (chrom, start) = self.spec.decoder.locus(record, &self.fields);
        if chrom != region.chrom.as_bytes() || start.is_some_and(|start| !region.owns(start)) {
            return Ok(false);
        }
        self.push_fields(record)
    }

    #[inline]
    fn push_fields(&mut self, record: &[u8]) -> Result<bool> {
        self.records += 1;
        {
            let spec = &*self.spec;
            if spec.filters_rows {
                // Raw prefilter: a record that differs on a raw-identical equality is
                // certainly rejected and never enters the round.
                for (field, literal) in &spec.prefilter {
                    let range = &self.fields[*field];
                    if &record[range.start..range.end] != literal.as_slice() {
                        self.prefiltered += 1;
                        return Ok(false);
                    }
                }
                spec.decoder
                    .wide_values(record, &self.fields, &mut self.wide_scratch);
                if !self.wide_scratch.is_empty() {
                    let row = self.round.rows() as u32;
                    for (column, value) in self.wide_scratch.drain(..) {
                        self.wide.push(WideRow { row, column, value });
                    }
                }
                self.round.push(record, &self.fields, &spec.needed_fields)?;
                return Ok(self.round.rows() >= self.batch_size);
            }
            // No filter removes rows: the record is emitted, so it must be representable;
            // then decode straight into the output builders.
            spec.decoder
                .wide_values(record, &self.fields, &mut self.wide_scratch);
            if !self.wide_scratch.is_empty() {
                if spec.filter.is_none() {
                    let (column, value) = &self.wide_scratch[0];
                    return Err(spec.decoder.out_of_range(*column, value));
                }
                // The filter removes no row here (`ScanFilter::removes_rows`), but it
                // can show that the query does not return this record. The record goes
                // through a round of its own, which drops it or fails.
                for (column, value) in self.wide_scratch.drain(..) {
                    self.wide.push(WideRow {
                        row: 0,
                        column,
                        value,
                    });
                }
                self.round.push(record, &self.fields, &spec.needed_fields)?;
                return self.process().map(|()| false);
            }
            for (plan, decoder) in spec.output_fields.iter().zip(&mut self.output_decoders) {
                let range = &self.fields[plan.raw_field];
                decoder.append(&record[range.start..range.end])?;
            }
        }
        self.pending_rows += 1;
        if self.pending_rows == self.batch_size {
            self.emit()?;
            return Ok(true);
        }
        Ok(false)
    }

    /// Filters and decodes the current round, then clears it.
    pub fn process(&mut self) -> Result<()> {
        let rows = self.round.rows();
        if rows == 0 {
            self.publish_counts();
            return Ok(());
        }
        let spec = Arc::clone(&self.spec);
        let counters = &spec.counters;
        counters.rounds.fetch_add(1, Ordering::Relaxed);
        counters
            .max_round_bytes
            .fetch_max(self.round.allocated_bytes(), Ordering::Relaxed);

        // Start with every row selected; each stage shrinks the selection. The round is
        // never compacted: later steps visit fewer rows.
        let mut selection: Option<Vec<u32>> = None;
        let mut selected = rows;
        if let Some(scan_filter) = &spec.filter {
            for (index, stage) in scan_filter.stages().iter().enumerate() {
                let visit = match &selection {
                    None => Rows::Range(0, rows),
                    Some(indices) => Rows::Indices(indices),
                };
                // Decode what this stage reads and no earlier stage has decoded, one
                // pass per raw field.
                let plan = &spec.stages[index];
                for (field, decoder) in plan.fields.iter().zip(&mut self.stage_decoders[index]) {
                    decoder.append_rows(&self.round, field.slot, visit)?;
                    for (&column, array) in field.columns.iter().zip(decoder.finish()?) {
                        self.decoded[column] = Some(array);
                    }
                }

                let columns: Vec<ArrayRef> = stage
                    .columns
                    .iter()
                    .map(|&column| self.decoded[column].clone().expect("stage column decoded"))
                    .collect();
                let batch = RecordBatch::try_new(Arc::clone(&stage.schema), columns)?;
                let mut mask = scan_filter.keep(index, &batch)?;
                if !self.wide.is_empty() {
                    mask = self.decide_wide_rows(scan_filter, index, &batch, mask, visit)?;
                }
                let kept = mask.true_count();

                if kept == 0 {
                    selected = 0;
                    break;
                }
                let later = &plan.needed_later;
                if kept == selected {
                    // Nothing rejected: the arrays stay as they are.
                    for (column, decoded) in self.decoded.iter_mut().enumerate() {
                        if !later[column] {
                            *decoded = None;
                        }
                    }
                    continue;
                }
                selection = Some(match &selection {
                    None => mask.values().set_indices_u32().collect(),
                    Some(indices) => mask
                        .values()
                        .set_indices()
                        .map(|position| indices[position])
                        .collect(),
                });
                selected = kept;
                // The one copy left: filter columns still needed are compacted.
                for (column, decoded) in self.decoded.iter_mut().enumerate() {
                    if let Some(array) = decoded.take()
                        && later[column]
                    {
                        *decoded = Some(filter(&array, &mask)?);
                    }
                }
            }
        }

        let result = if selected > 0 {
            self.check_wide_survivors(&spec, selection.as_deref())
                .and_then(|()| self.decode_projection(&spec, selection.as_deref(), selected))
        } else {
            Ok(())
        };
        for decoded in &mut self.decoded {
            *decoded = None;
        }
        self.wide.clear();
        self.round.clear();
        self.publish_counts();
        result
    }

    /// Re-decides the rows of a stage that hold a value their column cannot represent.
    ///
    /// The batch carries NULL for such a value, so the mask says what NULL gives. The
    /// predicates are evaluated again on the real value, over the wide type.
    fn decide_wide_rows(
        &self,
        scan_filter: &ScanFilter,
        stage: usize,
        batch: &RecordBatch,
        mask: BooleanArray,
        visit: Rows<'_>,
    ) -> Result<BooleanArray> {
        let columns = &scan_filter.stages()[stage].columns;
        let mut values: Option<Vec<bool>> = None;
        let mut decided: Vec<u32> = Vec::new();
        for wide in &self.wide {
            if !columns.contains(&wide.column) || decided.contains(&wide.row) {
                continue;
            }
            decided.push(wide.row);
            // The row may have been rejected by an earlier stage.
            let position = match visit {
                Rows::Range(start, end) => {
                    let row = wide.row as usize;
                    (start..end).contains(&row).then(|| row - start)
                }
                Rows::Indices(indices) => indices.binary_search(&wide.row).ok(),
            };
            let Some(position) = position else {
                continue;
            };
            let overrides: Vec<(usize, ScalarValue)> = self
                .wide
                .iter()
                .filter(|other| other.row == wide.row && columns.contains(&other.column))
                .map(|other| (other.column, other.value.clone()))
                .collect();
            let keep = scan_filter.keep_wide(stage, batch, position, &overrides)?;
            values.get_or_insert_with(|| mask.values().iter().collect())[position] = keep;
        }
        Ok(match values {
            Some(values) => BooleanArray::from(values),
            None => mask,
        })
    }

    /// Fails when a surviving row holds a value its column cannot represent: the table
    /// cannot return that record, whichever columns the query selects.
    fn check_wide_survivors(&self, spec: &ScanSpec<D>, selection: Option<&[u32]>) -> Result<()> {
        for wide in &self.wide {
            let survives = selection.is_none_or(|rows| rows.binary_search(&wide.row).is_ok());
            if survives {
                return Err(spec.decoder.out_of_range(wide.column, &wide.value));
            }
        }
        Ok(())
    }

    /// Decodes the projection for the selected rows into the output builders, emitting a
    /// batch whenever `batch_size` rows are gathered.
    fn decode_projection(
        &mut self,
        spec: &ScanSpec<D>,
        selection: Option<&[u32]>,
        selected: usize,
    ) -> Result<()> {
        let mut offset = 0usize;
        while offset < selected {
            let take = (self.batch_size - self.pending_rows).min(selected - offset);
            let rows = match selection {
                None => Rows::Range(offset, offset + take),
                Some(indices) => Rows::Indices(&indices[offset..offset + take]),
            };
            for (plan, decoder) in spec.output_fields.iter().zip(&mut self.output_decoders) {
                decoder.append_rows(&self.round, plan.slot, rows)?;
            }
            for (position, source) in spec.output.iter().enumerate() {
                if let OutputSource::Stage { column } = source {
                    // Decoded once: the array built for the filter is reused.
                    let array = self.decoded[*column]
                        .as_ref()
                        .expect("stage column kept for the projection");
                    self.pieces[position].push(if offset == 0 && take == array.len() {
                        Arc::clone(array)
                    } else {
                        array.slice(offset, take)
                    });
                }
            }
            self.pending_rows += take;
            offset += take;
            if self.pending_rows == self.batch_size {
                self.emit()?;
            }
        }
        Ok(())
    }

    /// Builds a batch from the pending rows.
    fn emit(&mut self) -> Result<()> {
        let rows = self.pending_rows;
        if rows == 0 {
            return Ok(());
        }
        let spec = &*self.spec;
        let mut field_arrays = Vec::with_capacity(self.output_decoders.len());
        for decoder in &mut self.output_decoders {
            field_arrays.push(decoder.finish()?);
        }
        let mut columns: Vec<ArrayRef> = Vec::with_capacity(spec.output.len());
        for (position, source) in spec.output.iter().enumerate() {
            columns.push(match source {
                OutputSource::Field { field, index } => Arc::clone(&field_arrays[*field][*index]),
                OutputSource::Stage { .. } => {
                    let pieces = std::mem::take(&mut self.pieces[position]);
                    if pieces.len() == 1 {
                        pieces.into_iter().next().expect("one piece")
                    } else {
                        let pieces: Vec<&dyn Array> =
                            pieces.iter().map(|piece| piece.as_ref()).collect();
                        concat(&pieces)?
                    }
                }
            });
        }
        let schema = Arc::clone(&spec.output_schema);
        let batch = if columns.is_empty() {
            RecordBatch::try_new_with_options(
                schema,
                columns,
                &RecordBatchOptions::new().with_row_count(Some(rows)),
            )?
        } else {
            RecordBatch::try_new(schema, columns)?
        };
        spec.counters.rows_out.fetch_add(rows, Ordering::Relaxed);
        self.pending_rows = 0;
        self.ready.push_back(batch);
        self.publish_counts();
        Ok(())
    }

    fn publish_counts(&mut self) {
        let counters = &self.spec.counters;
        if self.records > 0 {
            counters.records.fetch_add(self.records, Ordering::Relaxed);
            self.records = 0;
        }
        if self.prefiltered > 0 {
            counters
                .prefiltered
                .fetch_add(self.prefiltered, Ordering::Relaxed);
            self.prefiltered = 0;
        }
    }

    /// Processes the last round and emits the rows still pending.
    pub fn finish(&mut self) -> Result<()> {
        self.process()?;
        self.emit()?;
        self.publish_counts();
        Ok(())
    }

    /// The next finished batch, if any.
    pub fn pop_batch(&mut self) -> Option<RecordBatch> {
        self.ready.pop_front()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{StringBuilder, UInt32Builder};
    use datafusion::arrow::datatypes::{DataType, Field};
    use datafusion::arrow::util::pretty::pretty_format_batches;
    use datafusion::common::DataFusionError;
    use datafusion::logical_expr::{Expr, col, lit};
    use datafusion::prelude::SessionContext;

    /// Records are `name,pos,tag`: `name` is raw-identical, `pos` a `UInt32` that the
    /// file may overflow, `tag` a second decode group where `-` is NULL.
    struct CsvDecoder;

    enum CsvFields {
        Text(StringBuilder, bool),
        Pos(UInt32Builder, bool),
    }

    impl FieldDecoder for CsvFields {
        fn append(&mut self, raw: &[u8]) -> Result<()> {
            match self {
                Self::Text(builder, dash_is_null) => {
                    let text = std::str::from_utf8(raw).unwrap();
                    builder.append_option((!*dash_is_null || text != "-").then_some(text));
                }
                Self::Pos(builder, lenient) => {
                    let value: u64 = std::str::from_utf8(raw).unwrap().parse().unwrap();
                    match u32::try_from(value) {
                        Ok(value) => builder.append_value(value),
                        Err(_) if *lenient => builder.append_null(),
                        Err(_) => return Err(DataFusionError::Execution("strict".into())),
                    }
                }
            }
            Ok(())
        }
        fn finish(&mut self) -> Result<Vec<ArrayRef>> {
            Ok(vec![match self {
                Self::Text(builder, _) => Arc::new(builder.finish()),
                Self::Pos(builder, _) => Arc::new(builder.finish()),
            }])
        }
    }

    impl StagedDecoder for CsvDecoder {
        type Fields = CsvFields;
        fn raw_field_count(&self) -> usize {
            3
        }
        fn raw_field(&self, column: usize) -> usize {
            column
        }
        fn group(&self, column: usize) -> u8 {
            u8::from(column == 2)
        }
        fn raw_identical(&self, column: usize) -> bool {
            column == 0
        }
        fn wide_type(&self, column: usize) -> Option<DataType> {
            (column == 1).then_some(DataType::UInt64)
        }
        fn wide_values(
            &self,
            record: &[u8],
            fields: &[Range<usize>],
            wide: &mut Vec<(usize, ScalarValue)>,
        ) {
            let value: u64 = std::str::from_utf8(&record[fields[1].clone()])
                .unwrap()
                .parse()
                .unwrap();
            if value > u64::from(u32::MAX) {
                wide.push((1, ScalarValue::UInt64(Some(value))));
            }
        }
        fn tokenize(&self, record: &[u8], fields: &mut [Range<usize>]) -> Result<bool> {
            if record.is_empty() {
                return Ok(false);
            }
            let mut start = 0;
            for (field, part) in fields.iter_mut().zip(record.split(|&byte| byte == b',')) {
                *field = start..start + part.len();
                start += part.len() + 1;
            }
            Ok(true)
        }
        fn field_decoder(&self, raw_field: usize, _columns: &[usize], lenient: bool) -> CsvFields {
            match raw_field {
                1 => CsvFields::Pos(UInt32Builder::new(), lenient),
                field => CsvFields::Text(StringBuilder::new(), field == 2),
            }
        }
    }

    fn schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("name", DataType::Utf8, false),
            Field::new("pos", DataType::UInt32, false),
            Field::new("tag", DataType::Utf8, true),
        ]))
    }

    fn lines() -> Vec<String> {
        (0..100u32)
            .map(|row| {
                let name = ["a", "b", "c"][row as usize % 3];
                let tag = if row % 5 == 0 {
                    "-".to_string()
                } else {
                    format!("t{}", row % 4)
                };
                format!("{name},{row},{tag}")
            })
            .collect()
    }

    /// Runs a scan over `lines` and returns the rendered rows and the counters.
    fn scan(
        lines: &[String],
        projection: Option<&[usize]>,
        filters: &[Expr],
        raw_prefilter: bool,
        batch_size: usize,
    ) -> Result<(String, usize, Arc<ScanCounters>)> {
        let ctx = SessionContext::new();
        let filter = ScanFilter::try_new(&ctx.state(), filters, &schema(), &[], &CsvDecoder)?;
        let counters = Arc::new(ScanCounters::default());
        let spec = Arc::new(ScanSpec::new(
            CsvDecoder,
            &schema(),
            projection,
            filter,
            raw_prefilter,
            Arc::clone(&counters),
        ));
        let mut driver = RoundDriver::new(spec, batch_size);
        let mut batches = Vec::new();
        for line in lines {
            if driver.push_line(line.as_bytes())? {
                driver.process()?;
                batches.extend(std::iter::from_fn(|| driver.pop_batch()));
            }
        }
        driver.finish()?;
        batches.extend(std::iter::from_fn(|| driver.pop_batch()));
        for batch in &batches[..batches.len().saturating_sub(1)] {
            assert_eq!(
                batch.num_rows(),
                batch_size,
                "only the last batch may be short"
            );
        }
        let rows = batches.iter().map(|batch| batch.num_rows()).sum();
        Ok((pretty_format_batches(&batches)?.to_string(), rows, counters))
    }

    #[test]
    fn a_scan_without_filter_decodes_directly() {
        let (_, rows, counters) = scan(&lines(), None, &[], true, 16).unwrap();
        assert_eq!(rows, 100);
        assert_eq!(counters.rounds(), 0, "no filter, no round");
        assert_eq!((counters.records(), counters.rows_out()), (100, 100));
        // An empty projection still counts rows.
        let (_, rows, _) = scan(&lines(), Some(&[]), &[], true, 16).unwrap();
        assert_eq!(rows, 100);
    }

    #[test]
    fn staged_filtering_matches_filtering_the_whole_table() {
        let all = lines();
        let filters = [
            vec![col("name").eq(lit("b"))],
            vec![col("pos").gt(lit(40u32)), col("tag").eq(lit("t1"))],
            vec![col("tag").is_null()],
            vec![col("name").not_eq(lit("a")).and(col("tag").is_not_null())],
            vec![col("name").eq(lit("b")).or(col("tag").eq(lit("t2")))],
            vec![col("pos").lt(lit(0u32))],
            vec![col("pos").gt_eq(lit(0u32))],
        ];
        for filters in &filters {
            let predicate = filters.iter().cloned().reduce(Expr::and).unwrap();
            for projection in [None, Some(&[2usize, 0][..]), Some(&[1][..]), Some(&[][..])] {
                // The control: every row decoded, filtered once at the end.
                let kept: Vec<String> = all
                    .iter()
                    .filter(|line| {
                        scan(std::slice::from_ref(*line), None, filters, false, 1)
                            .unwrap()
                            .1
                            == 1
                    })
                    .cloned()
                    .collect();
                let (expected, expected_rows, _) = scan(&kept, projection, &[], false, 7).unwrap();
                for (prefilter, batch_size) in [(true, 7), (false, 7), (true, 1), (true, 1000)] {
                    let (actual, rows, counters) =
                        scan(&all, projection, filters, prefilter, batch_size).unwrap();
                    assert_eq!(rows, expected_rows, "{predicate}");
                    if batch_size == 7 {
                        assert_eq!(actual, expected, "{predicate} {projection:?}");
                    }
                    assert_eq!(counters.rows_out(), rows);
                    assert_eq!(counters.records(), 100);
                    assert!(counters.rounds() > 0);
                }
            }
        }
    }

    #[test]
    fn the_raw_prefilter_only_saves_work() {
        let filters = [col("name").eq(lit("b")), col("pos").gt(lit(10u32))];
        let (on, rows_on, counters_on) = scan(&lines(), None, &filters, true, 8).unwrap();
        let (off, rows_off, counters_off) = scan(&lines(), None, &filters, false, 8).unwrap();
        assert_eq!((on, rows_on), (off, rows_off));
        assert_eq!(counters_on.prefiltered(), 67);
        assert_eq!(counters_off.prefiltered(), 0);
        assert!(counters_on.rounds() < counters_off.rounds());
    }

    #[test]
    fn a_value_the_column_cannot_hold_fails_only_if_its_record_survives() {
        let mut all = lines();
        all.insert(50, "b,5000000000,big".to_string());
        let error = |filters: &[Expr], projection: Option<&[usize]>| {
            scan(&all, projection, filters, true, 16).map(|(_, rows, _)| rows)
        };
        // Emitted, with and without a filter, whichever columns are selected.
        assert!(error(&[], None).is_err());
        assert!(error(&[], Some(&[0])).is_err());
        assert!(error(&[col("name").eq(lit("b"))], Some(&[0])).is_err());
        assert!(error(&[col("pos").gt(lit(90u32))], Some(&[0])).is_err());
        assert!(error(&[col("tag").eq(lit("big"))], None).is_err());
        // Rejected by a predicate on another column, or on the real value.
        assert_eq!(error(&[col("name").eq(lit("a"))], None).unwrap(), 34);
        assert_eq!(error(&[col("pos").lt(lit(10u32))], None).unwrap(), 10);
        assert_eq!(
            error(&[col("pos").not_eq(lit(5_000_000_000u64))], None).unwrap(),
            100
        );
        assert_eq!(error(&[col("tag").eq(lit("t1"))], Some(&[1])).unwrap(), 20);
        let message = error(&[], None).unwrap_err().to_string();
        assert!(
            message.contains("5000000000") && message.contains("out of range"),
            "{message}"
        );
    }
}
