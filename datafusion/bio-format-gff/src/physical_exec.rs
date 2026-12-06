use crate::filter_utils::{evaluate_filters_against_record, start_in_output_coordinates};
use crate::storage::{GffLocalReader, GffRecordTrait, GffRemoteReader, IndexedGffReader};
use async_stream::__private::AsyncStream;
use async_stream::try_stream;
use datafusion::arrow::array::{
    Array, Float32Builder, NullArray, RecordBatch, StringArray, UInt32Array, UInt32Builder,
};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Fields, SchemaRef};
use datafusion::common::DataFusionError;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::Expr;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties};
use datafusion_bio_format_core::{
    genomic_filter::GenomicRegion,
    object_storage::{ObjectStorageOptions, StorageType, get_storage_type},
    partition_balancer::PartitionAssignment,
    table_utils::{Attribute, OptionalField, builders_to_arrays},
};
use futures_util::{StreamExt, TryStreamExt};
use log::{debug, info};
use noodles_gff::feature::RecordBuf;
use noodles_gff::feature::record::{Phase, Strand};
use noodles_gff::feature::record_buf::attributes::field::Value;

use std::collections::HashMap;
use std::fmt::{Debug, Formatter};
use std::sync::Arc;

#[allow(dead_code)]
pub struct GffExec {
    pub(crate) file_path: String,
    pub(crate) attr_fields: Option<Vec<String>>,
    pub(crate) schema: SchemaRef,
    pub(crate) projection: Option<Vec<usize>>,
    pub(crate) filters: Vec<Expr>,
    pub(crate) cache: Arc<PlanProperties>,
    pub(crate) limit: Option<usize>,
    pub(crate) object_storage_options: Option<ObjectStorageOptions>,
    /// If true, output 0-based half-open coordinates; if false, 1-based closed coordinates
    pub(crate) coordinate_system_zero_based: bool,
    /// Partition assignments for index-based queries (None = full scan)
    pub(crate) partition_assignments: Option<Vec<PartitionAssignment>>,
    /// Path to the TBI/CSI index file
    pub(crate) index_path: Option<String>,
    /// Residual filters to apply after index-based region queries
    pub(crate) residual_filters: Vec<Expr>,
}

impl Debug for GffExec {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GffExec")
            .field("projection", &self.projection)
            .finish()
    }
}

impl DisplayAs for GffExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut Formatter) -> std::fmt::Result {
        let proj_str = match &self.projection {
            Some(_) => {
                let col_names: Vec<&str> = self
                    .schema
                    .fields()
                    .iter()
                    .map(|f| f.name().as_str())
                    .collect();
                col_names.join(", ")
            }
            None => "*".to_string(),
        };
        write!(f, "GffExec: projection=[{proj_str}]")
    }
}

impl ExecutionPlan for GffExec {
    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> datafusion::common::Result<TreeNodeRecursion>,
    ) -> datafusion::common::Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn name(&self) -> &str {
        "GffExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.cache
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }

    fn with_new_children(
        self: Arc<Self>,
        _children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
        Ok(self)
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> datafusion::common::Result<SendableRecordBatchStream> {
        let proj_cols = match &self.projection {
            Some(_) => self
                .schema
                .fields()
                .iter()
                .map(|f| f.name().as_str())
                .collect::<Vec<_>>()
                .join(", "),
            None => "*".to_string(),
        };
        info!(
            "{}: executing partition={} with projection=[{}]",
            self.name(),
            partition,
            proj_cols
        );
        let batch_size = context.session_config().batch_size();
        let schema = self.schema.clone();

        // Use indexed reading when partition assignments and index are available
        if let (Some(assignments), Some(index_path)) =
            (&self.partition_assignments, &self.index_path)
            && partition < assignments.len()
        {
            let regions = assignments[partition].regions.clone();
            let file_path = self.file_path.clone();
            let index_path = index_path.clone();
            let projection = self.projection.clone();
            let coord_zero_based = self.coordinate_system_zero_based;
            let attr_fields = self.attr_fields.clone();
            let residual_filters = self.residual_filters.clone();

            let fut = get_indexed_gff_stream(
                file_path,
                index_path,
                regions,
                schema.clone(),
                batch_size,
                projection,
                coord_zero_based,
                attr_fields,
                residual_filters,
            );
            let stream = futures::stream::once(fut).try_flatten();
            return Ok(Box::pin(RecordBatchStreamAdapter::new(schema, stream)));
        }

        // Fallback: full scan (original path)
        let fut = get_stream(
            self.file_path.clone(),
            self.attr_fields.clone(),
            schema.clone(),
            batch_size,
            self.projection.clone(),
            self.filters.clone(),
            self.object_storage_options.clone(),
            self.coordinate_system_zero_based,
        );
        let stream = futures::stream::once(fut).try_flatten();
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, stream)))
    }
}

fn set_attribute_builders(
    batch_size: usize,
    attr_fields: &[String],
    attribute_builders: &mut (Vec<String>, Vec<DataType>, Vec<OptionalField>),
) {
    for attr_name in attr_fields {
        if attr_name == "attributes" {
            // Sentinel: a nested List<Struct> builder (matches the Mode 1 builder).
            let dt = DataType::List(FieldRef::new(Field::new(
                "attribute",
                DataType::Struct(Fields::from(vec![
                    Field::new("tag", DataType::Utf8, false),
                    Field::new("value", DataType::Utf8, true),
                ])),
                true,
            )));
            let field = OptionalField::new(&dt, batch_size).unwrap();
            attribute_builders.0.push(attr_name.clone());
            attribute_builders.1.push(dt);
            attribute_builders.2.push(field);
        } else {
            let field = OptionalField::new(&DataType::Utf8, batch_size).unwrap();
            attribute_builders.0.push(attr_name.clone());
            attribute_builders.1.push(DataType::Utf8);
            attribute_builders.2.push(field);
        }
    }
}

/// Parse GFF3 attributes string directly into Attribute structs - SIMPLE & ORDERED
fn parse_gff_attributes_to_vec(attributes_str: &str) -> Vec<Attribute> {
    // Early return for empty/null attributes - most common case
    if attributes_str.is_empty() || attributes_str == "." {
        return Vec::new();
    }

    // Pre-allocate Vec with estimated capacity to reduce allocations
    let estimated_pairs = attributes_str.matches(';').count() + 1;
    let mut attributes = Vec::with_capacity(estimated_pairs);

    // Split by semicolon and parse key=value pairs - maintain original order
    for pair in attributes_str.split(';') {
        if pair.is_empty() {
            continue;
        }

        // Find '=' position - most critical operation
        if let Some(eq_pos) = pair.find('=') {
            let key = &pair[..eq_pos];
            let value = &pair[eq_pos + 1..];

            // Create Attribute struct directly - preserves order
            attributes.push(Attribute {
                tag: key.to_string(),
                value: Some(crate::storage::decode_attribute_value(value)),
            });
        }
    }

    attributes
}

/// Load attributes for specific attribute columns (unnested)
fn load_attributes_unnest_from_string(
    attributes_str: &str,
    attribute_builders: &mut (Vec<String>, Vec<DataType>, Vec<OptionalField>),
    projection: Option<Vec<usize>>,
) -> Result<(), datafusion::arrow::error::ArrowError> {
    // Wanted flattened keys (O(1) lookup). The "attributes" sentinel is the raw
    // nested column and is handled separately, so it is excluded here.
    let wanted: std::collections::HashSet<&str> = attribute_builders
        .0
        .iter()
        .map(|s| s.as_str())
        .filter(|s| *s != "attributes")
        .collect();

    let projected_attribute_indices: Option<Vec<usize>> =
        projection.map(|p| p.into_iter().filter(|i| *i >= 8).map(|i| i - 8).collect());

    // Only do the full (decode-everything) parse when the nested "attributes"
    // column is both requested AND actually projected by this query — otherwise
    // a query like `SELECT "ID"` would pay for parsing every attribute even
    // though the nested column is never emitted. The sentinel appears at most
    // once in attr_fields, so `position` is sufficient.
    let sentinel_index = attribute_builders.0.iter().position(|n| n == "attributes");
    let sentinel_projected = sentinel_index.is_some_and(|si| {
        projected_attribute_indices
            .as_ref()
            .is_none_or(|idx| idx.contains(&si))
    });

    // When the sentinel column will be emitted we must parse every attribute
    // anyway (for the nested column), so parse once and reuse that for both the
    // flattened map and the nested slot. Otherwise decode only the wanted keys.
    let mut attributes_map: HashMap<String, String> = HashMap::new();
    let mut sentinel_attrs: Option<Vec<Attribute>> = None;
    if sentinel_projected {
        let parsed = parse_gff_attributes_to_vec(attributes_str);
        for attr in &parsed {
            if wanted.contains(attr.tag.as_str())
                && let Some(v) = &attr.value
            {
                // Last-wins on duplicate keys, matching the non-sentinel GFF path.
                attributes_map.insert(attr.tag.clone(), v.clone());
            }
        }
        sentinel_attrs = Some(parsed);
    } else if !attributes_str.is_empty() && attributes_str != "." {
        for pair in attributes_str.split(';') {
            if pair.is_empty() {
                continue;
            }
            if let Some(eq_pos) = pair.find('=') {
                let key = &pair[..eq_pos];
                if wanted.contains(key) {
                    let value = &pair[eq_pos + 1..];
                    let decoded_value = crate::storage::decode_attribute_value(value);
                    attributes_map.insert(key.to_string(), decoded_value);
                }
            }
        }
    }

    for i in 0..attribute_builders.2.len() {
        if let Some(indices) = &projected_attribute_indices
            && !indices.contains(&i)
        {
            attribute_builders.2[i].append_null()?;
            continue;
        }

        if attribute_builders.0[i] == "attributes" {
            // Sentinel slot: append the already-parsed nested attributes struct.
            // `take()` is correct because the sentinel appears at most once; a
            // (malformed) second occurrence would get an empty list.
            let attributes = sentinel_attrs.take().unwrap_or_default();
            attribute_builders.2[i].append_array_struct(attributes)?;
            continue;
        }

        if let Some(value) = attributes_map.get(&attribute_builders.0[i]) {
            attribute_builders.2[i].append_string(value)?;
        } else {
            attribute_builders.2[i].append_null()?;
        }
    }
    Ok(())
}

/// Load attributes directly from parsed Attribute structs - preserves original order
fn load_attributes_from_vec(
    attributes: Vec<Attribute>,
    builder: &mut [OptionalField],
) -> Result<(), datafusion::arrow::error::ArrowError> {
    builder[0].append_array_struct(attributes)?;
    Ok(())
}

#[allow(dead_code)] // TODO: Implement for fast/SIMD parsers
fn load_attributes_unnest(
    record: &RecordBuf,
    attribute_builders: &mut (Vec<String>, Vec<DataType>, Vec<OptionalField>),
    projection: Option<Vec<usize>>,
) -> Result<(), datafusion::arrow::error::ArrowError> {
    let projected_attribute_indices: Option<Vec<usize>> =
        projection.map(|p| p.into_iter().filter(|i| *i >= 8).map(|i| i - 8).collect());

    // OPTIMIZATION: Get attributes once outside the loop
    let attributes = record.attributes();

    for i in 0..attribute_builders.2.len() {
        if let Some(indices) = &projected_attribute_indices
            && !indices.contains(&i)
        {
            attribute_builders.2[i].append_null()?;
            continue;
        }

        let name = &attribute_builders.0[i];
        let builder = &mut attribute_builders.2[i];
        let value = attributes.get(name.as_ref());

        match value {
            Some(v) => {
                // OPTIMIZATION: Avoid unnecessary string allocations
                match v {
                    Value::String(s) => {
                        // Convert BString to String, then take reference
                        let s_str = s.to_string();
                        builder.append_string(&s_str)?;
                    }
                    Value::Array(a) => {
                        // OPTIMIZATION: Use String::with_capacity and write directly
                        if a.is_empty() {
                            builder.append_string("")?;
                        } else {
                            // Estimate capacity: average 10 chars per item + separators
                            let capacity = a.len() * 10 + (a.len() - 1);
                            let mut result = String::with_capacity(capacity);

                            for (idx, val) in a.iter().enumerate() {
                                if idx > 0 {
                                    result.push(',');
                                }
                                // Convert BString to str
                                result.push_str(&val.to_string());
                            }
                            builder.append_string(&result)?;
                        }
                    }
                }
            }
            None => builder.append_null()?,
        }
    }
    Ok(())
}

#[allow(dead_code)] // TODO: Implement for fast/SIMD parsers
fn load_attributes(
    record: &RecordBuf,
    builder: &mut [OptionalField],
) -> Result<(), datafusion::arrow::error::ArrowError> {
    let attributes = record.attributes();

    // OPTIMIZATION: Pre-allocate Vec with estimated capacity
    let estimated_capacity = attributes.as_ref().len();
    let mut vec_attributes: Vec<Attribute> = Vec::with_capacity(estimated_capacity);

    for (tag, value) in attributes.as_ref().iter() {
        debug!("Loading attribute: {tag} with value: {value:?}");
        match value {
            Value::String(v) => vec_attributes.push(Attribute {
                tag: tag.to_string(),       // Still need owned string for Attribute struct
                value: Some(v.to_string()), // Still need owned string for Attribute struct
            }),
            Value::Array(v) => {
                // OPTIMIZATION: Build string more efficiently
                if v.is_empty() {
                    vec_attributes.push(Attribute {
                        tag: tag.to_string(),
                        value: Some(String::new()),
                    });
                } else {
                    // Estimate capacity for joined string
                    let capacity = v.len() * 10 + (v.len() - 1) * 2; // 2 chars for ", "
                    let mut result = String::with_capacity(capacity);

                    for (idx, val) in v.iter().enumerate() {
                        if idx > 0 {
                            result.push_str(", ");
                        }
                        // Convert BString to str
                        result.push_str(&val.to_string());
                    }

                    vec_attributes.push(Attribute {
                        tag: tag.to_string(),
                        value: Some(result),
                    });
                }
            }
        }
    }
    builder[0].append_array_struct(vec_attributes)?;
    Ok(())
}

// OPTIMIZATION: Use static string constants to avoid repeated allocations
static STRAND_FORWARD: &str = "+";
static STRAND_REVERSE: &str = "-";
static STRAND_UNKNOWN: &str = "?";
static STRAND_NONE: &str = ".";

fn standardize_strand(strand: Strand) -> &'static str {
    match strand {
        Strand::Forward => STRAND_FORWARD,
        Strand::Reverse => STRAND_REVERSE,
        Strand::Unknown => STRAND_UNKNOWN,
        Strand::None => STRAND_NONE,
    }
}

fn standardize_phase(phase: Option<Phase>) -> Option<u32> {
    phase.map(|p| match p {
        Phase::Zero => 0,
        Phase::One => 1,
        Phase::Two => 2,
    })
}

/// Temporary wrapper for remote GFF records to implement GffRecordTrait
/// This allows us to use the same filter evaluation logic for both local and remote records
#[derive(Debug)]
struct RemoteGffRecordWrapper {
    chrom: String,
    start: u32,
    end: u32,
    ty: String,
    source: String,
    score: Option<f32>,
    strand: String,
    phase: Option<u8>,
    attributes: String,
}

impl GffRecordTrait for RemoteGffRecordWrapper {
    fn reference_sequence_name(&self) -> String {
        self.chrom.clone()
    }

    fn start(&self) -> u32 {
        self.start
    }

    fn end(&self) -> u32 {
        self.end
    }

    fn ty(&self) -> String {
        self.ty.clone()
    }

    fn source(&self) -> String {
        self.source.clone()
    }

    fn score(&self) -> Option<f32> {
        self.score
    }

    fn strand(&self) -> String {
        self.strand.clone()
    }

    fn phase(&self) -> Option<u8> {
        self.phase
    }

    fn attributes_string(&self) -> String {
        self.attributes.clone()
    }
}

#[allow(clippy::too_many_arguments)]
async fn get_remote_gff_stream(
    file_path: String,
    attr_fields: Option<Vec<String>>,
    schema: SchemaRef,
    batch_size: usize,
    projection: Option<Vec<usize>>,
    filters: Vec<Expr>,
    object_storage_options: Option<ObjectStorageOptions>,
    coordinate_system_zero_based: bool,
) -> datafusion::error::Result<
    AsyncStream<datafusion::error::Result<RecordBatch>, impl Future<Output = ()> + Sized>,
> {
    let reader = GffRemoteReader::new(file_path.clone(), object_storage_options.unwrap()).await?;

    // Determine which core GFF fields we need to parse based on projection
    let needs_chrom = projection.as_ref().is_none_or(|proj| proj.contains(&0));
    let needs_start = projection.as_ref().is_none_or(|proj| proj.contains(&1));
    let needs_end = projection.as_ref().is_none_or(|proj| proj.contains(&2));
    let needs_type = projection.as_ref().is_none_or(|proj| proj.contains(&3));
    let needs_source = projection.as_ref().is_none_or(|proj| proj.contains(&4));
    let needs_score = projection.as_ref().is_none_or(|proj| proj.contains(&5));
    let needs_strand = projection.as_ref().is_none_or(|proj| proj.contains(&6));
    let needs_phase = projection.as_ref().is_none_or(|proj| proj.contains(&7));

    debug!(
        "GFF remote projection {projection:?}: needs_chrom={needs_chrom}, needs_end={needs_end}, needs_type={needs_type}, needs_source={needs_source}"
    );

    //unnest builder
    let mut attribute_builders: (Vec<String>, Vec<DataType>, Vec<OptionalField>) = (
        Vec::<String>::new(),
        Vec::<DataType>::new(),
        Vec::<OptionalField>::new(),
    );

    let unnest_enable = match &attr_fields {
        Some(attrs) => {
            set_attribute_builders(batch_size, attrs, &mut attribute_builders);
            true
        }
        None => false,
    };

    //nested builder - always create but only use when needed
    let mut builder = vec![OptionalField::new(
        &DataType::List(FieldRef::new(Field::new(
            "attribute",
            DataType::Struct(Fields::from(vec![
                Field::new("tag", DataType::Utf8, false),
                Field::new("value", DataType::Utf8, true),
            ])),
            true,
        ))),
        batch_size,
    )?];

    let stream = try_stream! {
        // Create vectors for accumulating record data only for needed fields.
        let mut chroms: Vec<String> = if needs_chrom { Vec::<String>::with_capacity(batch_size) } else { Vec::<String>::new() };
        let mut poss: Vec<u32> = if needs_start { Vec::<u32>::with_capacity(batch_size) } else { Vec::<u32>::new() };
        let mut pose: Vec<u32> = if needs_end { Vec::<u32>::with_capacity(batch_size) } else { Vec::<u32>::new() };
        let mut ty: Vec<String> = if needs_type { Vec::<String>::with_capacity(batch_size) } else { Vec::<String>::new() };
        let mut source: Vec<String> = if needs_source { Vec::<String>::with_capacity(batch_size) } else { Vec::<String>::new() };
        let mut scores: Vec<Option<f32>> = if needs_score { Vec::<Option<f32>>::with_capacity(batch_size) } else { Vec::<Option<f32>>::new() };
        let mut strand: Vec<String> = if needs_strand { Vec::<String>::with_capacity(batch_size) } else { Vec::<String>::new() };
        let mut phase: Vec<Option<u32>> = if needs_phase { Vec::<Option<u32>>::with_capacity(batch_size) } else { Vec::<Option<u32>>::new() };

        let mut record_num = 0;
        let mut batch_num = 0;

        // Process records one by one.

        let mut records = reader.read_records();
        while let Some(result) = records.next().await {
            let record = result?;  // propagate errors if any

            // Apply filters early - skip this record if it doesn't pass
            // For remote records, we need to create a temporary wrapper that implements GffRecordTrait
            let temp_record = RemoteGffRecordWrapper {
                chrom: record.reference_sequence_name().to_string(),
                start: record.start().get() as u32,
                end: record.end().get() as u32,
                ty: record.ty().to_string(),
                source: record.source().to_string(),
                score: record.score(),
                strand: standardize_strand(record.strand()).to_string(),
                phase: standardize_phase(record.phase()).map(|p| p as u8),
                attributes: String::new(), // Will be populated below if needed
            };

            // TODO: Implement attribute extraction for remote GFF records
            let attributes_str = String::new(); // Placeholder for now

            if !evaluate_filters_against_record(
                &temp_record,
                &filters,
                &attributes_str,
                coordinate_system_zero_based,
            ) {
                continue; // Skip this record, it doesn't pass the filters
            }

            // Only parse and store fields that are needed
            if needs_chrom {
                chroms.push(record.reference_sequence_name().to_string());
            }
            if needs_start {
                poss.push(start_in_output_coordinates(
                    record.start().get() as u32,
                    coordinate_system_zero_based,
                ));
            }
            if needs_end {
                pose.push(record.end().get() as u32);
            }
            if needs_type {
                ty.push(record.ty().to_string());
            }
            if needs_source {
                source.push(record.source().to_string());
            }
            if needs_score {
                scores.push(record.score());
            }
            if needs_strand {
                strand.push(standardize_strand(record.strand()).to_string());
            }
            if needs_phase {
                phase.push(standardize_phase(record.phase()));
            }

            // TODO: Implement attribute loading for UnifiedGffRecord
            // For now, we'll skip attribute processing to get the basic flow working.
            // NOTE: this pre-existing gap means remote GFF scans return null for ALL
            // attribute fields (flattened and the nested "attributes" sentinel alike);
            // the local and indexed paths populate them. See `record.attributes()`
            // (RecordBuf) plus the `load_attributes`/`load_attributes_unnest` helpers
            // for the wiring this still needs.
            if unnest_enable && !attribute_builders.0.is_empty() {
                // For each attribute field, append null for now
                for builder in &mut attribute_builders.2 {
                    builder.append_null()?;
                }
            } else if !unnest_enable {
                // Always append null to maintain schema consistency
                builder[0].append_null()?;
            }

            record_num += 1;
            // Once the batch size is reached, build and yield a record batch.
            if record_num % batch_size == 0 {
                debug!("Record number: {record_num}");
                let attribute_arrays = if unnest_enable {
                    Some(builders_to_arrays(&mut attribute_builders.2))
                } else {
                    Some(builders_to_arrays(&mut builder))
                };
                let batch = build_record_batch_optimized(
                    Arc::clone(&schema.clone()),
                    &chroms,
                    &poss,
                    &pose,
                    &ty,
                    &source,
                    &scores,
                    &strand,
                    &phase,
                    attribute_arrays.as_ref(),
                    projection.clone(),
                    needs_chrom,
                    needs_start,
                    needs_end,
                    needs_type,
                    needs_source,
                    needs_score,
                    needs_strand,
                    needs_phase,
                    batch_size,
                )?;
                batch_num += 1;
                debug!("Batch number: {batch_num}");
                yield batch;
                // Clear vectors for the next batch.
                chroms.clear();
                poss.clear();
                pose.clear();
                ty.clear();
                source.clear();
                scores.clear();
                strand.clear();
                phase.clear();

            }
        }
        // If there are remaining records that don't fill a complete batch,
        // yield them as well.
        let remaining_records = record_num % batch_size;
        if remaining_records != 0 {
            let batch = build_record_batch_optimized(
                Arc::clone(&schema.clone()),
                &chroms,
                &poss,
                &pose,
                &ty,
                &source,
                &scores,
                &strand,
                &phase,
                 Some(&builders_to_arrays(
                        if unnest_enable {
                            &mut attribute_builders.2
                        } else {
                            &mut builder
                        })), projection.clone(),
                needs_chrom,
                needs_start,
                needs_end,
                needs_type,
                needs_source,
                needs_score,
                needs_strand,
                needs_phase,
                remaining_records,
            )?;
            yield batch;
        }
    };
    Ok(stream)
}

#[allow(clippy::too_many_arguments)]
async fn get_local_gff(
    file_path: String,
    attr_fields: Option<Vec<String>>,
    schema: SchemaRef,
    batch_size: usize,
    projection: Option<Vec<usize>>,
    filters: Vec<Expr>,
    object_storage_options: Option<ObjectStorageOptions>,
    coordinate_system_zero_based: bool,
) -> datafusion::error::Result<impl futures::Stream<Item = datafusion::error::Result<RecordBatch>>>
{
    // Determine which core GFF fields we need to parse based on projection
    let needs_chrom = projection.as_ref().is_none_or(|proj| proj.contains(&0));
    let needs_start = projection.as_ref().is_none_or(|proj| proj.contains(&1));
    let needs_end = projection.as_ref().is_none_or(|proj| proj.contains(&2));
    let needs_type = projection.as_ref().is_none_or(|proj| proj.contains(&3));
    let needs_source = projection.as_ref().is_none_or(|proj| proj.contains(&4));
    let needs_score = projection.as_ref().is_none_or(|proj| proj.contains(&5));
    let needs_strand = projection.as_ref().is_none_or(|proj| proj.contains(&6));
    let needs_phase = projection.as_ref().is_none_or(|proj| proj.contains(&7));

    let mut chroms: Vec<String> = if needs_chrom {
        Vec::<String>::with_capacity(batch_size)
    } else {
        Vec::<String>::new()
    };
    let mut poss: Vec<u32> = if needs_start {
        Vec::<u32>::with_capacity(batch_size)
    } else {
        Vec::<u32>::new()
    };
    let mut pose: Vec<u32> = if needs_end {
        Vec::<u32>::with_capacity(batch_size)
    } else {
        Vec::<u32>::new()
    };
    let mut ty: Vec<String> = if needs_type {
        Vec::<String>::with_capacity(batch_size)
    } else {
        Vec::<String>::new()
    };
    let mut source: Vec<String> = if needs_source {
        Vec::<String>::with_capacity(batch_size)
    } else {
        Vec::<String>::new()
    };
    let mut scores: Vec<Option<f32>> = if needs_score {
        Vec::<Option<f32>>::with_capacity(batch_size)
    } else {
        Vec::<Option<f32>>::new()
    };
    let mut strand: Vec<String> = if needs_strand {
        Vec::<String>::with_capacity(batch_size)
    } else {
        Vec::<String>::new()
    };
    let mut phase: Vec<Option<u32>> = if needs_phase {
        Vec::<Option<u32>>::with_capacity(batch_size)
    } else {
        Vec::<Option<u32>>::new()
    };

    // let mut count: usize = 0;
    let mut batch_num = 0;
    let file_path = file_path.clone();
    let reader = GffLocalReader::new(file_path.clone(), object_storage_options.unwrap()).await?;

    // Convert to sync iterator for better performance
    let sync_iter = reader.into_sync_iterator();
    //unnest builder
    let mut attribute_builders: (Vec<String>, Vec<DataType>, Vec<OptionalField>) = (
        Vec::<String>::new(),
        Vec::<DataType>::new(),
        Vec::<OptionalField>::new(),
    );

    let unnest_enable = match &attr_fields {
        Some(attrs) => {
            set_attribute_builders(batch_size, attrs, &mut attribute_builders);
            true
        }
        None => false,
    };

    //nested builder - always create but only use when needed
    let mut builder = vec![OptionalField::new(
        &DataType::List(FieldRef::new(Field::new(
            "attribute",
            DataType::Struct(Fields::from(vec![
                Field::new("tag", DataType::Utf8, false),
                Field::new("value", DataType::Utf8, true),
            ])),
            true,
        ))),
        batch_size,
    )?];
    let mut record_num = 0;

    let stream = try_stream! {

        // Process records synchronously using iterator
        for result in sync_iter {
            let record = result?;  // propagate errors if any

            // Apply filters early - skip this record if it doesn't pass
            let attributes_str = record.attributes_string();
            if !evaluate_filters_against_record(
                &record,
                &filters,
                &attributes_str,
                coordinate_system_zero_based,
            ) {
                continue; // Skip this record, it doesn't pass the filters
            }

            // Only parse and store fields that are needed
            if needs_chrom {
                chroms.push(record.reference_sequence_name());
            }
            if needs_start {
                poss.push(start_in_output_coordinates(
                    record.start(),
                    coordinate_system_zero_based,
                ));
            }
            if needs_end {
                pose.push(record.end());
            }
            if needs_type {
                ty.push(record.ty());
            }
            if needs_source {
                source.push(record.source());
            }
            if needs_score {
                scores.push(record.score());
            }
            if needs_strand {
                strand.push(record.strand());
            }
            if needs_phase {
                phase.push(record.phase().map(|p| p as u32));
            }

            // CONDITIONAL PARSING: Only parse attributes when actually needed
            // Logic:
            // - SELECT * or SELECT attributes -> !unnest_enable (parse all attributes)
            // - SELECT gene_id, transcript_id -> unnest_enable && !attribute_builders.0.is_empty() (parse specific)
            // - SELECT chrom, start, end -> unnest_enable && attribute_builders.0.is_empty() (skip parsing)
            let needs_attributes = if !unnest_enable {
                // Always parse when using nested attributes structure (SELECT * or SELECT attributes)
                true
            } else {
                // Only parse when specific attribute fields are requested
                !attribute_builders.0.is_empty()
            };
            if needs_attributes {
                if unnest_enable && !attribute_builders.0.is_empty() {
                    // Parse only specific attributes needed (optimized for specific columns)
                    load_attributes_unnest_from_string(&attributes_str, &mut attribute_builders, projection.clone())?;
                } else if !unnest_enable {
                    // Parse attributes into nested structure (preserves original order)
                    let attributes = parse_gff_attributes_to_vec(&attributes_str);
                    load_attributes_from_vec(attributes, &mut builder)?;
                }
            } else {
                // OPTIMIZATION: Skip attribute parsing entirely when not needed
                // This saves 3.1M expensive parsing operations!
                if unnest_enable {
                    // Still need to maintain builder consistency - append nulls
                    for builder in &mut attribute_builders.2 {
                        builder.append_null()?;
                    }
                } else {
                    // Append null for nested structure
                    builder[0].append_null()?;
                }
            }

            record_num += 1;
            // Once the batch size is reached, build and yield a record batch.
            if record_num % batch_size == 0 {
                debug!("Record number: {record_num}");
                let batch = build_record_batch_optimized(
                    Arc::clone(&schema.clone()),
                    &chroms,
                    &poss,
                    &pose,
                    &ty,
                    &source,
                    &scores,
                    &strand,
                    &phase,
                   Some(&builders_to_arrays(
                        if unnest_enable {
                            &mut attribute_builders.2
                        } else {
                            &mut builder
                        })), projection.clone(),
                    needs_chrom,
                    needs_start,
                    needs_end,
                    needs_type,
                    needs_source,
                    needs_score,
                    needs_strand,
                    needs_phase,
                    batch_size,
                )?;
                batch_num += 1;
                debug!("Batch number: {batch_num}");
                yield batch;
                // Clear vectors for the next batch.
                chroms.clear();
                poss.clear();
                pose.clear();
                ty.clear();
                source.clear();
                scores.clear();
                strand.clear();
                phase.clear();

            }
        }
        // If there are remaining records that don't fill a complete batch,
        // yield them as well.
        let remaining_records = record_num % batch_size;
        if remaining_records != 0 {
            let batch = build_record_batch_optimized(
                Arc::clone(&schema.clone()),
                &chroms,
                &poss,
                &pose,
                &ty,
                &source,
                &scores,
                &strand,
                &phase,
                 Some(&builders_to_arrays(
                        if unnest_enable {
                            &mut attribute_builders.2
                        } else {
                            &mut builder
                        })), projection.clone(),
                needs_chrom,
                needs_start,
                needs_end,
                needs_type,
                needs_source,
                needs_score,
                needs_strand,
                needs_phase,
                remaining_records,
            )?;
            yield batch;
        }
    };
    Ok(stream)
}

// NOTE: Removed build_record_batch function - replaced with optimized build_record_batch_optimized

#[allow(clippy::too_many_arguments)]
fn build_record_batch_optimized(
    schema: SchemaRef,
    chroms: &[String],
    poss: &[u32],
    pose: &[u32],
    ty: &[String],
    source: &[String],
    score: &[Option<f32>],
    strand: &[String],
    phase: &[Option<u32>],
    attributes: Option<&Vec<Arc<dyn Array>>>,
    projection: Option<Vec<usize>>,
    needs_chrom: bool,
    needs_start: bool,
    needs_end: bool,
    needs_type: bool,
    needs_source: bool,
    needs_score: bool,
    needs_strand: bool,
    needs_phase: bool,
    record_count: usize,
) -> datafusion::error::Result<RecordBatch> {
    // Only create arrays for fields that are actually needed
    let chrom_array = if needs_chrom {
        Arc::new(StringArray::from(chroms.to_vec())) as Arc<dyn Array>
    } else {
        Arc::new(StringArray::from(vec![String::new(); record_count])) as Arc<dyn Array>
    };

    let pos_start_array = if needs_start {
        Arc::new(UInt32Array::from(poss.to_vec())) as Arc<dyn Array>
    } else {
        Arc::new(UInt32Array::from(vec![0u32; record_count])) as Arc<dyn Array>
    };

    let pos_end_array = if needs_end {
        Arc::new(UInt32Array::from(pose.to_vec())) as Arc<dyn Array>
    } else {
        Arc::new(UInt32Array::from(vec![0u32; record_count])) as Arc<dyn Array>
    };

    let ty_array = if needs_type {
        Arc::new(StringArray::from(ty.to_vec())) as Arc<dyn Array>
    } else {
        Arc::new(StringArray::from(vec![String::new(); record_count])) as Arc<dyn Array>
    };

    let source_array = if needs_source {
        Arc::new(StringArray::from(source.to_vec())) as Arc<dyn Array>
    } else {
        Arc::new(StringArray::from(vec![String::new(); record_count])) as Arc<dyn Array>
    };

    let score_array = if needs_score {
        Arc::new({
            let mut builder = Float32Builder::new();
            for s in score {
                builder.append_option(*s);
            }
            builder.finish()
        }) as Arc<dyn Array>
    } else {
        Arc::new({
            let mut builder = Float32Builder::new();
            for _ in 0..record_count {
                builder.append_null();
            }
            builder.finish()
        }) as Arc<dyn Array>
    };

    let strand_array = if needs_strand {
        Arc::new(StringArray::from(strand.to_vec())) as Arc<dyn Array>
    } else {
        Arc::new(StringArray::from(vec![String::new(); record_count])) as Arc<dyn Array>
    };

    let phase_array = if needs_phase {
        Arc::new({
            let mut builder = UInt32Builder::new();
            for s in phase {
                builder.append_option(*s);
            }
            builder.finish()
        }) as Arc<dyn Array>
    } else {
        Arc::new({
            let mut builder = UInt32Builder::new();
            for _ in 0..record_count {
                builder.append_null();
            }
            builder.finish()
        }) as Arc<dyn Array>
    };

    let arrays = match projection {
        None => {
            // Check if schema is empty (for COUNT(*) queries)
            if schema.fields().is_empty() {
                Vec::new()
            } else {
                let mut arrays: Vec<Arc<dyn Array>> = vec![
                    chrom_array,
                    pos_start_array,
                    pos_end_array,
                    ty_array,
                    source_array,
                    score_array,
                    strand_array,
                    phase_array,
                ];
                if let Some(attr_arrays) = attributes {
                    arrays.append(&mut attr_arrays.clone());
                }
                arrays
            }
        }
        Some(proj_ids) => {
            let mut arrays: Vec<Arc<dyn Array>> = Vec::with_capacity(proj_ids.len());
            if proj_ids.is_empty() {
                debug!("Empty projection - will create null array after this match");
                // Arrays will be empty, will be handled after the match block
            } else {
                for i in proj_ids {
                    match i {
                        0 => arrays.push(chrom_array.clone()),
                        1 => arrays.push(pos_start_array.clone()),
                        2 => arrays.push(pos_end_array.clone()),
                        3 => arrays.push(ty_array.clone()),
                        4 => arrays.push(source_array.clone()),
                        5 => arrays.push(score_array.clone()),
                        6 => arrays.push(strand_array.clone()),
                        7 => arrays.push(phase_array.clone()),
                        _ => {
                            if let Some(attr_arrays) = attributes {
                                if i >= 8 && (i - 8) < attr_arrays.len() {
                                    arrays.push(attr_arrays[i - 8].clone());
                                } else {
                                    arrays
                                        .push(Arc::new(NullArray::new(record_count))
                                            as Arc<dyn Array>);
                                }
                            } else {
                                arrays
                                    .push(Arc::new(NullArray::new(record_count)) as Arc<dyn Array>);
                            }
                        }
                    }
                }
            }
            arrays
        }
    };

    if arrays.is_empty() {
        // For COUNT(*) queries, create an empty RecordBatch with the correct row count
        // Arrow allows this via RecordBatch::try_new with an empty schema and empty arrays
        RecordBatch::try_new_with_options(
            schema,
            arrays,
            &datafusion::arrow::record_batch::RecordBatchOptions::new()
                .with_row_count(Some(record_count)),
        )
        .map_err(|e| {
            DataFusionError::Execution(format!(
                "Error creating empty GFF batch for COUNT(*): {e:?}"
            ))
        })
    } else {
        RecordBatch::try_new(schema, arrays).map_err(|e| {
            DataFusionError::Execution(format!("Error creating optimized GFF batch: {e:?}"))
        })
    }
}

#[allow(clippy::too_many_arguments)]
async fn get_stream(
    file_path: String,
    attr_fields: Option<Vec<String>>,
    schema_ref: SchemaRef,
    batch_size: usize,
    projection: Option<Vec<usize>>,
    filters: Vec<Expr>,
    object_storage_options: Option<ObjectStorageOptions>,
    coordinate_system_zero_based: bool,
) -> datafusion::error::Result<SendableRecordBatchStream> {
    // Open the BGZF-indexed VCF using IndexedReader.

    let file_path = file_path.clone();
    let store_type = get_storage_type(file_path.clone());
    let schema = schema_ref.clone();

    match store_type {
        StorageType::LOCAL => {
            let stream = get_local_gff(
                file_path.clone(),
                attr_fields.clone(),
                schema.clone(),
                batch_size,
                projection,
                filters,
                object_storage_options,
                coordinate_system_zero_based,
            )
            .await?;
            Ok(Box::pin(RecordBatchStreamAdapter::new(schema_ref, stream)))
        }
        StorageType::GCS | StorageType::S3 | StorageType::AZBLOB => {
            let stream = get_remote_gff_stream(
                file_path.clone(),
                attr_fields.clone(),
                schema.clone(),
                batch_size,
                projection,
                filters,
                object_storage_options,
                coordinate_system_zero_based,
            )
            .await?;
            Ok(Box::pin(RecordBatchStreamAdapter::new(schema_ref, stream)))
        }
        _ => unimplemented!("Unsupported storage type: {:?}", store_type),
    }
}

/// Build a noodles Region from a GenomicRegion.
///
/// The region is assembled from its parts, so a chromosome name is never re-parsed (names
/// may contain `:`).
fn build_noodles_region(region: &GenomicRegion) -> Result<noodles_core::Region, DataFusionError> {
    let position = |value: u64| {
        usize::try_from(value)
            .ok()
            .and_then(|value| noodles_core::Position::try_from(value).ok())
            .ok_or_else(|| {
                DataFusionError::Execution(format!(
                    "Invalid position {value} in region for '{}'",
                    region.chrom
                ))
            })
    };
    let interval: noodles_core::region::Interval = match (region.start, region.end) {
        (Some(start), Some(end)) => (position(start)?..=position(end)?).into(),
        (Some(start), None) => (position(start)?..).into(),
        (None, Some(end)) => (..=position(end)?).into(),
        (None, None) => (..).into(),
    };
    Ok(noodles_core::Region::new(region.chrom.as_str(), interval))
}

/// Get a streaming RecordBatch stream from an indexed GFF file for one or more regions.
///
/// Decodes inline on the consuming tokio worker via an `async_stream::try_stream!`
/// generator (no per-partition reader thread).
/// Each partition processes its assigned regions sequentially, keeping only ~1 batch
/// in memory at a time (constant memory regardless of data volume).
#[allow(clippy::too_many_arguments)]
async fn get_indexed_gff_stream(
    file_path: String,
    index_path: String,
    regions: Vec<GenomicRegion>,
    schema_ref: SchemaRef,
    batch_size: usize,
    projection: Option<Vec<usize>>,
    coordinate_system_zero_based: bool,
    attr_fields: Option<Vec<String>>,
    residual_filters: Vec<Expr>,
) -> datafusion::error::Result<SendableRecordBatchStream> {
    let schema = schema_ref.clone();

    let stream = try_stream! {
        let mut indexed_reader =
            IndexedGffReader::new(&file_path, &index_path).map_err(|e| {
                DataFusionError::Execution(format!("Failed to open indexed GFF: {e}"))
            })?;

        // Determine which fields are needed
        let needs_chrom = projection.as_ref().is_none_or(|proj| proj.contains(&0));
        let needs_start = projection.as_ref().is_none_or(|proj| proj.contains(&1));
        let needs_end = projection.as_ref().is_none_or(|proj| proj.contains(&2));
        let needs_type = projection.as_ref().is_none_or(|proj| proj.contains(&3));
        let needs_source = projection.as_ref().is_none_or(|proj| proj.contains(&4));
        let needs_score = projection.as_ref().is_none_or(|proj| proj.contains(&5));
        let needs_strand = projection.as_ref().is_none_or(|proj| proj.contains(&6));
        let needs_phase = projection.as_ref().is_none_or(|proj| proj.contains(&7));

        // Initialize accumulators
        let mut chroms: Vec<String> = Vec::with_capacity(batch_size);
        let mut poss: Vec<u32> = Vec::with_capacity(batch_size);
        let mut pose: Vec<u32> = Vec::with_capacity(batch_size);
        let mut types: Vec<String> = Vec::with_capacity(batch_size);
        let mut sources: Vec<String> = Vec::with_capacity(batch_size);
        let mut scores: Vec<Option<f32>> = Vec::with_capacity(batch_size);
        let mut strands: Vec<String> = Vec::with_capacity(batch_size);
        let mut phases: Vec<Option<u32>> = Vec::with_capacity(batch_size);

        // Initialize attribute builders
        let unnest_enable = attr_fields.is_some();
        let mut attribute_builders: (Vec<String>, Vec<DataType>, Vec<OptionalField>) =
            (Vec::new(), Vec::new(), Vec::new());
        if let Some(ref attrs) = attr_fields {
            set_attribute_builders(batch_size, attrs, &mut attribute_builders);
        }

        let builder_field = OptionalField::new(
            &DataType::List(FieldRef::new(Field::new(
                "attribute",
                DataType::Struct(Fields::from(vec![
                    Field::new("tag", DataType::Utf8, false),
                    Field::new("value", DataType::Utf8, true),
                ])),
                true,
            ))),
            batch_size,
        )
        .map_err(|e| DataFusionError::ArrowError(Box::new(e), None))?;
        let mut builder = vec![builder_field];

        let mut total_records = 0usize;

        for region in &regions {
            // Skip unmapped_tail regions — not applicable to GFF
            if region.unmapped_tail {
                continue;
            }

            // A chromosome the index does not list has no records, and neither does a
            // region the index cannot address: both are empty, not errors.
            if !indexed_reader.has_contig(&region.chrom) {
                continue;
            }
            // The query may cover more than the region; the bounds below stay the original
            // ones, so each record is still kept by exactly one sub-region.
            let Some(query_region) = region.clamp_to_index(indexed_reader.max_position())
            else {
                continue;
            };

            // Sub-region bounds for deduplication (1-based, from partition balancer)
            let bound = |position: u64| u32::try_from(position).unwrap_or(u32::MAX);
            let region_start_1based = region.start.map(bound);
            let region_end_1based = region.end.map(bound);

            let noodles_region = build_noodles_region(&query_region)?;

            let records = indexed_reader.query(&noodles_region).map_err(|e| {
                DataFusionError::Execution(format!("GFF region query failed: {e}"))
            })?;

            for result in records {
                let raw_record = result.map_err(|e| {
                    DataFusionError::Execution(format!("GFF indexed record read error: {e}"))
                })?;

                // Parse the raw GFF line (tab-separated, 9 fields)
                let line: &str = raw_record.as_ref();
                let fields: Vec<&str> = line.split('\t').collect();
                if fields.len() < 9 {
                    continue; // Skip malformed lines
                }

                let chrom = fields[0].to_string();
                let source_str = fields[1].to_string();
                let type_str = fields[2].to_string();
                // A CSI can index positions past u32::MAX; the columns are UInt32, so such a
                // coordinate is an error rather than a silent 0.
                let coordinate = |field: &str, name: &str| -> std::io::Result<u32> {
                    match field.parse::<u64>() {
                        Ok(value) => u32::try_from(value).map_err(|_| {
                            std::io::Error::new(
                                std::io::ErrorKind::InvalidData,
                                format!("GFF {name} {value} is out of range for a UInt32 column"),
                            )
                        }),
                        Err(_) => Ok(0),
                    }
                };
                // Decide ownership on the file's start in u64, before any conversion: the
                // index also returns records that merely overlap the region, and one this
                // region does not own must not fail the query with its out-of-range end.
                if let Ok(file_start) = fields[3].parse::<u64>()
                    && (region.start.is_some_and(|rs| file_start < rs)
                        || region.end.is_some_and(|re| file_start > re))
                {
                    continue;
                }
                let start_1based = coordinate(fields[3], "start")?;
                // An end past the column range fails the query only if the record could be
                // returned: one that a pushed `end` comparison rejects is skipped. Sub-region
                // bounds play no part here, since a matching feature may span a split.
                if let Ok(file_end) = fields[4].parse::<u64>()
                    && file_end > u64::from(u32::MAX)
                    && crate::filter_utils::raw_coordinate_rejected(
                        &residual_filters,
                        "end",
                        file_end,
                    )
                {
                    continue;
                }
                let end_1based = coordinate(fields[4], "end")?;

                // Skip records outside the sub-region bounds (TBI/CSI bins may return
                // overlapping records at sub-region boundaries)
                if let Some(rs) = region_start_1based
                    && start_1based < rs
                {
                    continue;
                }
                if let Some(re) = region_end_1based
                    && start_1based > re
                {
                    continue;
                }
                let score_val: Option<f32> = if fields[5] == "." {
                    None
                } else {
                    fields[5].parse().ok()
                };
                let strand_str = fields[6].to_string();
                let phase_val: Option<u8> = if fields[7] == "." {
                    None
                } else {
                    fields[7].parse().ok()
                };
                let attributes_str = fields[8].to_string();

                // Apply residual filters
                if !residual_filters.is_empty() {
                    let temp_record = RemoteGffRecordWrapper {
                        chrom: chrom.clone(),
                        start: start_1based,
                        end: end_1based,
                        ty: type_str.clone(),
                        source: source_str.clone(),
                        score: score_val,
                        strand: strand_str.clone(),
                        phase: phase_val,
                        attributes: attributes_str.clone(),
                    };
                    if !evaluate_filters_against_record(
                        &temp_record,
                        &residual_filters,
                        &attributes_str,
                        coordinate_system_zero_based,
                    ) {
                        continue;
                    }
                }

                if needs_chrom {
                    chroms.push(chrom);
                }
                if needs_start {
                    poss.push(start_in_output_coordinates(
                        start_1based,
                        coordinate_system_zero_based,
                    ));
                }
                if needs_end {
                    pose.push(end_1based);
                }
                if needs_type {
                    types.push(type_str);
                }
                if needs_source {
                    sources.push(source_str);
                }
                if needs_score {
                    scores.push(score_val);
                }
                if needs_strand {
                    strands.push(strand_str);
                }
                if needs_phase {
                    phases.push(phase_val.map(|p| p as u32));
                }

                // Handle attributes
                if unnest_enable && !attribute_builders.0.is_empty() {
                    load_attributes_unnest_from_string(
                        &attributes_str,
                        &mut attribute_builders,
                        projection.clone(),
                    )
                    .map_err(|e| DataFusionError::ArrowError(Box::new(e), None))?;
                } else if !unnest_enable {
                    let attributes = parse_gff_attributes_to_vec(&attributes_str);
                    load_attributes_from_vec(attributes, &mut builder)
                        .map_err(|e| DataFusionError::ArrowError(Box::new(e), None))?;
                }

                total_records += 1;

                if total_records.is_multiple_of(batch_size) {
                    let batch = build_record_batch_optimized(
                        Arc::clone(&schema),
                        &chroms,
                        &poss,
                        &pose,
                        &types,
                        &sources,
                        &scores,
                        &strands,
                        &phases,
                        Some(&builders_to_arrays(if unnest_enable {
                            &mut attribute_builders.2
                        } else {
                            &mut builder
                        })),
                        projection.clone(),
                        needs_chrom,
                        needs_start,
                        needs_end,
                        needs_type,
                        needs_source,
                        needs_score,
                        needs_strand,
                        needs_phase,
                        batch_size,
                    )?;

                    yield batch;

                    chroms.clear();
                    poss.clear();
                    pose.clear();
                    types.clear();
                    sources.clear();
                    scores.clear();
                    strands.clear();
                    phases.clear();
                }
            }
        }

        // Remaining records
        if !chroms.is_empty()
            || (!total_records.is_multiple_of(batch_size) && total_records > 0)
        {
            let remaining = total_records % batch_size;
            if remaining > 0 {
                let batch = build_record_batch_optimized(
                    Arc::clone(&schema),
                    &chroms,
                    &poss,
                    &pose,
                    &types,
                    &sources,
                    &scores,
                    &strands,
                    &phases,
                    Some(&builders_to_arrays(if unnest_enable {
                        &mut attribute_builders.2
                    } else {
                        &mut builder
                    })),
                    projection.clone(),
                    needs_chrom,
                    needs_start,
                    needs_end,
                    needs_type,
                    needs_source,
                    needs_score,
                    needs_strand,
                    needs_phase,
                    remaining,
                )?;
                yield batch;
            }
        }

        debug!(
            "Indexed GFF scan: {} records for {} regions",
            total_records,
            regions.len()
        );
    };
    Ok(Box::pin(RecordBatchStreamAdapter::new(schema_ref, stream)))
}
