use crate::storage::{
    BamReader, BamRecordFields, IndexedBamReader, SamReader, UNPLACED_UNMAPPED_SENTINEL_CHROM,
    is_sam_file, open_local_bam_sync,
};
use async_stream::__private::AsyncStream;
use async_stream::try_stream;
use datafusion::arrow::array::{ArrayRef, RecordBatch};
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::error::ArrowError;
use datafusion::common::DataFusionError;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties};
use datafusion_bio_format_core::BAM_BINARY_CIGAR_KEY;
use datafusion_bio_format_core::alignment_utils::{
    CoreBatchBuilders, ProjectionFlags, build_record_batch_from_builders, chrom_name_by_idx,
    encode_cigar_ops_to_binary, format_cigar_ops, format_cigar_ops_unwrap,
    get_chrom_idx_bam as get_chrom_idx, get_chrom_idx_cram as get_chrom_idx_sam,
};
use datafusion_bio_format_core::genomic_filter::GenomicRegion;
use datafusion_bio_format_core::object_storage::{
    ObjectStorageOptions, StorageType, get_storage_type,
};
use datafusion_bio_format_core::partition_balancer::PartitionAssignment;
use datafusion_bio_format_core::record_filter::evaluate_record_filters;
use datafusion_bio_format_core::sam_tag_io::{TagBuilders, build_tag_to_index, load_record_tags};
use datafusion_bio_format_core::table_utils::OptionalField;

use futures_util::{StreamExt, TryStreamExt};
use log::{debug, info};
use noodles_bam as bam;
use noodles_csi::binning_index::BinningIndex as _;
use noodles_sam::alignment::Record;

use std::fmt::{Debug, Formatter};
use std::sync::Arc;

#[allow(dead_code)]
pub struct BamExec {
    pub(crate) file_path: String,
    pub(crate) schema: SchemaRef,
    pub(crate) projection: Option<Vec<usize>>,
    pub(crate) cache: Arc<PlanProperties>,
    pub(crate) limit: Option<usize>,
    pub(crate) object_storage_options: Option<ObjectStorageOptions>,
    /// If true, output 0-based half-open coordinates; if false, 1-based closed coordinates
    pub(crate) coordinate_system_zero_based: bool,
    /// Optional list of BAM alignment tags to include as columns
    pub(crate) tag_fields: Option<Vec<String>>,
    /// Partition assignments for index-based reading (None = full scan)
    pub(crate) partition_assignments: Option<Vec<PartitionAssignment>>,
    /// Path to the index file (BAI/CSI)
    pub(crate) index_path: Option<String>,
    /// Residual filters for record-level evaluation
    pub(crate) residual_filters: Vec<datafusion::logical_expr::Expr>,
}

impl Debug for BamExec {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BamExec")
            .field("projection", &self.projection)
            .finish()
    }
}

impl DisplayAs for BamExec {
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
        let pushdown = datafusion_bio_format_core::partition_balancer::describe_indexed_scan(
            self.index_path
                .as_deref()
                .map(datafusion_bio_format_core::partition_balancer::index_kind_label),
            self.partition_assignments.as_deref(),
            &self.residual_filters,
        );
        write!(f, "BamExec: projection=[{proj_str}]{pushdown}")
    }
}

impl ExecutionPlan for BamExec {
    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> datafusion::common::Result<TreeNodeRecursion>,
    ) -> datafusion::common::Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn name(&self) -> &str {
        "BamExec"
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
            let tag_fields = self.tag_fields.clone();
            let residual_filters = self.residual_filters.clone();

            let fut = get_indexed_stream(
                file_path,
                index_path,
                regions,
                schema.clone(),
                batch_size,
                projection,
                coord_zero_based,
                tag_fields,
                residual_filters,
            );
            let stream = futures::stream::once(fut).try_flatten();
            return Ok(Box::pin(RecordBatchStreamAdapter::new(schema, stream)));
        }

        // Fallback: full scan (original path)
        let fut = get_stream(
            self.file_path.clone(),
            schema.clone(),
            batch_size,
            self.projection.clone(),
            self.object_storage_options.clone(),
            self.coordinate_system_zero_based,
            self.tag_fields.clone(),
        );
        let stream = futures::stream::once(fut).try_flatten();
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, stream)))
    }
}
fn builders_to_arrays(builders: &mut [OptionalField]) -> Result<Vec<ArrayRef>, ArrowError> {
    builders.iter_mut().map(|b| b.finish()).collect()
}

/// Macro to generate the record processing logic for BAM readers
///
/// This macro contains the shared logic for processing BAM records from any reader source.
/// It accumulates records into batches and yields them as Arrow RecordBatches.
///
/// # Arguments
/// * `$reader` - The BamReader instance (must be mutable)
/// * `$schema` - Arc<Schema> for the output
/// * `$batch_size` - Number of records per batch
/// * `$projection` - Optional projection vector
/// * `$coord_zero_based` - Whether to use 0-based coordinates
/// * `$tag_fields` - Optional list of tag field names
macro_rules! process_bam_records_impl {
    ($reader:expr, $schema:expr, $batch_size:expr, $projection:expr, $coord_zero_based:expr, $tag_fields:expr) => {
        try_stream! {
        let binary_cigar = $schema.metadata().get(BAM_BINARY_CIGAR_KEY).is_some_and(|v| v == "true");
        let flags = ProjectionFlags::new(&$projection);
        let mut builders = CoreBatchBuilders::new(&flags, $batch_size, binary_cigar);

        let mut tag_builders = TagBuilders::from_schema($batch_size, $tag_fields, $schema.clone());
        let num_tag_fields = tag_builders.len();

        let tag_to_index = build_tag_to_index(tag_builders.parsed_tags());
        let mut tag_populated = vec![false; num_tag_fields];

        let mut cigar_buf = String::new();
        let mut seq_buf = String::new();
        let mut qual_buf = String::new();
        let mut record_num = 0;
        let mut batch_num = 0;

        let ref_sequences = $reader.read_sequences().await;
        let names: Vec<_> = ref_sequences.keys().map(|k| k.to_string()).collect();
        let mut records = $reader.read_records().await;

        while let Some(result) = records.next().await {
            let record = result?;

            if flags.name {
                match record.name() {
                    Some(read_name) => builders.append_name(Some(&read_name.to_string())),
                    None => builders.append_name(Some("*")),
                };
            }

            if flags.chrom {
                builders.append_chrom(chrom_name_by_idx(get_chrom_idx(
                    record.reference_sequence_id()), &names,
                ));
            }

            if flags.start {
                match record.alignment_start() {
                    Some(start_pos) => {
                        let pos = start_pos?.get() as u32;
                        builders.append_start(Some(if $coord_zero_based { pos - 1 } else { pos }));
                    },
                    None => builders.append_start(None),
                }
            }

            if flags.end {
                match record.alignment_end() {
                    Some(end_pos) => builders.append_end(Some(end_pos?.get() as u32)),
                    None => builders.append_end(None),
                };
            }

            if flags.mapq {
                match record.mapping_quality() {
                    Some(mq) => builders.append_mapq(mq.get() as u32),
                    None => builders.append_mapq(255u32),
                };
            }

            if flags.tlen {
                builders.append_tlen(record.template_length());
            }

            if flags.sequence {
                seq_buf.clear();
                seq_buf.extend(record.sequence().iter().map(char::from));
                builders.append_sequence(&seq_buf);
            }

            if flags.quality {
                qual_buf.clear();
                qual_buf.extend(record.quality_scores().iter().map(|p| char::from(p + 33)));
                builders.append_quality(&qual_buf);
            }

            if flags.flags {
                builders.append_flag(record.flags().bits() as u32);
            }
            if flags.cigar {
                if binary_cigar {
                    builders.append_cigar_binary(record.cigar().as_ref());
                } else {
                    format_cigar_ops_unwrap(record.cigar().iter(), &mut cigar_buf);
                    builders.append_cigar(&cigar_buf);
                }
            }

            if flags.mate_chrom {
                builders.append_mate_chrom(chrom_name_by_idx(get_chrom_idx(
                    record.mate_reference_sequence_id()), &names,
                ));
            }

            if flags.mate_start {
                match record.mate_alignment_start() {
                    Some(mate_start_pos) => {
                        let pos = mate_start_pos?.get() as u32;
                        builders.append_mate_start(Some(if $coord_zero_based { pos - 1 } else { pos }));
                    },
                    _ => builders.append_mate_start(None),
                };
            }

            if flags.any_tag {
                load_record_tags(&record, &mut tag_builders, &tag_to_index, &mut tag_populated, "BAM", |_, _| Ok(false))?;
            }

            record_num += 1;

            if record_num % $batch_size == 0 {
                log::debug!("Record number: {}", record_num);
                let tag_arrays = if num_tag_fields > 0 {
                    Some(builders_to_arrays(tag_builders.builders_mut())?)
                } else {
                    None
                };
                let batch = build_record_batch_from_builders(
                    Arc::clone(&$schema),
                    builders.finish(),
                    tag_arrays.as_ref(),
                    &$projection,
                    $batch_size,
                )?;
                batch_num += 1;
                log::debug!("Batch number: {}", batch_num);
                yield batch;
            }
        }

        if record_num > 0 && record_num % $batch_size != 0 {
            let tag_arrays = if num_tag_fields > 0 {
                Some(builders_to_arrays(tag_builders.builders_mut())?)
            } else {
                None
            };
            let batch = build_record_batch_from_builders(
                Arc::clone(&$schema),
                builders.finish(),
                tag_arrays.as_ref(),
                &$projection,
                record_num % $batch_size,
            )?;
            yield batch;
        }
        }
    };
}

async fn get_remote_bam_stream(
    file_path: String,
    schema: SchemaRef,
    batch_size: usize,
    projection: Option<Vec<usize>>,
    object_storage_options: Option<ObjectStorageOptions>,
    coordinate_system_zero_based: bool,
    tag_fields: Option<Vec<String>>,
) -> datafusion::error::Result<
    AsyncStream<datafusion::error::Result<RecordBatch>, impl Future<Output = ()> + Sized>,
> {
    let mut reader = BamReader::new(file_path.clone(), object_storage_options).await;
    let stream = process_bam_records_impl!(
        reader,
        schema,
        batch_size,
        projection,
        coordinate_system_zero_based,
        tag_fields
    );
    Ok(stream)
}

/// Reads a local BAM file with buffer reuse, decoding inline on the consuming task.
///
/// Uses `read_record(&mut record)` to reuse a single record buffer across reads,
/// avoiding per-record clone allocations. Batches are produced by an
/// `async_stream::try_stream!` generator that runs on the consuming tokio worker.
#[allow(clippy::too_many_arguments)]
async fn get_local_bam_sync(
    file_path: String,
    schema_ref: SchemaRef,
    batch_size: usize,
    projection: Option<Vec<usize>>,
    coordinate_system_zero_based: bool,
    tag_fields: Option<Vec<String>>,
) -> datafusion::error::Result<SendableRecordBatchStream> {
    let schema = schema_ref.clone();

    let stream = async_stream::try_stream! {
            let (mut reader, header) = open_local_bam_sync(&file_path)
                .map_err(|e| DataFusionError::Execution(format!("Failed to open BAM: {e}")))?;

            let ref_sequences = header.reference_sequences();
            let names: Vec<_> = ref_sequences.keys().map(|k| k.to_string()).collect();

            let binary_cigar = schema
                .metadata()
                .get(BAM_BINARY_CIGAR_KEY)
                .is_some_and(|v| v == "true");
            let flags = ProjectionFlags::new(&projection);
            let mut builders = CoreBatchBuilders::new(&flags, batch_size, binary_cigar);

            let mut tag_builders = TagBuilders::from_schema(batch_size, tag_fields, schema.clone());
            let num_tag_fields = tag_builders.len();

            let tag_to_index = build_tag_to_index(tag_builders.parsed_tags());
            let mut tag_populated = vec![false; num_tag_fields];

            let mut cigar_buf = String::new();
            let mut seq_buf = String::new();
            let mut qual_buf = String::new();
            let mut record = bam::Record::default();
            let mut total_records = 0usize;
            let mut batch_row_count = 0usize;

            loop {
                match reader.read_record(&mut record) {
                    Ok(0) => break, // EOF
                    Ok(_) => {
                        if flags.name {
                            match record.name() {
                                Some(read_name) => {
                                    builders.append_name(Some(&read_name.to_string()))
                                }
                                None => builders.append_name(Some("*")),
                            };
                        }

                        if flags.chrom {
                            builders.append_chrom(chrom_name_by_idx(
                                get_chrom_idx(record.reference_sequence_id()),
                                &names,
                            ));
                        }

                        if flags.start {
                            match record.alignment_start() {
                                Some(start_pos) => {
                                    let pos = start_pos
                                        .map_err(|e| {
                                            DataFusionError::Execution(format!(
                                                "BAM position error: {e}"
                                            ))
                                        })?
                                        .get() as u32;
                                    builders.append_start(Some(if coordinate_system_zero_based {
                                        pos - 1
                                    } else {
                                        pos
                                    }));
                                }
                                None => builders.append_start(None),
                            }
                        }

                        if flags.end {
                            match record.alignment_end() {
                                Some(end_pos) => {
                                    builders.append_end(Some(
                                        end_pos
                                            .map_err(|e| {
                                                DataFusionError::Execution(format!(
                                                    "BAM end pos error: {e}"
                                                ))
                                            })?
                                            .get() as u32,
                                    ));
                                }
                                None => builders.append_end(None),
                            };
                        }

                        if flags.mapq {
                            match record.mapping_quality() {
                                Some(mq) => builders.append_mapq(mq.get() as u32),
                                None => builders.append_mapq(255u32),
                            };
                        }

                        if flags.tlen {
                            builders.append_tlen(record.template_length());
                        }

                        if flags.sequence {
                            seq_buf.clear();
                            seq_buf.extend(record.sequence().iter().map(char::from));
                            builders.append_sequence(&seq_buf);
                        }

                        if flags.quality {
                            qual_buf.clear();
                            qual_buf
                                .extend(record.quality_scores().iter().map(|p| char::from(p + 33)));
                            builders.append_quality(&qual_buf);
                        }

                        if flags.flags {
                            builders.append_flag(record.flags().bits() as u32);
                        }
                        if flags.cigar {
                            if binary_cigar {
                                builders.append_cigar_binary(record.cigar().as_ref());
                            } else {
                                format_cigar_ops_unwrap(record.cigar().iter(), &mut cigar_buf);
                                builders.append_cigar(&cigar_buf);
                            }
                        }

                        if flags.mate_chrom {
                            builders.append_mate_chrom(chrom_name_by_idx(
                                get_chrom_idx(record.mate_reference_sequence_id()),
                                &names,
                            ));
                        }

                        if flags.mate_start {
                            match record.mate_alignment_start() {
                                Some(mate_start_pos) => {
                                    let pos = mate_start_pos
                                        .map_err(|e| {
                                            DataFusionError::Execution(format!(
                                                "BAM mate pos error: {e}"
                                            ))
                                        })?
                                        .get() as u32;
                                    builders.append_mate_start(Some(
                                        if coordinate_system_zero_based {
                                            pos - 1
                                        } else {
                                            pos
                                        },
                                    ));
                                }
                                _ => builders.append_mate_start(None),
                            };
                        }

                        if flags.any_tag {
                            load_record_tags(
                                &record,
                                &mut tag_builders,
                                &tag_to_index,
                                &mut tag_populated,
                                "BAM",
                                |_, _| Ok(false),
                            )
                            .map_err(|e| DataFusionError::ArrowError(Box::new(e), None))?;
                        }

                        total_records += 1;
                        batch_row_count += 1;

                        if batch_row_count == batch_size {
                            let tag_arrays =
                                if num_tag_fields > 0 {
                                    Some(builders_to_arrays(tag_builders.builders_mut()).map_err(
                                        |e| DataFusionError::ArrowError(Box::new(e), None),
                                    )?)
                                } else {
                                    None
                                };
                            let batch = build_record_batch_from_builders(
                                Arc::clone(&schema),
                                builders.finish(),
                                tag_arrays.as_ref(),
                                &projection,
                                batch_row_count,
                            )?;

                            yield batch;

                            batch_row_count = 0;
                        }
                    }
                    Err(e) => {
                        Err::<(), DataFusionError>(DataFusionError::Execution(format!(
                            "BAM read error: {e}"
                        )))?;
                    }
                }
            }

            // Remaining records
            if batch_row_count > 0 {
                let tag_arrays = if num_tag_fields > 0 {
                    Some(
                        builders_to_arrays(tag_builders.builders_mut())
                            .map_err(|e| DataFusionError::ArrowError(Box::new(e), None))?,
                    )
                } else {
                    None
                };
                let batch = build_record_batch_from_builders(
                    Arc::clone(&schema),
                    builders.finish(),
                    tag_arrays.as_ref(),
                    &projection,
                    batch_row_count,
                )?;
                yield batch;
            }

            debug!("Local BAM sync scan: {total_records} records");
    };
    Ok(Box::pin(RecordBatchStreamAdapter::new(schema_ref, stream)))
}

/// Macro to generate the record processing logic for SAM readers.
///
/// SAM records use `RecordBuf` (same as CRAM), which differs from BAM's lazy `Record`
/// in how positions, sequences, and quality scores are accessed. Positions are returned
/// directly (no `io::Result` wrapper), sequences and quality scores are accessed via
/// `.as_ref()`, and CIGAR operations are dereferenced rather than unwrapped.
macro_rules! process_sam_records_impl {
    ($reader:expr, $schema:expr, $batch_size:expr, $projection:expr, $coord_zero_based:expr, $tag_fields:expr) => {
        try_stream! {
        let binary_cigar = $schema.metadata().get(BAM_BINARY_CIGAR_KEY).is_some_and(|v| v == "true");
        let flags = ProjectionFlags::new(&$projection);
        let mut builders = CoreBatchBuilders::new(&flags, $batch_size, binary_cigar);

        let mut tag_builders = TagBuilders::from_schema($batch_size, $tag_fields, $schema.clone());
        let num_tag_fields = tag_builders.len();

        let tag_to_index = build_tag_to_index(tag_builders.parsed_tags());
        let mut tag_populated = vec![false; num_tag_fields];

        let mut cigar_buf = String::new();
        let mut cigar_binary_buf: Vec<u8> = Vec::new();
        let mut seq_buf = String::new();
        let mut qual_buf = String::new();
        let mut record_num = 0;
        let mut batch_num = 0;

        let ref_sequences = $reader.read_sequences();
        let names: Vec<_> = ref_sequences.keys().map(|k| k.to_string()).collect();
        let mut records = $reader.read_records();

        while let Some(result) = records.next().await {
            let record = result?;

            if flags.name {
                match record.name() {
                    Some(read_name) => builders.append_name(Some(&read_name.to_string())),
                    None => builders.append_name(Some("*")),
                };
            }

            if flags.chrom {
                builders.append_chrom(chrom_name_by_idx(get_chrom_idx_sam(
                    record.reference_sequence_id()), &names,
                ));
            }

            if flags.start {
                match record.alignment_start() {
                    Some(start_pos) => {
                        let pos = usize::from(start_pos) as u32;
                        builders.append_start(Some(if $coord_zero_based { pos - 1 } else { pos }));
                    },
                    None => builders.append_start(None),
                }
            }

            if flags.end {
                match record.alignment_end() {
                    Some(end_pos) => builders.append_end(Some(usize::from(end_pos) as u32)),
                    None => builders.append_end(None),
                };
            }

            if flags.mapq {
                match record.mapping_quality() {
                    Some(mq) => builders.append_mapq(u8::from(mq) as u32),
                    None => builders.append_mapq(255u32),
                };
            }

            if flags.tlen {
                builders.append_tlen(record.template_length());
            }

            if flags.sequence {
                seq_buf.clear();
                seq_buf.extend(record.sequence().as_ref().iter().map(|b| char::from(*b)));
                builders.append_sequence(&seq_buf);
            }

            if flags.quality {
                qual_buf.clear();
                qual_buf.extend(record.quality_scores().as_ref().iter().map(|s| char::from(*s + 33)));
                builders.append_quality(&qual_buf);
            }

            if flags.flags {
                builders.append_flag(record.flags().bits() as u32);
            }
            if flags.cigar {
                if binary_cigar {
                    encode_cigar_ops_to_binary(record.cigar().as_ref().iter().copied(), &mut cigar_binary_buf);
                    builders.append_cigar_binary(&cigar_binary_buf);
                } else {
                    format_cigar_ops(record.cigar().as_ref().iter().copied(), &mut cigar_buf);
                    builders.append_cigar(&cigar_buf);
                }
            }

            if flags.mate_chrom {
                builders.append_mate_chrom(chrom_name_by_idx(get_chrom_idx_sam(
                    record.mate_reference_sequence_id()), &names,
                ));
            }

            if flags.mate_start {
                match record.mate_alignment_start() {
                    Some(mate_start_pos) => {
                        let pos = usize::from(mate_start_pos) as u32;
                        builders.append_mate_start(Some(if $coord_zero_based { pos - 1 } else { pos }));
                    },
                    _ => builders.append_mate_start(None),
                };
            }

            if flags.any_tag {
                load_record_tags(&record, &mut tag_builders, &tag_to_index, &mut tag_populated, "BAM", |_, _| Ok(false))?;
            }

            record_num += 1;

            if record_num % $batch_size == 0 {
                log::debug!("Record number: {}", record_num);
                let tag_arrays = if num_tag_fields > 0 {
                    Some(builders_to_arrays(tag_builders.builders_mut())?)
                } else {
                    None
                };
                let batch = build_record_batch_from_builders(
                    Arc::clone(&$schema),
                    builders.finish(),
                    tag_arrays.as_ref(),
                    &$projection,
                    $batch_size,
                )?;
                batch_num += 1;
                log::debug!("Batch number: {}", batch_num);
                yield batch;
            }
        }

        if record_num > 0 && record_num % $batch_size != 0 {
            let tag_arrays = if num_tag_fields > 0 {
                Some(builders_to_arrays(tag_builders.builders_mut())?)
            } else {
                None
            };
            let batch = build_record_batch_from_builders(
                Arc::clone(&$schema),
                builders.finish(),
                tag_arrays.as_ref(),
                &$projection,
                record_num % $batch_size,
            )?;
            yield batch;
        }
        }
    };
}

async fn get_local_sam(
    file_path: String,
    schema: SchemaRef,
    batch_size: usize,
    projection: Option<Vec<usize>>,
    coordinate_system_zero_based: bool,
    tag_fields: Option<Vec<String>>,
) -> datafusion::error::Result<impl futures::Stream<Item = datafusion::error::Result<RecordBatch>>>
{
    let mut reader = SamReader::new(file_path.clone());
    let stream = process_sam_records_impl!(
        reader,
        schema,
        batch_size,
        projection,
        coordinate_system_zero_based,
        tag_fields
    );
    Ok(stream)
}

async fn get_stream(
    file_path: String,
    schema_ref: SchemaRef,
    batch_size: usize,
    projection: Option<Vec<usize>>,
    object_storage_options: Option<ObjectStorageOptions>,
    coordinate_system_zero_based: bool,
    tag_fields: Option<Vec<String>>,
) -> datafusion::error::Result<SendableRecordBatchStream> {
    // Open the BGZF-indexed VCF using IndexedReader.

    let file_path = file_path.clone();
    let store_type = get_storage_type(file_path.clone());
    let schema = schema_ref.clone();

    match store_type {
        StorageType::LOCAL => {
            if is_sam_file(&file_path) {
                let stream = get_local_sam(
                    file_path.clone(),
                    schema.clone(),
                    batch_size,
                    projection,
                    coordinate_system_zero_based,
                    tag_fields,
                )
                .await?;
                Ok(Box::pin(RecordBatchStreamAdapter::new(schema_ref, stream)))
            } else {
                get_local_bam_sync(
                    file_path.clone(),
                    schema_ref,
                    batch_size,
                    projection,
                    coordinate_system_zero_based,
                    tag_fields,
                )
                .await
            }
        }
        StorageType::GCS | StorageType::S3 | StorageType::AZBLOB => {
            if is_sam_file(&file_path) {
                return Err(DataFusionError::NotImplemented(format!(
                    "Remote SAM file reading is not supported ({file_path}). Use BAM format for remote storage."
                )));
            }
            let stream = get_remote_bam_stream(
                file_path.clone(),
                schema.clone(),
                batch_size,
                projection,
                object_storage_options,
                coordinate_system_zero_based,
                tag_fields,
            )
            .await?;
            Ok(Box::pin(RecordBatchStreamAdapter::new(schema_ref, stream)))
        }
        _ => unimplemented!("Unsupported storage type: {:?}", store_type),
    }
}

/// Build a noodles Region from a GenomicRegion.
fn build_noodles_region(region: &GenomicRegion) -> Result<noodles_core::Region, DataFusionError> {
    let region_str = match (region.start, region.end) {
        (Some(start), Some(end)) => format!("{}:{}-{}", region.chrom, start, end),
        (Some(start), None) => format!("{}:{}", region.chrom, start),
        (None, Some(end)) => format!("{}:1-{}", region.chrom, end),
        (None, None) => region.chrom.clone(),
    };

    region_str
        .parse::<noodles_core::Region>()
        .map_err(|e| DataFusionError::Execution(format!("Invalid region '{region_str}': {e}")))
}

/// Get a streaming RecordBatch stream from an indexed BAM file for one or more regions.
///
/// Decodes inline on the consuming tokio worker via an `async_stream::try_stream!`
/// generator (no per-partition reader thread).
/// Each partition processes its assigned regions sequentially, keeping only ~1 batch
/// in memory at a time (constant memory regardless of data volume).
#[allow(clippy::too_many_arguments)]
async fn get_indexed_stream(
    file_path: String,
    index_path: String,
    regions: Vec<GenomicRegion>,
    schema_ref: SchemaRef,
    batch_size: usize,
    projection: Option<Vec<usize>>,
    coordinate_system_zero_based: bool,
    tag_fields: Option<Vec<String>>,
    residual_filters: Vec<datafusion::logical_expr::Expr>,
) -> datafusion::error::Result<SendableRecordBatchStream> {
    let schema = schema_ref.clone();

    let stream = async_stream::try_stream! {
            let mut indexed_reader =
                IndexedBamReader::new(&file_path, &index_path).map_err(|e| {
                    DataFusionError::Execution(format!("Failed to open indexed BAM: {e}"))
                })?;

            let names = indexed_reader.reference_names();

            let binary_cigar = schema
                .metadata()
                .get(BAM_BINARY_CIGAR_KEY)
                .is_some_and(|v| v == "true");
            let flags = ProjectionFlags::new(&projection);
            let mut builders = CoreBatchBuilders::new(&flags, batch_size, binary_cigar);

            // chrom/start/end/mapq/flags are always decoded for residual filter evaluation
            // and sub-region dedup, but only accumulated when projected
            let has_residual_filters = !residual_filters.is_empty();

            let mut tag_builders = TagBuilders::from_schema(batch_size, tag_fields, schema.clone());
            let num_tag_fields = tag_builders.len();

            let tag_to_index = build_tag_to_index(tag_builders.parsed_tags());
            let mut tag_populated = vec![false; num_tag_fields];

            let mut cigar_buf = String::new();
            let mut seq_buf = String::new();
            let mut qual_buf = String::new();
            let mut total_records = 0usize;
            let mut batch_row_count = 0usize;

            // NOTE: These helper macros wrap their fallible bodies in
            // immediately-invoked closures so any `?` stays inside a `Result`-returning
            // scope. `async_stream::try_stream!` only rewrites `?` it can see directly in
            // the generator body, not `?` hidden inside macro expansions, so callers apply
            // `?` to the macro result at the (visible) call site instead.

            /// Helper macro to build the current batch from the accumulated builders.
            macro_rules! build_batch {
                ($batch_row_count:expr) => {
                    (|| -> Result<RecordBatch, DataFusionError> {
                        let tag_arrays = if num_tag_fields > 0 {
                            Some(
                                builders_to_arrays(tag_builders.builders_mut())
                                    .map_err(|e| DataFusionError::ArrowError(Box::new(e), None))?,
                            )
                        } else {
                            None
                        };
                        let batch = build_record_batch_from_builders(
                            Arc::clone(&schema),
                            builders.finish(),
                            tag_arrays.as_ref(),
                            &projection,
                            $batch_row_count,
                        )?;
                        Ok(batch)
                    })()
                };
            }

            /// Helper macro to accumulate fields from a record into builders.
            macro_rules! accumulate_record_fields {
                ($record:expr, $chrom_name:expr, $start_val:expr, $end_val:expr, $mq:expr) => {
                    (|| -> Result<(), DataFusionError> {
                    if flags.name {
                        match $record.name() {
                            Some(read_name) => builders.append_name(Some(&read_name.to_string())),
                            _ => builders.append_name(Some("*")),
                        };
                    }
                    if flags.chrom {
                        builders.append_chrom($chrom_name);
                    }
                    if flags.start {
                        builders.append_start($start_val);
                    }
                    if flags.end {
                        builders.append_end($end_val);
                    }
                    if flags.mapq {
                        builders.append_mapq($mq);
                    }
                    if flags.tlen {
                        builders.append_tlen($record.template_length());
                    }
                    if flags.sequence {
                        seq_buf.clear();
                        seq_buf.extend($record.sequence().iter().map(char::from));
                        builders.append_sequence(&seq_buf);
                    }
                    if flags.quality {
                        qual_buf.clear();
                        qual_buf
                            .extend($record.quality_scores().iter().map(|p| char::from(p + 33)));
                        builders.append_quality(&qual_buf);
                    }
                    if flags.flags {
                        builders.append_flag($record.flags().bits() as u32);
                    }
                    if flags.cigar {
                        if binary_cigar {
                            builders.append_cigar_binary($record.cigar().as_ref());
                        } else {
                            format_cigar_ops_unwrap($record.cigar().iter(), &mut cigar_buf);
                            builders.append_cigar(&cigar_buf);
                        }
                    }
                    if flags.mate_chrom {
                        builders.append_mate_chrom(chrom_name_by_idx(
                            get_chrom_idx($record.mate_reference_sequence_id()),
                            &names,
                        ));
                    }
                    if flags.mate_start {
                        match $record.mate_alignment_start() {
                            Some(mate_start_pos) => {
                                let pos = mate_start_pos
                                    .map_err(|e| {
                                        DataFusionError::Execution(format!(
                                            "BAM mate pos error: {}",
                                            e
                                        ))
                                    })?
                                    .get() as u32;
                                builders.append_mate_start(Some(if coordinate_system_zero_based {
                                    pos - 1
                                } else {
                                    pos
                                }));
                            }
                            _ => builders.append_mate_start(None),
                        };
                    }
                    if flags.any_tag {
                        load_record_tags(
                            &$record,
                            &mut tag_builders,
                            &tag_to_index,
                            &mut tag_populated,
                            "BAM",
                            |_, _| Ok(false),
                        )
                        .map_err(|e| DataFusionError::ArrowError(Box::new(e), None))?;
                    }
                    Ok(())
                    })()
                };
            }

            // Cache the generic BAM index only for the global no-coor metadata hint.
            // Per-reference BAI tails need the concrete BAI bins, which the shared
            // BinningIndex trait does not expose.
            let mut bam_index: Option<Box<dyn noodles_csi::BinningIndex + Send + Sync>> = None;
            // Cache concrete per-reference tail seek points so multiple synthetic tails
            // do not reread and reparse the full BAI/CSI sidecar.
            let mut bam_tail_seek_positions:
                Option<Vec<Option<noodles_bgzf::VirtualPosition>>> = None;

            for region in &regions {
                // Handle unmapped tail regions via direct BGZF seek —
                // stream records one-by-one instead of collecting into Vec.
                if region.unmapped_tail {
                    // Dedicated partition for global no-coor records (n_no_coor).
                    if region.chrom == UNPLACED_UNMAPPED_SENTINEL_CHROM {
                        if bam_index.is_none() {
                            bam_index = Some(crate::storage::read_bam_index(&index_path).map_err(|e| {
                                DataFusionError::Execution(format!(
                                    "Failed to read BAM index for unplaced/unmapped tail: {e}"
                                ))
                            })?);
                        }
                        let no_coor_index = bam_index.as_ref().unwrap();
                        let no_coor_hint =
                            no_coor_index.unplaced_unmapped_record_count().unwrap_or(0);
                        if no_coor_hint == 0 {
                            continue;
                        }

                        // Open a plain (Send) reader; the index above is only
                        // needed for the no-coor hint, not for the record scan.
                        let (mut no_coor_reader, _no_coor_header) = open_local_bam_sync(&file_path)
                            .map_err(|e| {
                                DataFusionError::Execution(format!("Failed to open BAM file: {e}"))
                            })?;

                        // Do not seek for no-coor partition. Some all-no-coor BAI files
                        // do not provide a safe seek hint for starting record reads.
                        // Scan from the first alignment record and filter to no-coor rows.

                        let mut no_coor_buf = bam::Record::default();
                        let mut no_coor_count: usize = 0;

                        loop {
                            match no_coor_reader.read_record(&mut no_coor_buf) {
                                Ok(0) => break, // EOF
                                Ok(_) => {
                                    if no_coor_buf.reference_sequence_id().is_some() {
                                        continue;
                                    }
                                    if no_coor_buf.alignment_start().is_some() {
                                        continue;
                                    }

                                    let chrom_name: Option<&str> = None;
                                    let start_val: Option<u32> = None;
                                    let end_val: Option<u32> = None;
                                    let mq = no_coor_buf
                                        .mapping_quality()
                                        .map(|q| q.get() as u32)
                                        .unwrap_or(255u32);

                                    if has_residual_filters {
                                        let fields = BamRecordFields {
                                            chrom: None,
                                            start: start_val,
                                            end: end_val,
                                            mapping_quality: Some(mq),
                                            flags: no_coor_buf.flags().bits() as u32,
                                        };
                                        if !evaluate_record_filters(&fields, &residual_filters) {
                                            continue;
                                        }
                                    }

                                    accumulate_record_fields!(
                                        no_coor_buf,
                                        chrom_name,
                                        start_val,
                                        end_val,
                                        mq
                                    )?;

                                    total_records += 1;
                                    batch_row_count += 1;
                                    no_coor_count += 1;

                                    if batch_row_count == batch_size {
                                        let batch = build_batch!(batch_row_count)?;
                                        yield batch;
                                        batch_row_count = 0;
                                    }
                                }
                                Err(e) => {
                                    Err::<(), DataFusionError>(DataFusionError::Execution(
                                        format!("Error reading unplaced/unmapped BAM records: {e}"),
                                    ))?;
                                }
                            }
                        }

                        debug!(
                            "Read {no_coor_count} unplaced/unmapped (n_no_coor) records via direct seek",
                        );
                        continue; // Done with this synthetic no-coor tail region
                    }

                    // Per-reference unmapped tail (reference_sequence_id set,
                    // alignment_start absent).
                    let ref_idx =
                        names
                            .iter()
                            .position(|n| n == &region.chrom)
                            .ok_or_else(|| {
                                DataFusionError::Execution(format!(
                                    "Reference '{}' not found in BAM header",
                                    region.chrom
                                ))
                            })?;

                    // The shared BinningIndex trait does not expose bins, so read the
                    // concrete index once and cache each reference's direct tail seek.
                    if bam_tail_seek_positions.is_none() {
                        let positions = if index_path.ends_with(".csi") {
                            let index = noodles_csi::fs::read(&index_path).map_err(|e| {
                                DataFusionError::Execution(format!(
                                    "Failed to read CSI for unmapped tails: {e}"
                                ))
                            })?;
                            index
                                .reference_sequences()
                                .iter()
                                .map(|ref_seq| {
                                    ref_seq
                                        .bins()
                                        .values()
                                        .flat_map(|bin| bin.chunks())
                                        .map(|chunk| chunk.end())
                                        .max()
                                })
                                .collect()
                        } else {
                            let index = bam::bai::fs::read(&index_path).map_err(|e| {
                                DataFusionError::Execution(format!(
                                    "Failed to read BAI for unmapped tails: {e}"
                                ))
                            })?;
                            index
                                .reference_sequences()
                                .iter()
                                .map(|ref_seq| {
                                    ref_seq
                                        .bins()
                                        .values()
                                        .flat_map(|bin| bin.chunks())
                                        .map(|chunk| chunk.end())
                                        .max()
                                })
                                .collect()
                        };
                        bam_tail_seek_positions = Some(positions);
                    }
                    let seek_pos = bam_tail_seek_positions
                        .as_ref()
                        .and_then(|positions| positions.get(ref_idx))
                        .copied()
                        .ok_or_else(|| {
                            DataFusionError::Execution(format!(
                                "Reference index {ref_idx} not found in BAM index"
                            ))
                        })?;

                    // Open a plain reader; the index is only needed to compute the
                    // seek position, not for the record scan.
                    let (mut unmapped_reader, _unmapped_header) = open_local_bam_sync(&file_path)
                        .map_err(|e| {
                            DataFusionError::Execution(format!("Failed to open BAM file: {e}"))
                        })?;
                    if let Some(seek_pos) = seek_pos {
                        unmapped_reader.get_mut().seek(seek_pos).map_err(|e| {
                            DataFusionError::Execution(format!("BGZF seek failed: {e}"))
                        })?;
                    }
                    // If no chunk exists (possible for CSI references), keep the reader
                    // after the consumed BAM header and scan from the first alignment.
                    // This is correct but may rescan the file for each such tail.

                    let mut unmapped_buf = bam::Record::default();
                    let mut unmapped_count: usize = 0;
                    let mut seen_target_ref = false;

                    loop {
                        match unmapped_reader.read_record(&mut unmapped_buf) {
                            Ok(0) => break, // EOF
                            Ok(_) => {
                                match unmapped_buf.reference_sequence_id() {
                                    Some(Ok(id)) if id == ref_idx => {
                                        seen_target_ref = true;
                                    }
                                    _ => {
                                        if seen_target_ref {
                                            break;
                                        }
                                        continue;
                                    }
                                }
                                if unmapped_buf.alignment_start().is_some() {
                                    continue;
                                }

                                let chrom_name: Option<&str> = Some(region.chrom.as_str());
                                let start_val: Option<u32> = None;
                                let end_val: Option<u32> = None;
                                let mq = unmapped_buf
                                    .mapping_quality()
                                    .map(|q| q.get() as u32)
                                    .unwrap_or(255u32);

                                if has_residual_filters {
                                    let fields = BamRecordFields {
                                        chrom: chrom_name.map(|s| s.to_string()),
                                        start: start_val,
                                        end: end_val,
                                        mapping_quality: Some(mq),
                                        flags: unmapped_buf.flags().bits() as u32,
                                    };
                                    if !evaluate_record_filters(&fields, &residual_filters) {
                                        continue;
                                    }
                                }

                                accumulate_record_fields!(
                                    unmapped_buf,
                                    chrom_name,
                                    start_val,
                                    end_val,
                                    mq
                                )?;

                                total_records += 1;
                                batch_row_count += 1;
                                unmapped_count += 1;

                                if batch_row_count == batch_size {
                                    let batch = build_batch!(batch_row_count)?;
                                    yield batch;
                                    batch_row_count = 0;
                                }
                            }
                            Err(e) => {
                                Err::<(), DataFusionError>(DataFusionError::Execution(format!(
                                    "Error reading unmapped BAM records: {e}"
                                )))?;
                            }
                        }
                    }

                    debug!(
                        "Read {} unmapped records for {} via direct seek",
                        unmapped_count, region.chrom
                    );
                    continue; // Done with this unmapped_tail region
                }

                // Sub-region bounds for deduplication (1-based, from partition balancer)
                let region_start_1based = region.start.map(|s| s as u32);
                let region_end_1based = region.end.map(|e| e as u32);

                // Clamp the index query to the index's addressable range; the bounds above stay
                // the region's own, so each record is still kept by exactly one sub-region.
                let Some(query_region) = region.clamp_to_index(indexed_reader.max_position())
                else {
                    continue;
                };
                let noodles_region = build_noodles_region(&query_region)?;
                let records = indexed_reader.query(&noodles_region).map_err(|e| {
                    DataFusionError::Execution(format!("BAM region query failed: {e}"))
                })?;

                for result in records {
                    let record = result.map_err(|e| {
                        DataFusionError::Execution(format!("BAM record read error: {e}"))
                    })?;

                    // Always decode chrom/start for sub-region dedup and residual filters
                    let chrom_name =
                        chrom_name_by_idx(get_chrom_idx(record.reference_sequence_id()), &names);

                    // Mapped region partitions handle only mapped records. Unmapped
                    // records are handled by dedicated tail partitions.
                    let start_pos = match record.alignment_start() {
                        Some(start_pos) => start_pos,
                        None => continue,
                    };
                    let pos = start_pos
                        .map_err(|e| {
                            DataFusionError::Execution(format!("BAM position error: {e}"))
                        })?
                        .get() as u32;
                    let start_val = Some(if coordinate_system_zero_based {
                        pos - 1
                    } else {
                        pos
                    });

                    // Skip records outside the sub-region bounds (BAI bins may return
                    // overlapping records at sub-region boundaries)
                    if let Some(pos_1based) = start_val.map(|s| {
                        if coordinate_system_zero_based {
                            s + 1
                        } else {
                            s
                        }
                    }) {
                        if let Some(rs) = region_start_1based
                            && pos_1based < rs
                        {
                            continue;
                        }
                        if let Some(re) = region_end_1based
                            && pos_1based > re
                        {
                            continue;
                        }
                    }

                    let end_val = match record.alignment_end() {
                        Some(end_pos) => Some(
                            end_pos
                                .map_err(|e| {
                                    DataFusionError::Execution(format!("BAM end pos error: {e}"))
                                })?
                                .get() as u32,
                        ),
                        None => None,
                    };

                    let mq = record
                        .mapping_quality()
                        .map(|q| q.get() as u32)
                        .unwrap_or(255u32);

                    // Apply residual filters
                    if has_residual_filters {
                        let fields = BamRecordFields {
                            chrom: chrom_name.map(|s| s.to_string()),
                            start: start_val,
                            end: end_val,
                            mapping_quality: Some(mq),
                            flags: record.flags().bits() as u32,
                        };
                        if !evaluate_record_filters(&fields, &residual_filters) {
                            continue;
                        }
                    }

                    accumulate_record_fields!(record, chrom_name, start_val, end_val, mq)?;

                    total_records += 1;
                    batch_row_count += 1;

                    if batch_row_count == batch_size {
                        let batch = build_batch!(batch_row_count)?;
                        yield batch;
                        batch_row_count = 0;
                    }
                }
            }

            // Remaining records
            if batch_row_count > 0 {
                let batch = build_batch!(batch_row_count)?;
                yield batch;
            }

            debug!(
                "Indexed BAM scan: {} records for {} regions",
                total_records,
                regions.len()
            );
    };
    Ok(Box::pin(RecordBatchStreamAdapter::new(schema_ref, stream)))
}
