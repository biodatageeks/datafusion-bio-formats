use crate::decoder::GffDecoder;
use crate::physical_exec::{GffExec, ReadPath};
use async_trait::async_trait;
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Fields, Schema, SchemaRef};
use datafusion::catalog::{Session, TableProvider};
use datafusion::datasource::TableType;
use datafusion::logical_expr::{Expr, TableProviderFilterPushDown};
use datafusion::physical_expr::{EquivalenceProperties, Partitioning};
use datafusion::physical_plan::empty::EmptyExec;
use datafusion::physical_plan::{
    ExecutionPlan, PlanProperties,
    execution_plan::{Boundedness, EmissionType},
};
use datafusion_bio_format_core::COORDINATE_SYSTEM_METADATA_KEY;
use datafusion_bio_format_core::index_utils::discover_gff_index;
use datafusion_bio_format_core::line_source::is_local;
use datafusion_bio_format_core::object_storage::ObjectStorageOptions;
use datafusion_bio_format_core::pushdown::{
    IndexedScan, ScanCounters, ScanFilter, ScanSpec, classify_filters, region_filters,
};
use log::debug;

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::Ordering;

/// Constructs schema on-demand based on requested attribute fields from Python layer
/// This eliminates the need for file scanning and supports two distinct modes:
///
/// Mode 1 (Default): No specific attributes requested -> nested attributes structure
/// Mode 2 (Projection): Specific attributes requested -> flattened individual columns
fn determine_schema_on_demand(
    attr_fields: Option<Vec<String>>,
    coordinate_system_zero_based: bool,
) -> datafusion::common::Result<SchemaRef> {
    // Always include 8 static GFF fields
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

    match attr_fields {
        None => {
            // Mode 1: Default - return nested attributes for maximum flexibility
            fields.push(Field::new(
                "attributes",
                DataType::List(FieldRef::from(Box::new(Field::new(
                    "item",
                    DataType::Struct(Fields::from(vec![
                        Field::new("tag", DataType::Utf8, false), // tag must be non-null
                        Field::new("value", DataType::Utf8, true), // value may be null
                    ])),
                    true,
                )))),
                true,
            ));
            debug!(
                "GFF Schema Mode 1 (Default): 8 static fields + nested attributes = 9 columns total"
            );
        }
        Some(attrs) => {
            // Mode 2: Projection - add requested attributes as individual columns
            // All GFF attributes are treated as nullable strings for simplicity
            for attr_name in &attrs {
                if attr_name == "attributes" {
                    // Sentinel: emit the nested attributes column alongside
                    // flattened fields (identical to Mode 1's attributes field).
                    fields.push(Field::new(
                        "attributes",
                        DataType::List(FieldRef::from(Box::new(Field::new(
                            "item",
                            DataType::Struct(Fields::from(vec![
                                Field::new("tag", DataType::Utf8, false),
                                Field::new("value", DataType::Utf8, true),
                            ])),
                            true,
                        )))),
                        true,
                    ));
                } else {
                    fields.push(Field::new(
                        attr_name,
                        DataType::Utf8, // All GFF attributes are strings
                        true,           // Attributes can be null
                    ));
                }
            }
            debug!(
                "GFF Schema Mode 2 (Projection): 8 static fields + {} attribute fields = {} columns total",
                attrs.len(),
                8 + attrs.len()
            );
        }
    }

    // Add coordinate system metadata to schema
    let mut metadata = HashMap::new();
    metadata.insert(
        COORDINATE_SYSTEM_METADATA_KEY.to_string(),
        coordinate_system_zero_based.to_string(),
    );
    let schema = Schema::new_with_metadata(fields, metadata);
    Ok(Arc::new(schema))
}

/// Apache DataFusion table provider for GFF/GFF3 bioinformatics files
///
/// Implements the TableProvider trait to enable seamless SQL queries on GFF files.
/// Features include:
/// - Projection-driven schema construction for attribute columns
/// - Filter pushdown: every filter DataFusion can compile is evaluated inside the scan,
///   on the values the scan emits
/// - Region queries through a TBI/CSI index
/// - Support for local and cloud storage (S3, GCS, Azure)
/// - Compressed and uncompressed file handling
#[derive(Clone, Debug)]
pub struct GffTableProvider {
    file_path: String,
    schema: SchemaRef,
    object_storage_options: Option<ObjectStorageOptions>,
    /// If true, output 0-based half-open coordinates; if false, 1-based closed coordinates
    coordinate_system_zero_based: bool,
    /// The TBI/CSI index of a local file, if one was found and is usable
    index: Option<Arc<IndexedScan>>,
    raw_prefilter: bool,
    object_storage_reader: bool,
    counters: Arc<ScanCounters>,
}

impl GffTableProvider {
    /// Creates a new GFF table provider with projection-driven schema construction.
    ///
    /// The schema is built immediately based on the attr_fields parameter from Python:
    /// - None: Creates default schema with nested attributes (9 columns)
    /// - Some(attrs): Creates projection schema with flattened attributes (8 + N columns)
    ///
    /// # Arguments
    ///
    /// * `file_path` - Path to the GFF file
    /// * `attr_fields` - Optional list of attribute fields to include
    /// * `object_storage_options` - Optional cloud storage configuration
    /// * `coordinate_system_zero_based` - If true (default), output 0-based half-open coordinates;
    ///   if false, output 1-based closed coordinates
    pub fn new(
        file_path: String,
        attr_fields: Option<Vec<String>>,
        object_storage_options: Option<ObjectStorageOptions>,
        coordinate_system_zero_based: bool,
    ) -> datafusion::common::Result<Self> {
        // Schema construction based on Python-provided attribute fields
        let schema = determine_schema_on_demand(attr_fields, coordinate_system_zero_based)?;

        // Auto-discover the index of a local BGZF-compressed file. An index that cannot
        // be read, or that names no reference sequence, is not used.
        let index = if is_local(&file_path) {
            discover_gff_index(&file_path).and_then(|(index_path, format)| {
                debug!("Discovered GFF index: {index_path} (format: {format:?})");
                match IndexedScan::open(&index_path) {
                    Ok(index) => Some(Arc::new(index)),
                    Err(error) => {
                        debug!("GFF index is not usable, reading sequentially: {error}");
                        None
                    }
                }
            })
        } else {
            None
        };

        Ok(Self {
            object_storage_reader: !is_local(&file_path),
            file_path,
            schema,
            object_storage_options,
            coordinate_system_zero_based,
            index,
            raw_prefilter: true,
            counters: Arc::new(ScanCounters::default()),
        })
    }

    /// Test switch: turns off the rejection of records on raw bytes. The rows returned
    /// are the same with and without it.
    #[doc(hidden)]
    pub fn with_raw_prefilter(mut self, enabled: bool) -> Self {
        self.raw_prefilter = enabled;
        self
    }

    /// Test switch: reads a local file through the object storage layer, the path a
    /// remote file takes, without its index.
    #[doc(hidden)]
    pub fn with_object_storage_reader(mut self) -> Self {
        self.object_storage_reader = true;
        self.index = None;
        self
    }

    /// What the scans of this provider (and of its clones) did, for tests.
    #[doc(hidden)]
    pub fn scan_counters(&self) -> Arc<ScanCounters> {
        Arc::clone(&self.counters)
    }
}

#[async_trait]
impl TableProvider for GffTableProvider {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> datafusion::common::Result<Vec<TableProviderFilterPushDown>> {
        Ok(classify_filters(filters, &self.schema))
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        _limit: Option<usize>,
    ) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
        let decoder = GffDecoder::new(&self.schema, self.coordinate_system_zero_based);

        // With an index: which regions to read, and which filters they already answer.
        let (read_path, answered) = match &self.index {
            Some(index) => {
                let plan = index.plan(
                    region_filters(filters, &self.schema),
                    self.coordinate_system_zero_based,
                    state.config().target_partitions(),
                );
                debug!(
                    "GFF indexed scan: {} partition(s), {} filter(s) answered by the index",
                    plan.partitions.len(),
                    plan.answered.len()
                );
                (
                    ReadPath::Indexed(Arc::clone(index), plan.partitions),
                    plan.answered,
                )
            }
            None if self.object_storage_reader => (ReadPath::ObjectStorage, Vec::new()),
            None => (ReadPath::Sequential, Vec::new()),
        };

        let filter = ScanFilter::try_new(state, filters, &self.schema, &answered, &decoder)?;
        self.counters.filters_evaluated.store(
            filter
                .as_ref()
                .filter(|filter| filter.removes_rows())
                .map_or(0, ScanFilter::predicate_count),
            Ordering::Relaxed,
        );
        self.counters
            .filters_answered
            .store(answered.len(), Ordering::Relaxed);
        let spec = Arc::new(ScanSpec::new(
            decoder,
            &self.schema,
            projection.map(|projection| projection.as_slice()),
            filter,
            self.raw_prefilter,
            Arc::clone(&self.counters),
        ));
        let projected_schema = Arc::clone(spec.output_schema());

        let partitions = match &read_path {
            // No region to read: an unknown chromosome or a range that holds no record.
            ReadPath::Indexed(_, partitions) if partitions.is_empty() => {
                return Ok(Arc::new(EmptyExec::new(projected_schema)));
            }
            ReadPath::Indexed(_, partitions) => partitions.len(),
            _ => 1,
        };

        Ok(Arc::new(GffExec {
            cache: Arc::new(PlanProperties::new(
                EquivalenceProperties::new(projected_schema.clone()),
                Partitioning::UnknownPartitioning(partitions),
                EmissionType::Final,
                Boundedness::Bounded,
            )),
            file_path: self.file_path.clone(),
            schema: projected_schema,
            projection: projection.cloned(),
            object_storage_options: self.object_storage_options.clone().unwrap_or_default(),
            spec,
            read_path,
        }))
    }
}
