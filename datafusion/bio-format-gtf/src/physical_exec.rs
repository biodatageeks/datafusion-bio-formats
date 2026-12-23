use crate::decoder::GtfDecoder;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{DataFusionError, Result};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties};
use datafusion_bio_format_core::object_storage::ObjectStorageOptions;
use datafusion_bio_format_core::pushdown::{
    IndexedScan, ScanRegion, ScanSpec, indexed_stream, remote_stream, sequential_stream,
};
use log::debug;
use std::fmt::{Debug, Formatter};
use std::sync::Arc;

/// How a scan reads the file.
pub(crate) enum ReadPath {
    /// A local plain, gzip or BGZF file, from the first to the last record.
    Sequential,
    /// Any input, through the object storage layer.
    ObjectStorage,
    /// The regions of a TBI/CSI index, one list per partition.
    Indexed(Arc<IndexedScan>, Vec<Vec<ScanRegion>>),
}

/// The scan of a GTF file: every read path decodes and filters through the shared
/// round driver.
pub struct GtfExec {
    pub(crate) file_path: String,
    /// Projected schema.
    pub(crate) schema: SchemaRef,
    pub(crate) projection: Option<Vec<usize>>,
    pub(crate) cache: Arc<PlanProperties>,
    pub(crate) object_storage_options: ObjectStorageOptions,
    pub(crate) spec: Arc<ScanSpec<GtfDecoder>>,
    pub(crate) read_path: ReadPath,
}

impl Debug for GtfExec {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GtfExec")
            .field("projection", &self.projection)
            .finish()
    }
}

impl DisplayAs for GtfExec {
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
        write!(f, "GtfExec: projection=[{proj_str}]")
    }
}

impl ExecutionPlan for GtfExec {
    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn name(&self) -> &str {
        "GtfExec"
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
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(self)
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        debug!("{}: executing partition={partition}", self.name());
        let batch_size = context.session_config().batch_size();
        let schema = Arc::clone(&self.schema);
        let path = self.file_path.clone();
        let options = self.object_storage_options.clone();
        let spec = Arc::clone(&self.spec);
        Ok(match &self.read_path {
            ReadPath::Indexed(index, partitions) => {
                let regions = partitions.get(partition).cloned().ok_or_else(|| {
                    DataFusionError::Internal(format!("GtfExec has no partition {partition}"))
                })?;
                let stream = indexed_stream(path, Arc::clone(index), regions, spec, batch_size);
                Box::pin(RecordBatchStreamAdapter::new(schema, stream))
            }
            ReadPath::Sequential => Box::pin(RecordBatchStreamAdapter::new(
                schema,
                sequential_stream(path, options, spec, batch_size),
            )),
            ReadPath::ObjectStorage => Box::pin(RecordBatchStreamAdapter::new(
                schema,
                remote_stream(path, options, spec, batch_size),
            )),
        })
    }
}
