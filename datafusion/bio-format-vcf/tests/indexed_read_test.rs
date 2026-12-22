//! Integration tests for index-based predicate pushdown with VCF data.
//!
//! Tests verify that VCF files with TBI indexes correctly:
//! - Partition variants by genomic region (contig)
//! - Push down chromosome and position filters via TBI index
//! - Apply record-level filters (e.g., quality score)
//! - Produce correct results compared to full-scan queries
//!
//! Uses multi_chrom.vcf.gz: 1000 variants across 21(500), 22(500).

use datafusion::arrow::array::{Array, Int64Array, UInt64Array};
use datafusion::catalog::TableProvider;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::prelude::*;
use datafusion_bio_format_core::metadata::VCF_CONTIGS_INDEXED_KEY;
use datafusion_bio_format_vcf::table_provider::VcfTableProvider;
use std::collections::HashSet;
use std::sync::Arc;

/// Helper: execute a SQL query and return total row count across all batches.
async fn count_rows(ctx: &SessionContext, sql: &str) -> u64 {
    let df = ctx.sql(sql).await.expect("SQL execution failed");
    let batches = df.collect().await.expect("collect failed");
    batches.iter().map(|b| b.num_rows() as u64).sum()
}

/// Helper: execute a SQL COUNT query and return the scalar count value.
async fn count_value(ctx: &SessionContext, sql: &str) -> u64 {
    let df = ctx.sql(sql).await.expect("SQL execution failed");
    let batches = df.collect().await.expect("collect failed");
    assert_eq!(batches.len(), 1, "COUNT query should produce one batch");
    assert_eq!(
        batches[0].num_rows(),
        1,
        "COUNT query should produce one row"
    );
    let count_column = batches[0].column(0);
    if let Some(values) = count_column.as_any().downcast_ref::<UInt64Array>() {
        values.value(0)
    } else if let Some(values) = count_column.as_any().downcast_ref::<Int64Array>() {
        values.value(0) as u64
    } else {
        panic!(
            "expected integer COUNT column, got {:?}",
            count_column.data_type()
        );
    }
}

/// Helper: collect distinct chrom values from a query result.
async fn collect_distinct_chroms(ctx: &SessionContext, sql: &str) -> HashSet<String> {
    let df = ctx.sql(sql).await.expect("SQL execution failed");
    let batches = df.collect().await.expect("collect failed");
    let mut chroms = HashSet::new();
    for batch in &batches {
        let col = batch
            .column(0)
            .as_any()
            .downcast_ref::<datafusion::arrow::array::StringArray>()
            .expect("expected StringArray for chrom column");
        for i in 0..col.len() {
            if !col.is_null(i) {
                chroms.insert(col.value(i).to_string());
            }
        }
    }
    chroms
}

/// Create a session context with the multi_chrom.vcf.gz test file registered.
async fn setup_vcf_ctx() -> datafusion::error::Result<SessionContext> {
    let ctx = SessionContext::new();
    let provider = VcfTableProvider::new(
        "tests/multi_chrom.vcf.gz".to_string(),
        None, // info_fields
        None, // format_fields
        None, // object_storage_options
        true, // zero-based coordinates
    )?;
    ctx.register_table("vcf", Arc::new(provider))?;
    Ok(ctx)
}

/// Create a VCF context with INFO columns explicitly disabled, matching info_fields=[].
async fn setup_vcf_ctx_without_info_fields() -> datafusion::error::Result<SessionContext> {
    let ctx = SessionContext::new();
    let provider = VcfTableProvider::new(
        "tests/multi_chrom.vcf.gz".to_string(),
        Some(Vec::new()),
        None,
        None,
        false, // 1-based coordinates: matches VCF POS directly.
    )?;
    ctx.register_table("vcf_no_info", Arc::new(provider))?;
    Ok(ctx)
}

/// Test: single chromosome filter via TBI index pushdown.
#[tokio::test]
async fn test_vcf_single_region_query() -> datafusion::error::Result<()> {
    let ctx = setup_vcf_ctx().await?;

    let chroms =
        collect_distinct_chroms(&ctx, "SELECT DISTINCT chrom FROM vcf WHERE chrom = '21'").await;

    assert_eq!(chroms.len(), 1);
    assert!(chroms.contains("21"));

    let count = count_rows(&ctx, "SELECT chrom FROM vcf WHERE chrom = '21'").await;
    assert_eq!(count, 500, "Expected 500 variants on chr 21");

    Ok(())
}

/// Test: multi-chromosome filter via index pushdown.
#[tokio::test]
async fn test_vcf_multi_chromosome_query() -> datafusion::error::Result<()> {
    let ctx = setup_vcf_ctx().await?;

    let chroms = collect_distinct_chroms(
        &ctx,
        "SELECT DISTINCT chrom FROM vcf WHERE chrom IN ('21', '22')",
    )
    .await;

    assert!(chroms.contains("21"), "Expected 21 in results: {chroms:?}");
    assert!(chroms.contains("22"), "Expected 22 in results: {chroms:?}");

    let count = count_rows(&ctx, "SELECT chrom FROM vcf WHERE chrom IN ('21', '22')").await;
    assert_eq!(count, 500 + 500, "Expected 1000 variants on chr 21 + 22");

    Ok(())
}

/// Test: full scan without chromosome filter.
#[tokio::test]
async fn test_vcf_full_scan_total_count() -> datafusion::error::Result<()> {
    let ctx = setup_vcf_ctx().await?;

    let total = count_rows(&ctx, "SELECT chrom FROM vcf").await;
    assert_eq!(total, 1000, "Expected 1000 total variants in full scan");

    let chr21 = count_rows(&ctx, "SELECT chrom FROM vcf WHERE chrom = '21'").await;
    let chr22 = count_rows(&ctx, "SELECT chrom FROM vcf WHERE chrom = '22'").await;

    assert_eq!(
        total,
        chr21 + chr22,
        "Full scan total ({total}) should equal sum of per-chrom counts (21={chr21}, 22={chr22})"
    );

    Ok(())
}

/// Test: record-level filter (quality score).
#[tokio::test]
async fn test_vcf_record_level_filter() -> datafusion::error::Result<()> {
    let ctx = setup_vcf_ctx().await?;

    let total = count_rows(&ctx, "SELECT chrom FROM vcf").await;
    let filtered = count_rows(&ctx, "SELECT chrom FROM vcf WHERE qual >= 50").await;

    assert!(filtered > 0, "Expected some variants with quality >= 50");
    assert!(
        filtered < total,
        "Filtered count ({filtered}) should be < total ({total})"
    );

    Ok(())
}

/// Test: combined genomic region + record-level filter.
#[tokio::test]
async fn test_vcf_combined_filters() -> datafusion::error::Result<()> {
    let ctx = setup_vcf_ctx().await?;

    let chr21_total = count_rows(&ctx, "SELECT chrom FROM vcf WHERE chrom = '21'").await;
    let combined = count_rows(
        &ctx,
        "SELECT chrom FROM vcf WHERE chrom = '21' AND qual >= 50",
    )
    .await;

    assert!(
        combined > 0,
        "Expected some variants matching combined filter"
    );
    assert!(
        combined <= chr21_total,
        "Combined filter count ({combined}) should be <= chr21 total ({chr21_total})"
    );

    Ok(())
}

/// Test: genomic region with position bounds.
#[tokio::test]
async fn test_vcf_region_with_positions() -> datafusion::error::Result<()> {
    let ctx = setup_vcf_ctx().await?;

    let chr21_total = count_rows(&ctx, "SELECT chrom FROM vcf WHERE chrom = '21'").await;

    let region_count = count_rows(
        &ctx,
        "SELECT chrom FROM vcf WHERE chrom = '21' AND start >= 5009999 AND start <= 5029999",
    )
    .await;

    assert!(
        region_count > 0,
        "Expected variants in the specified region"
    );
    assert!(
        region_count < chr21_total,
        "Region count ({region_count}) should be < chr21 total ({chr21_total})"
    );

    Ok(())
}

/// Test: exact start equality with info_fields=[] uses a bounded indexed region.
#[tokio::test]
async fn test_vcf_exact_start_count_with_no_info_fields() -> datafusion::error::Result<()> {
    let ctx = setup_vcf_ctx_without_info_fields().await?;

    // multi_chrom.vcf.gz has one generated variant at 21:5000100.
    let count = count_value(
        &ctx,
        "SELECT COUNT(*) FROM vcf_no_info WHERE chrom = '21' AND start = 5000100",
    )
    .await;

    assert_eq!(count, 1, "Expected exactly one variant at 21:5000100");

    Ok(())
}

/// Test: contradictory start predicates return no rows instead of producing an invalid region.
#[tokio::test]
async fn test_vcf_contradictory_exact_start_count_with_no_info_fields()
-> datafusion::error::Result<()> {
    let ctx = setup_vcf_ctx_without_info_fields().await?;

    let count = count_value(
        &ctx,
        "SELECT COUNT(*) FROM vcf_no_info WHERE chrom = '21' AND start = 5000100 AND start > 5000100",
    )
    .await;

    assert_eq!(
        count, 0,
        "Contradictory start predicates should match no variants"
    );

    Ok(())
}

/// Test: contradictory genomic bounds use an empty plan, not a full indexed scan.
#[tokio::test]
async fn test_vcf_contradictory_bounds_use_empty_plan() -> datafusion::error::Result<()> {
    let ctx = SessionContext::new();
    let state = ctx.state();
    let provider = VcfTableProvider::new(
        "tests/multi_chrom.vcf.gz".to_string(),
        Some(Vec::new()),
        None,
        None,
        false,
    )?;
    let filters = vec![
        col("chrom").eq(lit("21")),
        col("start").eq(lit(5000100u32)),
        col("start").gt(lit(5000100u32)),
    ];

    let plan = provider.scan(&state, None, &filters, None).await?;

    assert!(
        plan.is::<datafusion::physical_plan::empty::EmptyExec>(),
        "contradictory genomic bounds should produce an empty plan instead of a full indexed scan"
    );

    Ok(())
}

/// Test: correctness of indexed vs full scan results.
#[tokio::test]
async fn test_vcf_indexed_correctness() -> datafusion::error::Result<()> {
    let ctx = setup_vcf_ctx().await?;

    let indexed_count = count_rows(&ctx, "SELECT chrom FROM vcf WHERE chrom = '21'").await;

    let df = ctx.sql("SELECT chrom FROM vcf").await?;
    let batches = df.collect().await?;
    let mut manual_count: u64 = 0;
    for batch in &batches {
        let col = batch
            .column(0)
            .as_any()
            .downcast_ref::<datafusion::arrow::array::StringArray>()
            .expect("expected StringArray");
        for i in 0..col.len() {
            if !col.is_null(i) && col.value(i) == "21" {
                manual_count += 1;
            }
        }
    }

    assert_eq!(
        indexed_count, manual_count,
        "Indexed chr21 count ({indexed_count}) should equal manual count from full scan ({manual_count})"
    );

    Ok(())
}

/// Test: schema metadata contains bio.vcf.contigs.indexed with TBI-derived contigs.
#[tokio::test]
async fn test_vcf_contigs_indexed_metadata() -> datafusion::error::Result<()> {
    let provider = VcfTableProvider::new(
        "tests/multi_chrom.vcf.gz".to_string(),
        None,
        None,
        None,
        true,
    )?;

    let schema = provider.schema();
    let metadata = schema.metadata();

    // The indexed contigs key must be present when a TBI index exists
    let indexed_json = metadata
        .get(VCF_CONTIGS_INDEXED_KEY)
        .expect("bio.vcf.contigs.indexed should be present when TBI index exists");

    let indexed_contigs: Vec<String> =
        serde_json::from_str(indexed_json).expect("should be a valid JSON array of strings");

    // multi_chrom.vcf.gz has data on chromosomes 21 and 22
    assert_eq!(
        indexed_contigs.len(),
        2,
        "Expected 2 indexed contigs, got: {indexed_contigs:?}"
    );
    assert!(
        indexed_contigs.contains(&"21".to_string()),
        "Expected '21' in indexed contigs: {indexed_contigs:?}"
    );
    assert!(
        indexed_contigs.contains(&"22".to_string()),
        "Expected '22' in indexed contigs: {indexed_contigs:?}"
    );

    Ok(())
}

/// Test: bio.vcf.contigs.indexed is absent when no TBI index is available.
#[tokio::test]
async fn test_vcf_contigs_indexed_absent_without_index() -> datafusion::error::Result<()> {
    // Use a plain (uncompressed) VCF that has no TBI index
    let provider = VcfTableProvider::new(
        "tests/head_106667_tail_6.vcf".to_string(),
        None,
        None,
        None,
        true,
    )?;

    let schema = provider.schema();
    let metadata = schema.metadata();

    assert!(
        !metadata.contains_key(VCF_CONTIGS_INDEXED_KEY),
        "bio.vcf.contigs.indexed should NOT be present without an index"
    );

    Ok(())
}

/// Test: bio.vcf.contigs.indexed is populated from a CSI index.
#[tokio::test]
async fn test_vcf_contigs_indexed_metadata_csi() -> datafusion::error::Result<()> {
    // multi_chrom_csi.vcf.gz has only a .csi index (no .tbi)
    let provider = VcfTableProvider::new(
        "tests/multi_chrom_csi.vcf.gz".to_string(),
        None,
        None,
        None,
        true,
    )?;

    let schema = provider.schema();
    let metadata = schema.metadata();

    let indexed_json = metadata
        .get(VCF_CONTIGS_INDEXED_KEY)
        .expect("bio.vcf.contigs.indexed should be present when CSI index exists");

    let indexed_contigs: Vec<String> =
        serde_json::from_str(indexed_json).expect("should be a valid JSON array of strings");

    assert_eq!(
        indexed_contigs.len(),
        2,
        "Expected 2 indexed contigs from CSI, got: {indexed_contigs:?}"
    );
    assert!(
        indexed_contigs.contains(&"21".to_string()),
        "Expected '21' in CSI-indexed contigs: {indexed_contigs:?}"
    );
    assert!(
        indexed_contigs.contains(&"22".to_string()),
        "Expected '22' in CSI-indexed contigs: {indexed_contigs:?}"
    );

    Ok(())
}

/// Output partitions of the VCFExec node in a query's physical plan. An indexed scan of a
/// bgzipped VCF is split by index regions; without a usable index it is one sequential partition.
async fn vcf_scan_partitions(ctx: &SessionContext, sql: &str) -> datafusion::error::Result<usize> {
    fn find(plan: &Arc<dyn ExecutionPlan>) -> Option<usize> {
        if plan.name() == "VCFExec" {
            return Some(plan.properties().output_partitioning().partition_count());
        }
        plan.children().into_iter().find_map(find)
    }
    let plan = ctx.sql(sql).await?.create_physical_plan().await?;
    Ok(find(&plan).expect("VCFExec in plan"))
}

async fn register_vcf(
    ctx: &SessionContext,
    name: &str,
    path: &str,
) -> datafusion::error::Result<()> {
    let provider = VcfTableProvider::new(path.to_string(), Some(Vec::new()), None, None, false)?;
    ctx.register_table(name, Arc::new(provider))?;
    Ok(())
}

/// Test: a VCF with only a `.csi` sidecar gets an indexed scan whose results match the
/// TBI-indexed copy of the same file (regression: CSI was discovered but read as TBI,
/// so every indexed scan on a CSI-only VCF failed).
#[tokio::test]
async fn test_vcf_csi_only_indexed_scan_matches_tbi() -> datafusion::error::Result<()> {
    for target in [1usize, 4, 8] {
        let ctx =
            SessionContext::new_with_config(SessionConfig::new().with_target_partitions(target));
        register_vcf(&ctx, "tbi", "tests/multi_chrom.vcf.gz").await?;
        register_vcf(&ctx, "csi", "tests/multi_chrom_csi.vcf.gz").await?;

        // The CSI-only copy must take the same indexed path as the TBI copy of the same file.
        for sql in ["chrom = '21'", "chrom IN ('21', '22')"] {
            let tbi =
                vcf_scan_partitions(&ctx, &format!("SELECT count(*) FROM tbi WHERE {sql}")).await?;
            let csi =
                vcf_scan_partitions(&ctx, &format!("SELECT count(*) FROM csi WHERE {sql}")).await?;
            assert_eq!(
                csi, tbi,
                "CSI vs TBI scan partitions for `{sql}` at target={target}"
            );
        }

        for predicate in [
            "chrom = '21'",
            "chrom = '22'",
            "chrom IN ('21', '22')",
            "chrom = '21' AND start BETWEEN 1 AND 30000000",
            "chrom = '22' AND start >= 20000000",
        ] {
            let tbi =
                count_value(&ctx, &format!("SELECT count(*) FROM tbi WHERE {predicate}")).await;
            let csi =
                count_value(&ctx, &format!("SELECT count(*) FROM csi WHERE {predicate}")).await;
            assert_eq!(
                csi, tbi,
                "CSI vs TBI count for `{predicate}` at target={target}"
            );
        }
        assert_eq!(count_value(&ctx, "SELECT count(*) FROM csi").await, 1000);
    }
    Ok(())
}

/// Test: a CSI with a non-default `min_shift` (bcftools index -c -m 12) splits a bounded
/// region across partitions with the correct leaf-bin geometry and an exact count.
#[tokio::test]
async fn test_vcf_csi_min_shift_12_bounded_region_split() -> datafusion::error::Result<()> {
    let dir = tempfile::tempdir().expect("tempdir");
    let vcf = dir.path().join("large.vcf.gz");
    std::fs::copy("tests/multi_chrom_large.vcf.gz", &vcf).expect("copy vcf");
    std::fs::copy(
        "tests/data/multi_chrom_large.m12.vcf.gz.csi",
        dir.path().join("large.vcf.gz.csi"),
    )
    .expect("copy csi");
    let vcf = vcf.to_string_lossy().into_owned();

    let ctx = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(8));
    register_vcf(&ctx, "csi", &vcf).await?;
    register_vcf(&ctx, "tbi", "tests/multi_chrom_large.vcf.gz").await?;

    let sql = "SELECT count(*) FROM csi WHERE chrom = '21' AND start BETWEEN 5100000 AND 5200000";
    let csi_parts = vcf_scan_partitions(&ctx, sql).await?;
    let tbi_parts = vcf_scan_partitions(&ctx, &sql.replace("FROM csi", "FROM tbi")).await?;
    assert!(
        csi_parts > 1,
        "bounded region should be split across partitions, got {csi_parts}"
    );
    assert_eq!(
        csi_parts, tbi_parts,
        "CSI(m=12) and TBI should split the bounded region alike"
    );
    assert_eq!(count_value(&ctx, sql).await, 1001);

    for predicate in ["chrom = '21'", "chrom = '22' AND start <= 30000000", "TRUE"] {
        let tbi = count_value(&ctx, &format!("SELECT count(*) FROM tbi WHERE {predicate}")).await;
        let csi = count_value(&ctx, &format!("SELECT count(*) FROM csi WHERE {predicate}")).await;
        assert_eq!(csi, tbi, "CSI(m=12) vs TBI count for `{predicate}`");
    }
    Ok(())
}

/// Copy a VCF and an index into a temp dir as `x.vcf.gz` + `x.vcf.gz.<ext>`.
fn vcf_with_index_as(vcf: &str, index: &str, ext: &str) -> (tempfile::TempDir, String) {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("x.vcf.gz");
    std::fs::copy(vcf, &path).expect("copy vcf");
    std::fs::copy(index, dir.path().join(format!("x.vcf.gz.{ext}"))).expect("copy index");
    (dir, path.to_string_lossy().into_owned())
}

/// Test: an index whose extension names the other format still works (fallback in both
/// directions) and gives the same counts as the correctly named index.
#[tokio::test]
async fn test_vcf_index_format_fallback_both_directions() -> datafusion::error::Result<()> {
    let cases = [
        (
            "tests/multi_chrom_csi.vcf.gz",
            "tests/multi_chrom_csi.vcf.gz.csi",
            "tbi",
        ),
        (
            "tests/multi_chrom.vcf.gz",
            "tests/multi_chrom.vcf.gz.tbi",
            "csi",
        ),
    ];
    for (vcf, index, ext) in cases {
        let (_dir, path) = vcf_with_index_as(vcf, index, ext);
        for target in [1usize, 4] {
            let ctx = SessionContext::new_with_config(
                SessionConfig::new().with_target_partitions(target),
            );
            register_vcf(&ctx, "v", &path).await?;
            assert_eq!(
                count_value(&ctx, "SELECT count(*) FROM v").await,
                1000,
                "{index} as .{ext}"
            );
            assert_eq!(
                count_value(&ctx, "SELECT count(*) FROM v WHERE chrom = '22'").await,
                500,
                "{index} as .{ext}, region"
            );
        }
    }
    Ok(())
}

/// Test: planning uses the same index detection as the reader. The header declares only
/// contig 21, the records and the CSI index cover 21 and 22, and the CSI is stored under a
/// `.tbi` name: a full count must still include chromosome 22 (regression: planning read the
/// index as TBI, failed, kept only the header contigs and silently dropped 500 rows).
#[tokio::test]
async fn test_vcf_planning_contigs_from_index_under_other_name() -> datafusion::error::Result<()> {
    let (_dir, path) = vcf_with_index_as(
        "tests/data/header_contig21_only.vcf.gz",
        "tests/data/header_contig21_only.vcf.gz.csi",
        "tbi",
    );
    for target in [1usize, 4] {
        let ctx =
            SessionContext::new_with_config(SessionConfig::new().with_target_partitions(target));
        register_vcf(&ctx, "v", &path).await?;
        assert_eq!(
            count_value(&ctx, "SELECT count(*) FROM v").await,
            1000,
            "target={target}"
        );
        assert_eq!(
            count_value(&ctx, "SELECT count(*) FROM v WHERE chrom = '22'").await,
            500,
            "target={target}"
        );
    }
    Ok(())
}
