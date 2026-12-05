//! Differential check of GFF filter pushdown, through the shared conformance harness.
//!
//! Every predicate here is evaluated twice: once on the GFF table, where the reader may
//! evaluate it while scanning, and once on a fully materialized copy of the same table,
//! where only DataFusion evaluates it. The two answers must be identical.

use datafusion::catalog::TableProvider;
use datafusion::error::Result;
use datafusion::physical_plan::ExecutionPlanProperties;
use datafusion::prelude::*;
use datafusion_bio_format_core::pushdown_conformance::{
    Report, SCAN_TABLE, ScanSetup, check_provider, check_sql_predicates, register,
};
use datafusion_bio_format_gff::table_provider::GffTableProvider;
use std::sync::Arc;

const EDGE_CASES_PLAIN: &str = "tests/fixtures/pushdown_edge_cases.gff3";
const EDGE_CASES_INDEXED: &str = "tests/fixtures/pushdown_edge_cases.gff3.gz";
const MULTI_CHROM_INDEXED: &str = "tests/multi_chrom.gff3.gz";
const MULTI_CHROM_LARGE_INDEXED: &str = "tests/multi_chrom_large.gff3.gz";
const EDGE_CASE_ATTRIBUTES: [&str; 6] = ["ID", "Parent", "Name", "Note", "Dbxref", "note"];

/// The provider under test for one harness setup.
fn gff(
    path: &'static str,
    attr_fields: Option<&'static [&'static str]>,
    zero_based: bool,
) -> impl Fn(&ScanSetup) -> Result<Arc<dyn TableProvider>> + Sync {
    move |setup: &ScanSetup| {
        let provider = GffTableProvider::new(
            path.to_string(),
            attr_fields.map(|names| names.iter().map(|name| name.to_string()).collect()),
            Some(Default::default()),
            zero_based,
        )?;
        Ok(configure(provider, setup))
    }
}

fn configure(provider: GffTableProvider, setup: &ScanSetup) -> Arc<dyn TableProvider> {
    Arc::new(provider.with_raw_prefilter(setup.raw_prefilter))
}

/// Runs the generated predicates on one file in both coordinate systems.
async fn check_file(
    path: &'static str,
    attr_fields: &'static [&'static str],
    partitions: &[usize],
    values_per_column: usize,
) -> Result<Report> {
    let mut report = Report::default();
    for zero_based in [false, true] {
        let label = format!("{path} zero_based={zero_based}");
        let factory = gff(path, Some(attr_fields), zero_based);
        report.merge(check_provider(&label, &factory, partitions, values_per_column).await?);
    }
    Ok(report)
}

#[tokio::test]
async fn edge_cases_local_pushdown_matches_post_scan() -> Result<()> {
    check_file(EDGE_CASES_PLAIN, &EDGE_CASE_ATTRIBUTES, &[1], usize::MAX)
        .await?
        .assert_clean();
    Ok(())
}

#[tokio::test]
async fn edge_cases_indexed_pushdown_matches_post_scan() -> Result<()> {
    check_file(
        EDGE_CASES_INDEXED,
        &EDGE_CASE_ATTRIBUTES,
        &[1, 4],
        usize::MAX,
    )
    .await?
    .assert_clean();
    Ok(())
}

#[tokio::test]
async fn multi_chrom_indexed_pushdown_matches_post_scan() -> Result<()> {
    const ATTRIBUTES: [&str; 5] = ["ID", "Parent", "gene_id", "gene_name", "exon_number"];
    check_file(MULTI_CHROM_INDEXED, &ATTRIBUTES, &[1, 4], 6)
        .await?
        .assert_clean();
    Ok(())
}

#[tokio::test]
async fn multi_chrom_large_split_regions_match_post_scan() -> Result<()> {
    // Large enough for the partition balancer to split a chromosome into sub-regions.
    check_file(MULTI_CHROM_LARGE_INDEXED, &["ID"], &[1, 8], 4)
        .await?
        .assert_clean();
    Ok(())
}

/// Predicates written as SQL text, so that literals take the types and casts the SQL
/// planner gives them (integers arrive as Int64, decimals as Float64).
#[tokio::test]
async fn sql_predicates_match_post_scan() -> Result<()> {
    let predicates = [
        "start IN (1, 50, 300, 900)",
        "start IN (0, 49, 299, 899)",
        "start NOT IN (1, 50, 300, 900)",
        "\"end\" IN (200, 450, 1200, 5000)",
        "score IN (0.5, 0.9, 100, 7)",
        "score NOT IN (0.5, 0.9, 100, 7)",
        "score = 0.5",
        "score >= 0.9",
        "phase IN (0, 1, 2, 3)",
        "phase NOT IN (0, 3, 4, 5)",
        "\"Note\" IN ('a', 'b', 'x;y=z', '')",
        "\"Note\" = '100% identity, curated'",
        "\"Name\" <> 'A'",
        "chrom IN ('chr1', 'chr2', 'chrX', 'nope')",
        "chrom = 'nope'",
        "chrom = 'chr1' AND start BETWEEN 1 AND 300",
        "chrom = 'chr1' AND \"end\" >= 16385",
        "chrom = 'chr1' AND start >= 0",
        "chrom = 'chr1' AND start >= 5000000000",
        "chrom = 'chr1' AND start = 0",
        "chrom = 'chr1' AND start <= 0",
        "chrom = 'chr1' AND start < 1",
        "chrom = 'chr1' AND \"end\" <= 0",
        "chrom = 'chr1' AND \"end\" < 1",
        "start <= 0",
        "\"end\" < 1",
    ];
    let mut report = Report::default();
    for path in [EDGE_CASES_PLAIN, EDGE_CASES_INDEXED] {
        for zero_based in [false, true] {
            let label = format!("{path} zero_based={zero_based}");
            let factory = gff(path, Some(&EDGE_CASE_ATTRIBUTES), zero_based);
            report.merge(check_sql_predicates(&label, &factory, 1, &predicates).await?);
        }
    }
    report.assert_clean();
    Ok(())
}

#[tokio::test]
async fn last_base_of_a_tabix_index_matches_post_scan() -> Result<()> {
    // 2^29 is one past the largest bound a tabix query accepts, yet a file can hold it.
    check_file(
        "tests/fixtures/last_base.gff3.gz",
        &["ID"],
        &[1],
        usize::MAX,
    )
    .await?
    .assert_clean();
    Ok(())
}

#[tokio::test]
async fn nan_and_zero_scores_match_post_scan() -> Result<()> {
    // DataFusion orders floats totally: NaN and -NaN differ, and so do 0 and -0.
    let factory = gff("tests/fixtures/nan_scores.gff3", Some(&["ID"]), true);
    check_provider("nan_scores", &factory, &[1], usize::MAX)
        .await?
        .assert_clean();
    Ok(())
}

#[tokio::test]
async fn csi_index_is_used_and_matches_post_scan() -> Result<()> {
    let factory = gff(
        "tests/fixtures/multi_chrom_csi.gff3.gz",
        Some(&["ID"]),
        true,
    );
    let setup = ScanSetup {
        target_partitions: 4,
        raw_prefilter: true,
    };
    let ctx = register(&factory, setup).await?;
    let plan = ctx.table(SCAN_TABLE).await?.create_physical_plan().await?;
    // A sequential read is one partition; an indexed read has one region per chromosome.
    assert!(
        plan.output_partitioning().partition_count() > 1,
        "the CSI index was not used"
    );
    check_provider("multi_chrom_csi", &factory, &[4], 3)
        .await?
        .assert_clean();
    Ok(())
}

#[tokio::test]
async fn csi_splits_a_single_large_contig_and_matches_post_scan() -> Result<()> {
    // One chromosome over many bins: splitting it needs the size estimates of the CSI.
    let factory = gff(
        "tests/fixtures/single_contig_csi.gff3.gz",
        Some(&["ID"]),
        true,
    );
    let setup = ScanSetup {
        target_partitions: 4,
        raw_prefilter: true,
    };
    let ctx = register(&factory, setup).await?;
    let plan = ctx.table(SCAN_TABLE).await?.create_physical_plan().await?;
    assert_eq!(plan.output_partitioning().partition_count(), 4);
    assert_eq!(ctx.table(SCAN_TABLE).await?.count().await?, 20_000);
    // The harness also compares the split scan row for row with a one-partition scan.
    check_provider("single_contig_csi", &factory, &[4], 2)
        .await?
        .assert_clean();
    Ok(())
}

#[tokio::test]
async fn coordinate_beyond_u32_is_an_error_on_indexed_gff() {
    // The file holds a feature at 4294967296-4294967300; the columns are UInt32. Reading
    // it must fail, not emit 0.
    let read = async {
        let ctx = SessionContext::new();
        let factory = gff(
            "tests/fixtures/beyond_u32_csi.gff3.gz",
            Some(&["ID"]),
            false,
        );
        let setup = ScanSetup {
            target_partitions: 1,
            raw_prefilter: true,
        };
        ctx.register_table("gff", factory(&setup)?)?;
        ctx.sql("SELECT * FROM gff").await?.collect().await
    };
    let error = read
        .await
        .expect_err("a coordinate past u32::MAX must not be emitted");
    assert!(error.to_string().contains("out of range"), "{error}");
}

#[tokio::test]
async fn out_of_range_end_fails_only_queries_that_can_return_it() -> Result<()> {
    // chr1:1-4294967300 (ID=long) overlaps chr1:1000-1001 (ID=short); the long feature's
    // end does not fit the UInt32 column. The provider is registered on its own, because
    // reading the whole table fails on the long feature.
    let factory = gff(
        "tests/fixtures/overlap_beyond_u32_csi.gff3.gz",
        Some(&["ID"]),
        false,
    );
    for target_partitions in [1, 4] {
        let ctx = SessionContext::new_with_config(
            SessionConfig::new().with_target_partitions(target_partitions),
        );
        let setup = ScanSetup {
            target_partitions,
            raw_prefilter: true,
        };
        ctx.register_table("gff", factory(&setup)?)?;
        let query = |predicate: &str| {
            format!(r#"SELECT "ID" FROM gff WHERE chrom = 'chr1' AND {predicate}"#)
        };
        for predicate in ["start = 1000", r#""end" = 1001"#, r#""end" <= 2000"#] {
            let batches = ctx.sql(&query(predicate)).await?.collect().await?;
            let rows: usize = batches.iter().map(|batch| batch.num_rows()).sum();
            assert_eq!(rows, 1, "{predicate} at {target_partitions} partitions");
        }
        // A query that can return the long feature still reports the overflow.
        for predicate in ["start = 1", r#""end" >= 2000"#] {
            let error = ctx
                .sql(&query(predicate))
                .await?
                .collect()
                .await
                .expect_err(predicate);
            assert!(error.to_string().contains("out of range"), "{error}");
        }
    }
    Ok(())
}
