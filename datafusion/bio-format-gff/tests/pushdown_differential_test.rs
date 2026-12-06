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
        // A column read by two filter stages is decoded once.
        "start >= 50 AND (start <= 300 OR \"Note\" = 'a,b')",
        "type <> 'gene' AND (type = 'exon' OR \"ID\" = 'c1') AND score > 0.4",
        "chrom = 'chr1' AND \"end\" > 200 AND (\"end\" < 5000 OR \"Name\" IS NOT NULL)",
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
        // Next to a filter the scan does not evaluate (`abs`) the index selects no
        // region, and the feature is read: the plain filter still shows the query does
        // not return it.
        let rows = ctx
            .sql("SELECT * FROM gff WHERE chrom = 'chr1' AND \"end\" <= 1000 AND abs(start) > 0")
            .await?
            .collect()
            .await?;
        assert_eq!(rows.iter().map(|batch| batch.num_rows()).sum::<usize>(), 1);
        let error = ctx
            .sql("SELECT * FROM gff WHERE chrom = 'chr1' AND abs(start) > 0")
            .await?
            .collect()
            .await
            .expect_err("the query returns the feature");
        assert!(error.to_string().contains("out of range"), "{error}");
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

/// Partitions of an unfiltered scan at four target partitions: one when the file is read
/// sequentially, several when its three chromosomes are read through an index.
async fn scan_partitions(
    factory: &(dyn Fn(&ScanSetup) -> Result<Arc<dyn TableProvider>> + Sync),
) -> Result<usize> {
    let setup = ScanSetup {
        target_partitions: 4,
        raw_prefilter: true,
    };
    let ctx = register(factory, setup).await?;
    let plan = ctx.table(SCAN_TABLE).await?.create_physical_plan().await?;
    Ok(plan.output_partitioning().partition_count())
}

#[tokio::test]
async fn csi_without_contig_dictionary_matches_post_scan() -> Result<()> {
    // The CSI holds the bins but no chromosome names, so the file is read sequentially.
    let path = "tests/fixtures/multi_chrom_no_dictionary.gff3.gz";
    assert_eq!(scan_partitions(&gff(path, Some(&["ID"]), false)).await?, 1);
    check_file(path, &["ID"], &[1], 3).await?.assert_clean();
    Ok(())
}

/// A copy of the multi-chromosome fixture in `dir`, next to the given index files.
/// `None` copies the index of the fixture, `Some(bytes)` writes those bytes instead.
fn copy_with_indexes(dir: &std::path::Path, indexes: &[(&str, Option<&[u8]>)]) -> String {
    let data = dir.join("multi_chrom.gff3.gz");
    std::fs::copy(MULTI_CHROM_INDEXED, &data).unwrap();
    for (suffix, bytes) in indexes {
        let target = dir.join(format!("multi_chrom.gff3.gz.{suffix}"));
        match (bytes, *suffix) {
            (Some(bytes), _) => std::fs::write(target, bytes).unwrap(),
            (None, "csi") => {
                // The CSI of the same data is kept next to its own copy of the file.
                std::fs::copy("tests/fixtures/multi_chrom_csi.gff3.gz.csi", target).unwrap();
            }
            (None, _) => {
                std::fs::copy(format!("{MULTI_CHROM_INDEXED}.{suffix}"), target).unwrap();
            }
        }
    }
    data.to_string_lossy().into_owned()
}

fn gff_at(path: String) -> impl Fn(&ScanSetup) -> Result<Arc<dyn TableProvider>> + Sync {
    move |setup: &ScanSetup| {
        let provider = GffTableProvider::new(
            path.clone(),
            Some(vec!["ID".to_string(), "gene_name".to_string()]),
            Some(Default::default()),
            false,
        )?;
        Ok(configure(provider, setup))
    }
}

#[tokio::test]
async fn the_tbi_is_read_when_the_csi_next_to_it_is_unreadable() -> Result<()> {
    // Index discovery prefers the TBI: were the CSI opened, the scan would fall back to
    // one sequential partition.
    let dir = tempfile::tempdir()?;
    let path = copy_with_indexes(dir.path(), &[("tbi", None), ("csi", Some(b"not an index"))]);
    assert!(scan_partitions(&gff_at(path)).await? > 1);
    // Both indexes readable: the scan is indexed and returns the rows of the file.
    let dir = tempfile::tempdir()?;
    let path = copy_with_indexes(dir.path(), &[("tbi", None), ("csi", None)]);
    assert!(scan_partitions(&gff_at(path)).await? > 1);
    Ok(())
}

#[tokio::test]
async fn an_unreadable_index_falls_back_to_a_sequential_read() -> Result<()> {
    let predicates = [
        "chrom = 'chr1'",
        "chrom = 'chr1' AND start BETWEEN 999 AND 3500",
        "chrom IN ('chr2', 'chrX', 'nope')",
        "chrom = 'nope'",
        "type = 'exon' AND strand = '-'",
    ];
    let indexed = register(
        &gff_at(MULTI_CHROM_INDEXED.to_string()),
        ScanSetup {
            target_partitions: 4,
            raw_prefilter: true,
        },
    )
    .await?;
    let expected = indexed.table(SCAN_TABLE).await?.count().await?;
    assert!(expected > 0);
    for suffix in ["tbi", "csi"] {
        let dir = tempfile::tempdir()?;
        let path = copy_with_indexes(dir.path(), &[(suffix, Some(b"not an index"))]);
        let factory = gff_at(path);
        assert_eq!(scan_partitions(&factory).await?, 1, "{suffix}");
        let setup = ScanSetup {
            target_partitions: 4,
            raw_prefilter: true,
        };
        let ctx = register(&factory, setup).await?;
        assert_eq!(
            ctx.table(SCAN_TABLE).await?.count().await?,
            expected,
            "{suffix}"
        );
        check_sql_predicates(suffix, &factory, 4, &predicates)
            .await?
            .assert_clean();
    }
    Ok(())
}
