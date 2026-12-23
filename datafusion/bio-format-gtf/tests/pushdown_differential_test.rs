//! Differential check of GTF filter pushdown, through the shared conformance harness.
//!
//! Every predicate here is evaluated twice: once on the GTF table, where the reader may
//! evaluate it while scanning, and once on a fully materialized copy of the same table,
//! where only DataFusion evaluates it. The two answers must be identical.

use datafusion::arrow::util::pretty::pretty_format_batches;
use datafusion::catalog::TableProvider;
use datafusion::error::Result;
use datafusion::physical_plan::ExecutionPlanProperties;
use datafusion::prelude::*;
use datafusion_bio_format_core::pushdown_conformance::{
    ProviderFactory, Report, SCAN_TABLE, ScanSetup, check_provider, check_sql_predicates, register,
};
use datafusion_bio_format_gtf::table_provider::GtfTableProvider;
use std::sync::Arc;

const MULTI_TAG_PLAIN: &str = "tests/gencode_multi_tag.gtf";
const SMALL_PLAIN: &str = "tests/test.gtf";
const MULTI_CHROM_INDEXED: &str = "tests/multi_chrom.gtf.gz";
const EDGE_CASES_PLAIN: &str = "tests/pushdown_edge_cases.gtf";
const EDGE_CASES_INDEXED: &str = "tests/pushdown_edge_cases.gtf.gz";
const MULTI_CHROM_LARGE_INDEXED: &str = "tests/multi_chrom_large.gtf.gz";
const ATTRIBUTES: [&str; 5] = ["gene_id", "transcript_id", "gene_name", "tag", "level"];
/// `tag` and `gene_name` repeat within a record, `note` and `Note` differ only in case,
/// and `level` and `exon_number` are written without quotes.
const EDGE_CASE_ATTRIBUTES: [&str; 8] = [
    "gene_id",
    "transcript_id",
    "gene_name",
    "tag",
    "note",
    "Note",
    "level",
    "exon_number",
];

/// The provider under test for one harness setup.
fn gtf(
    path: &'static str,
    zero_based: bool,
) -> impl Fn(&ScanSetup) -> Result<Arc<dyn TableProvider>> + Sync {
    gtf_with(path, &ATTRIBUTES, zero_based)
}

fn gtf_with(
    path: &'static str,
    attr_fields: &'static [&'static str],
    zero_based: bool,
) -> impl Fn(&ScanSetup) -> Result<Arc<dyn TableProvider>> + Sync {
    move |setup: &ScanSetup| {
        let provider = GtfTableProvider::new(
            path.to_string(),
            Some(attr_fields.iter().map(|name| name.to_string()).collect()),
            Some(Default::default()),
            zero_based,
        )?;
        Ok(configure(provider, setup))
    }
}

fn configure(provider: GtfTableProvider, setup: &ScanSetup) -> Arc<dyn TableProvider> {
    Arc::new(provider.with_raw_prefilter(setup.raw_prefilter))
}

async fn check_all(
    path: &'static str,
    partitions: &[usize],
    values_per_column: usize,
) -> Result<()> {
    let mut report = Report::default();
    for zero_based in [false, true] {
        let label = format!("{path} zero_based={zero_based}");
        let factory = gtf(path, zero_based);
        report.merge(check_provider(&label, &factory, partitions, values_per_column).await?);
    }
    report.assert_clean();
    Ok(())
}

/// Runs the generated predicates on one file in both coordinate systems.
async fn check_file(
    path: &'static str,
    attr_fields: &'static [&'static str],
    partitions: &[usize],
    values_per_column: usize,
) -> Result<()> {
    let mut report = Report::default();
    for zero_based in [false, true] {
        let label = format!("{path} zero_based={zero_based}");
        let factory = gtf_with(path, attr_fields, zero_based);
        report.merge(check_provider(&label, &factory, partitions, values_per_column).await?);
    }
    report.assert_clean();
    Ok(())
}

#[tokio::test]
async fn edge_cases_local_pushdown_matches_post_scan() -> Result<()> {
    check_file(EDGE_CASES_PLAIN, &EDGE_CASE_ATTRIBUTES, &[1], usize::MAX).await
}

#[tokio::test]
async fn edge_cases_indexed_pushdown_matches_post_scan() -> Result<()> {
    check_file(
        EDGE_CASES_INDEXED,
        &EDGE_CASE_ATTRIBUTES,
        &[1, 4],
        usize::MAX,
    )
    .await
}

#[tokio::test]
async fn multi_chrom_large_split_regions_match_post_scan() -> Result<()> {
    // Large enough for the partition balancer to split a chromosome into sub-regions.
    check_file(MULTI_CHROM_LARGE_INDEXED, &["ID"], &[1, 8], 4).await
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
        "tag IN ('a', 'b', 'a,b', '')",
        "tag = 'a,b'",
        "note = '100% identity, curated'",
        "note = ''",
        "note LIKE 'has%'",
        "\"Note\" = 'capital key'",
        "gene_name <> 'A'",
        "gene_name = 'A,B,C'",
        "level = '2' OR exon_number = '1'",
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
        "start >= 50 AND (start <= 300 OR tag = 'a,b')",
        "type <> 'gene' AND (type = 'exon' OR gene_id = 'g3') AND score > 0.4",
        "chrom = 'chr1' AND \"end\" > 200 AND (\"end\" < 5000 OR gene_name IS NOT NULL)",
    ];
    let mut report = Report::default();
    for path in [EDGE_CASES_PLAIN, EDGE_CASES_INDEXED] {
        for zero_based in [false, true] {
            let label = format!("{path} zero_based={zero_based}");
            let factory = gtf_with(path, &EDGE_CASE_ATTRIBUTES, zero_based);
            report.merge(check_sql_predicates(&label, &factory, 1, &predicates).await?);
        }
    }
    report.assert_clean();
    Ok(())
}

#[tokio::test]
async fn repeated_tag_pushdown_matches_post_scan() -> Result<()> {
    // GENCODE repeats `tag` within a record; the flattened column joins the values.
    check_all(MULTI_TAG_PLAIN, &[1], usize::MAX).await
}

#[tokio::test]
async fn small_file_pushdown_matches_post_scan() -> Result<()> {
    check_all(SMALL_PLAIN, &[1], usize::MAX).await
}

#[tokio::test]
async fn multi_chrom_indexed_pushdown_matches_post_scan() -> Result<()> {
    check_all(MULTI_CHROM_INDEXED, &[1, 4], 6).await
}

#[tokio::test]
async fn last_base_of_a_tabix_index_matches_post_scan() -> Result<()> {
    // 2^29 is one past the largest bound a tabix query accepts, yet a file can hold it.
    check_all("tests/last_base.gtf.gz", &[1], usize::MAX).await
}

#[tokio::test]
async fn csi_without_contig_dictionary_matches_post_scan() -> Result<()> {
    // The CSI holds the bins but no chromosome names, so the file is read sequentially.
    let path = "tests/multi_chrom_no_dictionary.gtf.gz";
    assert_eq!(scan_partitions(&gtf(path, false)).await?, 1);
    check_all(path, &[1], 3).await
}

#[tokio::test]
async fn nan_and_zero_scores_match_post_scan() -> Result<()> {
    // DataFusion orders floats totally: NaN and -NaN differ, and so do 0 and -0.
    check_all("tests/nan_scores.gtf", &[1], usize::MAX).await
}

/// Partitions of an unfiltered scan at four target partitions: one when the file is read
/// sequentially, several when its three chromosomes are read through an index.
async fn scan_partitions(factory: ProviderFactory<'_>) -> Result<usize> {
    let setup = ScanSetup {
        target_partitions: 4,
        raw_prefilter: true,
    };
    let ctx = register(factory, setup).await?;
    let plan = ctx.table(SCAN_TABLE).await?.create_physical_plan().await?;
    Ok(plan.output_partitioning().partition_count())
}

#[tokio::test]
async fn tbi_index_is_used_when_both_indexes_exist() -> Result<()> {
    // The fixture has a TBI and a CSI next to it; index discovery prefers the TBI, so
    // `multi_chrom_indexed_pushdown_matches_post_scan` exercises the tabix index.
    for suffix in ["tbi", "csi"] {
        assert!(std::path::Path::new(&format!("{MULTI_CHROM_INDEXED}.{suffix}")).exists());
    }
    let factory = gtf(MULTI_CHROM_INDEXED, false);
    assert!(
        scan_partitions(&factory).await? > 1,
        "the TBI index was not used"
    );
    Ok(())
}

#[tokio::test]
async fn csi_index_is_used_and_matches_post_scan() -> Result<()> {
    // The same data with only its CSI index next to it.
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("multi_chrom.gtf.gz");
    std::fs::copy(MULTI_CHROM_INDEXED, &path)?;
    std::fs::copy(
        format!("{MULTI_CHROM_INDEXED}.csi"),
        dir.path().join("multi_chrom.gtf.gz.csi"),
    )?;
    let path = path.to_string_lossy().into_owned();
    // The index has depth 8, and a region query without an upper bound walks its 19
    // million bins. The generated predicates would take thousands of such queries, so
    // a fixed list is run instead: every way a filter shapes the regions, plus filters
    // the index does not see.
    let predicates = [
        "chrom = 'chr1'",
        "chrom IN ('chr2', 'chrX', 'nope')",
        "chrom = 'nope'",
        "chrom = 'chr1' AND start BETWEEN 999 AND 3500",
        "chrom = 'chr1' AND start >= 3500",
        "chrom = 'chr1' AND start > 999 AND \"end\" <= 4000",
        "chrom = 'chr2' AND \"end\" < 5000",
        "chrom = 'chrX' AND start < 500",
        "chrom <> 'chr2' AND \"gene_name\" <> 'ENSG_1_name'",
        "start >= 2000 AND type = 'gene'",
        "type = 'exon' AND strand = '-'",
        "\"gene_id\" = 'ENSG_3' OR \"end\" = 900",
    ];
    let mut report = Report::default();
    for zero_based in [false, true] {
        let factory = |setup: &ScanSetup| -> Result<Arc<dyn TableProvider>> {
            let provider = GtfTableProvider::new(
                path.clone(),
                Some(ATTRIBUTES.iter().map(|name| name.to_string()).collect()),
                Some(Default::default()),
                zero_based,
            )?;
            Ok(configure(provider, setup))
        };
        assert!(
            scan_partitions(&factory).await? > 1,
            "the CSI index was not used"
        );
        let mut scans = Vec::new();
        for target_partitions in [1, 4] {
            let label = format!("multi_chrom csi zero_based={zero_based} at {target_partitions}");
            report.merge(
                check_sql_predicates(&label, &factory, target_partitions, &predicates).await?,
            );
            let setup = ScanSetup {
                target_partitions,
                raw_prefilter: true,
            };
            let rows = register(&factory, setup)
                .await?
                .sql(&format!(
                    "SELECT * FROM {SCAN_TABLE} ORDER BY chrom, start, \"end\", type"
                ))
                .await?
                .collect()
                .await?;
            scans.push(pretty_format_batches(&rows)?.to_string());
        }
        assert_eq!(scans[0].lines().count(), 10 + 4, "ten rows in a table");
        assert_eq!(
            scans[0], scans[1],
            "the split scan and the one-partition scan return different rows"
        );
    }
    report.assert_clean();
    Ok(())
}

/// A copy of the multi-chromosome fixture in `dir`, next to the given index files.
/// `None` copies the index of the fixture, `Some(bytes)` writes those bytes instead.
fn copy_with_indexes(dir: &std::path::Path, indexes: &[(&str, Option<&[u8]>)]) -> String {
    let data = dir.join("multi_chrom.gtf.gz");
    std::fs::copy(MULTI_CHROM_INDEXED, &data).unwrap();
    for (suffix, bytes) in indexes {
        let target = dir.join(format!("multi_chrom.gtf.gz.{suffix}"));
        match bytes {
            None => drop(std::fs::copy(format!("{MULTI_CHROM_INDEXED}.{suffix}"), target).unwrap()),
            Some(bytes) => std::fs::write(target, bytes).unwrap(),
        }
    }
    data.to_string_lossy().into_owned()
}

fn gtf_at(path: String) -> impl Fn(&ScanSetup) -> Result<Arc<dyn TableProvider>> + Sync {
    move |setup: &ScanSetup| {
        let provider = GtfTableProvider::new(
            path.clone(),
            Some(ATTRIBUTES.iter().map(|name| name.to_string()).collect()),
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
    assert!(scan_partitions(&gtf_at(path)).await? > 1);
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
    for suffix in ["tbi", "csi"] {
        let dir = tempfile::tempdir()?;
        let path = copy_with_indexes(dir.path(), &[(suffix, Some(b"not an index"))]);
        let factory = gtf_at(path);
        assert_eq!(scan_partitions(&factory).await?, 1, "{suffix}");
        let setup = ScanSetup {
            target_partitions: 4,
            raw_prefilter: true,
        };
        let ctx = register(&factory, setup).await?;
        assert_eq!(ctx.table(SCAN_TABLE).await?.count().await?, 10, "{suffix}");
        check_sql_predicates(suffix, &factory, 4, &predicates)
            .await?
            .assert_clean();
    }
    Ok(())
}

#[tokio::test]
async fn csi_splits_a_single_large_contig_and_matches_post_scan() -> Result<()> {
    // One chromosome over many bins: splitting it needs the size estimates of the CSI.
    let factory = gtf_with("tests/single_contig_csi.gtf.gz", &["ID"], true);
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
async fn coordinate_beyond_u32_is_an_error_on_indexed_gtf() -> Result<()> {
    // The file holds a feature at 4294967296-4294967300; the columns are UInt32. Reading
    // it must fail, not emit 0.
    let factory = gtf_with("tests/beyond_u32_csi.gtf.gz", &["gene_id"], false);
    let ctx = SessionContext::new();
    let setup = ScanSetup {
        target_partitions: 1,
        raw_prefilter: true,
    };
    ctx.register_table("gtf", factory(&setup)?)?;
    let error = ctx
        .sql("SELECT * FROM gtf")
        .await?
        .collect()
        .await
        .expect_err("a coordinate past u32::MAX must not be emitted");
    assert!(error.to_string().contains("out of range"), "{error}");
    // A region that does not reach the feature is still readable.
    let rows = ctx
        .sql("SELECT * FROM gtf WHERE chrom = 'chr1' AND \"end\" <= 1000")
        .await?
        .collect()
        .await?;
    assert_eq!(rows.iter().map(|batch| batch.num_rows()).sum::<usize>(), 1);
    // Next to a filter the scan does not evaluate (`abs`) the index selects no region,
    // and the feature is read: the plain filter still shows the query does not return it.
    let rows = ctx
        .sql("SELECT * FROM gtf WHERE chrom = 'chr1' AND \"end\" <= 1000 AND abs(start) > 0")
        .await?
        .collect()
        .await?;
    assert_eq!(rows.iter().map(|batch| batch.num_rows()).sum::<usize>(), 1);
    let error = ctx
        .sql("SELECT * FROM gtf WHERE chrom = 'chr1' AND abs(start) > 0")
        .await?
        .collect()
        .await
        .expect_err("the query returns the feature");
    assert!(error.to_string().contains("out of range"), "{error}");
    Ok(())
}

#[tokio::test]
async fn out_of_range_end_fails_only_queries_that_can_return_it() -> Result<()> {
    // chr1:1-4294967300 (gene_id long) overlaps chr1:1000-1001 (gene_id short); the long
    // feature's end does not fit the UInt32 column. The provider is registered on its
    // own, because reading the whole table fails on the long feature.
    let factory = gtf_with("tests/overlap_beyond_u32_csi.gtf.gz", &["gene_id"], false);
    for target_partitions in [1, 4] {
        let ctx = SessionContext::new_with_config(
            SessionConfig::new().with_target_partitions(target_partitions),
        );
        let setup = ScanSetup {
            target_partitions,
            raw_prefilter: true,
        };
        ctx.register_table("gtf", factory(&setup)?)?;
        let query = |predicate: &str| {
            format!(r#"SELECT "gene_id" FROM gtf WHERE chrom = 'chr1' AND {predicate}"#)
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
