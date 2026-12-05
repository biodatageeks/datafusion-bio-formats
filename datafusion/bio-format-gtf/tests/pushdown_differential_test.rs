//! Differential check of GTF filter pushdown, through the shared conformance harness.
//!
//! Every predicate here is evaluated twice: once on the GTF table, where the reader may
//! evaluate it while scanning, and once on a fully materialized copy of the same table,
//! where only DataFusion evaluates it. The two answers must be identical.

use datafusion::arrow::util::pretty::pretty_format_batches;
use datafusion::catalog::TableProvider;
use datafusion::error::Result;
use datafusion::physical_plan::ExecutionPlanProperties;
use datafusion_bio_format_core::pushdown_conformance::{
    ProviderFactory, Report, SCAN_TABLE, ScanSetup, check_provider, check_sql_predicates, register,
};
use datafusion_bio_format_gtf::table_provider::GtfTableProvider;
use std::sync::Arc;

const MULTI_TAG_PLAIN: &str = "tests/gencode_multi_tag.gtf";
const SMALL_PLAIN: &str = "tests/test.gtf";
const MULTI_CHROM_INDEXED: &str = "tests/multi_chrom.gtf.gz";
const ATTRIBUTES: [&str; 5] = ["gene_id", "transcript_id", "gene_name", "tag", "level"];

/// The provider under test for one harness setup.
fn gtf(
    path: &'static str,
    zero_based: bool,
) -> impl Fn(&ScanSetup) -> Result<Arc<dyn TableProvider>> + Sync {
    move |setup: &ScanSetup| {
        let provider = GtfTableProvider::new(
            path.to_string(),
            Some(ATTRIBUTES.iter().map(|name| name.to_string()).collect()),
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
    check_all("tests/multi_chrom_no_dictionary.gtf.gz", &[1], 3).await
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
