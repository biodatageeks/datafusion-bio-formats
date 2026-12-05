//! Differential check of GTF filter pushdown, through the shared conformance harness.
//!
//! Every predicate here is evaluated twice: once on the GTF table, where the reader may
//! evaluate it while scanning, and once on a fully materialized copy of the same table,
//! where only DataFusion evaluates it. The two answers must be identical.

use datafusion::catalog::TableProvider;
use datafusion::error::Result;
use datafusion_bio_format_core::pushdown_conformance::{Report, ScanSetup, check_provider};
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

fn configure(provider: GtfTableProvider, _setup: &ScanSetup) -> Arc<dyn TableProvider> {
    Arc::new(provider)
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
