use datafusion::arrow::compute::concat_batches;
use datafusion::error::Result;
use datafusion::prelude::*;
use datafusion_bio_format_gff::table_provider::GffTableProvider;
use std::sync::Arc;

// 140 CDS rows with phase 0/1/2 (62/39/39); the other 308 rows have phase '.'.
const INDEXED: &str = "tests/multi_chrom.gff3.gz";

/// Compare each pushed phase predicate with the same predicate after a full read.
async fn assert_phase_pushdown_matches_post_scan(path: &str) -> Result<()> {
    let ctx = SessionContext::new();
    let provider = GffTableProvider::new(
        path.to_string(),
        Some(vec!["ID".to_string()]),
        Some(Default::default()),
        true,
    )?;
    ctx.register_table("gff", Arc::new(provider))?;
    let scan = ctx.table("gff").await?;
    let schema = Arc::new(scan.schema().as_arrow().clone());
    // Materialize before applying a predicate so it cannot reach the GFF reader.
    let materialized = ctx.read_batches(scan.clone().collect().await?)?;

    // IN lists have four values because DataFusion rewrites shorter ones to OR.
    let four = |values: [u32; 4]| values.into_iter().map(lit).collect::<Vec<_>>();
    let cases = [
        (col("phase").eq(lit(0u32)), 62),
        (col("phase").eq(lit(1u32)), 39),
        (col("phase").eq(lit(2u32)), 39),
        (col("phase").not_eq(lit(0u32)), 78),
        (col("phase").lt(lit(1u32)), 62),
        (col("phase").lt_eq(lit(1u32)), 101),
        (col("phase").gt(lit(1u32)), 39),
        (col("phase").gt_eq(lit(1u32)), 78),
        (col("phase").in_list(four([0, 1, 2, 3]), false), 140),
        (col("phase").in_list(four([2, 3, 4, 5]), false), 39),
        (col("phase").in_list(four([0, 3, 4, 5]), true), 78),
        (col("phase").between(lit(0u32), lit(1u32)), 101),
        (
            col("type").eq(lit("CDS")).and(col("phase").eq(lit(0u32))),
            62,
        ),
    ];

    let order = || vec![col("\"ID\"").sort(true, true)];
    let mut mismatches = Vec::new();
    for (predicate, expected_rows) in cases {
        let expected = materialized
            .clone()
            .filter(predicate.clone())?
            .sort(order())?
            .collect()
            .await?;
        let actual = scan
            .clone()
            .filter(predicate.clone())?
            .sort(order())?
            .collect()
            .await?;
        let expected = concat_batches(&schema, &expected)?;
        let actual = concat_batches(&schema, &actual)?;
        assert_eq!(
            expected.num_rows(),
            expected_rows,
            "post-scan control: {predicate}"
        );
        if actual != expected {
            mismatches.push(format!(
                "{predicate}: pushed {} rows, expected {expected_rows}",
                actual.num_rows()
            ));
        }
    }
    assert!(mismatches.is_empty(), "{path}:\n{}", mismatches.join("\n"));
    Ok(())
}

#[tokio::test]
async fn indexed_phase_pushdown_matches_post_scan() -> Result<()> {
    assert_phase_pushdown_matches_post_scan(INDEXED).await
}

#[tokio::test]
async fn local_phase_pushdown_matches_post_scan() -> Result<()> {
    // A copy without its .tbi takes the sequential local reader.
    let path = std::env::temp_dir().join(format!("gff_phase_{}.gff3.gz", std::process::id()));
    std::fs::copy(INDEXED, &path)?;
    let result = assert_phase_pushdown_matches_post_scan(path.to_str().unwrap()).await;
    std::fs::remove_file(&path)?;
    result
}
