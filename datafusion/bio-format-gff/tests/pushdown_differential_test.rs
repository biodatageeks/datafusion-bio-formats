//! Differential check of GFF filter pushdown.
//!
//! Every predicate here is evaluated twice: once on the GFF table, where the reader may
//! evaluate it while scanning, and once on a fully materialized copy of the same table,
//! where only DataFusion evaluates it. The two answers must be identical.
//!
//! The predicates are generated from the values the reader emits, so a filter on a value
//! that is visible in the output can never silently return fewer rows.

use datafusion::arrow::array::{Array, RecordBatch};
use datafusion::arrow::compute::concat_batches;
use datafusion::arrow::datatypes::DataType;
use datafusion::common::ScalarValue;
use datafusion::error::Result;
use datafusion::physical_plan::ExecutionPlanProperties;
use datafusion::prelude::*;
use datafusion_bio_format_gff::table_provider::GffTableProvider;
use std::sync::Arc;

const EDGE_CASES_PLAIN: &str = "tests/fixtures/pushdown_edge_cases.gff3";
const EDGE_CASES_INDEXED: &str = "tests/fixtures/pushdown_edge_cases.gff3.gz";
const MULTI_CHROM_INDEXED: &str = "tests/multi_chrom.gff3.gz";
const MULTI_CHROM_LARGE_INDEXED: &str = "tests/multi_chrom_large.gff3.gz";

/// Registers the GFF file as `gff` and a materialized copy of all its rows as `mat`.
async fn register(
    path: &str,
    attr_fields: &[&str],
    zero_based: bool,
    target_partitions: usize,
) -> Result<SessionContext> {
    let ctx = SessionContext::new_with_config(
        SessionConfig::new().with_target_partitions(target_partitions),
    );
    let provider = GffTableProvider::new(
        path.to_string(),
        Some(attr_fields.iter().map(|name| name.to_string()).collect()),
        Some(Default::default()),
        zero_based,
    )?;
    ctx.register_table("gff", Arc::new(provider))?;
    // Read everything before any predicate exists, so no predicate can reach the reader.
    let all_rows = ctx.table("gff").await?.collect().await?;
    ctx.register_table("mat", ctx.read_batches(all_rows)?.into_view())?;
    Ok(ctx)
}

/// Up to `cap` distinct non-null values of a column, evenly sampled in sorted order.
async fn emitted_values(
    ctx: &SessionContext,
    column: &str,
    cap: usize,
) -> Result<Vec<ScalarValue>> {
    let batches = ctx
        .table("mat")
        .await?
        .select(vec![ident(column)])?
        .distinct()?
        .sort(vec![ident(column).sort(true, true)])?
        .collect()
        .await?;
    let mut values = Vec::new();
    for batch in &batches {
        let array = batch.column(0);
        for row in 0..array.len() {
            if !array.is_null(row) {
                values.push(ScalarValue::try_from_array(array, row)?);
            }
        }
    }
    if values.len() > cap {
        let step = values.len() as f64 / cap as f64;
        values = (0..cap)
            .map(|index| values[(index as f64 * step) as usize].clone())
            .collect();
    }
    Ok(values)
}

/// Values that are not emitted, plus the neighbours of emitted integers (off-by-one probes).
fn probe_values(data_type: &DataType, emitted: &[ScalarValue]) -> Vec<ScalarValue> {
    match data_type {
        DataType::UInt32 => {
            let mut probes = vec![
                ScalarValue::UInt32(Some(0)),
                ScalarValue::UInt32(Some(4_000_000_000)),
            ];
            for value in emitted {
                if let ScalarValue::UInt32(Some(value)) = value {
                    probes.push(ScalarValue::UInt32(Some(value.saturating_sub(1))));
                    probes.push(ScalarValue::UInt32(Some(value.saturating_add(1))));
                }
            }
            probes
        }
        DataType::Float32 => vec![
            ScalarValue::Float32(Some(-1.0)),
            ScalarValue::Float32(Some(0.75)),
        ],
        _ => vec![
            ScalarValue::Utf8(Some("__absent__".to_string())),
            ScalarValue::Utf8(Some(String::new())),
        ],
    }
}

/// Every predicate shape the reader accepts for one column, over the given literals.
fn column_predicates(column: &str, data_type: &DataType, literals: &[ScalarValue]) -> Vec<Expr> {
    let ordered = matches!(data_type, DataType::UInt32 | DataType::Float32);
    let column = || ident(column);
    let mut predicates = Vec::new();
    for literal in literals {
        predicates.push(column().eq(lit(literal.clone())));
        predicates.push(column().not_eq(lit(literal.clone())));
        if ordered {
            predicates.push(column().lt(lit(literal.clone())));
            predicates.push(column().lt_eq(lit(literal.clone())));
            predicates.push(column().gt(lit(literal.clone())));
            predicates.push(column().gt_eq(lit(literal.clone())));
        }
    }
    if ordered {
        for pair in literals.windows(2) {
            let (low, high) = (lit(pair[0].clone()), lit(pair[1].clone()));
            predicates.push(column().between(low.clone(), high.clone()));
            predicates.push(column().not_between(low, high));
        }
    }
    // IN lists carry four literals: DataFusion rewrites shorter ones to OR chains, which
    // are not offered to the reader.
    for start in 0..literals.len() {
        let list: Vec<Expr> = (0..4)
            .map(|offset| lit(literals[(start + offset) % literals.len()].clone()))
            .collect();
        predicates.push(column().in_list(list.clone(), false));
        predicates.push(column().in_list(list, true));
    }
    predicates
}

async fn sorted_rows(ctx: &SessionContext, table: &str, predicate: &Expr) -> Result<RecordBatch> {
    let rows = ctx
        .table(table)
        .await?
        .filter(predicate.clone())?
        .sort(vec![ident("ID").sort(true, true)])?;
    let schema = Arc::new(rows.schema().as_arrow().clone());
    concat_batches(&schema, &rows.collect().await?).map_err(Into::into)
}

/// Compares the pushed and the post-scan answer for each predicate; returns the differences.
async fn differences(ctx: &SessionContext, label: &str, predicates: &[Expr]) -> Vec<String> {
    let mut differences = Vec::new();
    for predicate in predicates {
        let expected = sorted_rows(ctx, "mat", predicate)
            .await
            .expect("post-scan control query");
        match sorted_rows(ctx, "gff", predicate).await {
            Ok(actual) if actual == expected => {}
            Ok(actual) => differences.push(format!(
                "{label}: {predicate}: pushed {} rows, post-scan {} rows",
                actual.num_rows(),
                expected.num_rows()
            )),
            Err(error) => differences.push(format!(
                "{label}: {predicate}: pushed query failed ({error}), post-scan {} rows",
                expected.num_rows()
            )),
        }
    }
    differences
}

/// Runs the generated predicates for every listed column of one file and configuration.
async fn check_file(
    path: &str,
    attr_fields: &[&str],
    zero_based: bool,
    target_partitions: usize,
    values_per_column: usize,
) -> Result<(usize, Vec<String>)> {
    let ctx = register(path, attr_fields, zero_based, target_partitions).await?;
    let label = format!("{path} zero_based={zero_based} partitions={target_partitions}");
    let schema = ctx.table("mat").await?.schema().as_arrow().clone();

    let mut predicates = Vec::new();
    let mut position_predicates = Vec::new();
    for field in schema.fields() {
        if !matches!(
            field.data_type(),
            DataType::Utf8 | DataType::UInt32 | DataType::Float32
        ) {
            continue; // the nested attributes column takes no comparison
        }
        let mut literals = emitted_values(&ctx, field.name(), values_per_column).await?;
        literals.extend(probe_values(field.data_type(), &literals));
        let column = column_predicates(field.name(), field.data_type(), &literals);
        if matches!(field.name().as_str(), "start" | "end") {
            position_predicates.extend(column.clone());
        }
        predicates.extend(column);
    }
    // A chromosome equality turns an indexed read into a region query, so repeat the
    // position predicates under each chromosome (and under one that does not exist).
    let mut chroms = emitted_values(&ctx, "chrom", usize::MAX).await?;
    chroms.push(ScalarValue::Utf8(Some("__absent__".to_string())));
    for chrom in chroms {
        for predicate in &position_predicates {
            predicates.push(col("chrom").eq(lit(chrom.clone())).and(predicate.clone()));
        }
    }

    let found = differences(&ctx, &label, &predicates).await;
    Ok((predicates.len(), found))
}

fn report(checked: usize, differences: Vec<String>) {
    assert!(
        differences.is_empty(),
        "{} of {checked} predicates differ between the pushed and the post-scan answer:\n{}",
        differences.len(),
        differences.join("\n")
    );
}

const EDGE_CASE_ATTRIBUTES: [&str; 6] = ["ID", "Parent", "Name", "Note", "Dbxref", "note"];

#[tokio::test]
async fn edge_cases_local_pushdown_matches_post_scan() -> Result<()> {
    let (mut checked, mut found) = (0, Vec::new());
    for zero_based in [false, true] {
        let (count, differences) = check_file(
            EDGE_CASES_PLAIN,
            &EDGE_CASE_ATTRIBUTES,
            zero_based,
            1,
            usize::MAX,
        )
        .await?;
        checked += count;
        found.extend(differences);
    }
    report(checked, found);
    Ok(())
}

#[tokio::test]
async fn edge_cases_indexed_pushdown_matches_post_scan() -> Result<()> {
    let (mut checked, mut found) = (0, Vec::new());
    for zero_based in [false, true] {
        for target_partitions in [1, 4] {
            let (count, differences) = check_file(
                EDGE_CASES_INDEXED,
                &EDGE_CASE_ATTRIBUTES,
                zero_based,
                target_partitions,
                usize::MAX,
            )
            .await?;
            checked += count;
            found.extend(differences);
        }
    }
    report(checked, found);
    Ok(())
}

#[tokio::test]
async fn multi_chrom_indexed_pushdown_matches_post_scan() -> Result<()> {
    let attributes = ["ID", "Parent", "gene_id", "gene_name", "exon_number"];
    let (mut checked, mut found) = (0, Vec::new());
    for zero_based in [false, true] {
        for target_partitions in [1, 4] {
            let (count, differences) = check_file(
                MULTI_CHROM_INDEXED,
                &attributes,
                zero_based,
                target_partitions,
                6,
            )
            .await?;
            checked += count;
            found.extend(differences);
        }
    }
    report(checked, found);
    Ok(())
}

#[tokio::test]
async fn multi_chrom_large_split_regions_match_post_scan() -> Result<()> {
    // Large enough for the partition balancer to split a chromosome into sub-regions.
    let attributes = ["ID"];
    let (mut checked, mut found) = (0, Vec::new());
    for zero_based in [false, true] {
        for target_partitions in [1, 8] {
            let (count, differences) = check_file(
                MULTI_CHROM_LARGE_INDEXED,
                &attributes,
                zero_based,
                target_partitions,
                4,
            )
            .await?;
            checked += count;
            found.extend(differences);
        }
    }
    report(checked, found);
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
    let mut found = Vec::new();
    for path in [EDGE_CASES_PLAIN, EDGE_CASES_INDEXED] {
        for zero_based in [false, true] {
            let ctx = register(path, &EDGE_CASE_ATTRIBUTES, zero_based, 1).await?;
            for predicate in predicates {
                let query = |table: &str| {
                    format!("SELECT * FROM {table} WHERE {predicate} ORDER BY \"ID\"")
                };
                let expected = ctx.sql(&query("mat")).await?.collect().await?;
                let expected: usize = expected.iter().map(|batch| batch.num_rows()).sum();
                let label = format!("{path} zero_based={zero_based}: {predicate}");
                match ctx.sql(&query("gff")).await?.collect().await {
                    Ok(actual) => {
                        let actual: usize = actual.iter().map(|batch| batch.num_rows()).sum();
                        if actual != expected {
                            found.push(format!(
                                "{label}: pushed {actual} rows, post-scan {expected} rows"
                            ));
                        }
                    }
                    Err(error) => found.push(format!(
                        "{label}: pushed query failed ({error}), post-scan {expected} rows"
                    )),
                }
            }
        }
    }
    report(predicates.len() * 4, found);
    Ok(())
}

#[tokio::test]
async fn last_base_of_a_tabix_index_matches_post_scan() -> Result<()> {
    // 2^29 is one past the largest bound a tabix query accepts, yet a file can hold it.
    let (mut checked, mut found) = (0, Vec::new());
    for zero_based in [false, true] {
        let (count, differences) = check_file(
            "tests/fixtures/last_base.gff3.gz",
            &["ID"],
            zero_based,
            1,
            usize::MAX,
        )
        .await?;
        checked += count;
        found.extend(differences);
    }
    report(checked, found);
    Ok(())
}

#[tokio::test]
async fn nan_and_zero_scores_match_post_scan() -> Result<()> {
    // DataFusion orders floats totally: NaN and -NaN differ, and so do 0 and -0.
    let (checked, found) = check_file(
        "tests/fixtures/nan_scores.gff3",
        &["ID"],
        true,
        1,
        usize::MAX,
    )
    .await?;
    report(checked, found);
    Ok(())
}

#[tokio::test]
async fn csi_index_is_used_and_matches_post_scan() -> Result<()> {
    let path = "tests/fixtures/multi_chrom_csi.gff3.gz";
    let ctx = register(path, &["ID"], true, 4).await?;
    let plan = ctx.table("gff").await?.create_physical_plan().await?;
    // A sequential read is one partition; an indexed read has one region per chromosome.
    assert!(
        plan.output_partitioning().partition_count() > 1,
        "the CSI index was not used"
    );
    let (checked, found) = check_file(path, &["ID"], true, 4, 3).await?;
    report(checked, found);
    Ok(())
}

#[tokio::test]
async fn csi_splits_a_single_large_contig_and_matches_post_scan() -> Result<()> {
    // One chromosome over many bins: splitting it needs the size estimates of the CSI.
    let path = "tests/fixtures/single_contig_csi.gff3.gz";
    let ctx = register(path, &["ID"], true, 4).await?;
    let plan = ctx.table("gff").await?.create_physical_plan().await?;
    assert_eq!(plan.output_partitioning().partition_count(), 4);
    // Independent baseline: every row of the split scan against a one-partition scan,
    // duplicates included (the check below takes its expected rows from the split plan).
    let all_rows = r#"SELECT start, "end", "ID" FROM gff ORDER BY start, "end", "ID""#;
    let split = ctx.sql(all_rows).await?.collect().await?;
    let single = register(path, &["ID"], true, 1).await?;
    let unsplit = single.sql(all_rows).await?.collect().await?;
    assert_eq!(split.iter().map(|b| b.num_rows()).sum::<usize>(), 20_000);
    let render = datafusion::arrow::util::pretty::pretty_format_batches;
    assert!(
        render(&split)?.to_string() == render(&unsplit)?.to_string(),
        "the split scan and the one-partition scan return different rows"
    );
    let (checked, found) = check_file(path, &["ID"], true, 4, 2).await?;
    report(checked, found);
    Ok(())
}

#[tokio::test]
async fn coordinate_beyond_u32_is_an_error_on_indexed_gff() {
    // The file holds a feature at 4294967296-4294967300; the columns are UInt32. Reading
    // it (here already when the helper materializes the table) must fail, not emit 0.
    let read = async {
        let ctx = register("tests/fixtures/beyond_u32_csi.gff3.gz", &["ID"], false, 1).await?;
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
    let path = "tests/fixtures/overlap_beyond_u32_csi.gff3.gz";
    for target_partitions in [1, 4] {
        let ctx = SessionContext::new_with_config(
            SessionConfig::new().with_target_partitions(target_partitions),
        );
        let provider = GffTableProvider::new(
            path.to_string(),
            Some(vec!["ID".to_string()]),
            Some(Default::default()),
            false,
        )?;
        ctx.register_table("gff", Arc::new(provider))?;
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
