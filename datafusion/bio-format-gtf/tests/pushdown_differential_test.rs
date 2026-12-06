//! Differential check of GTF filter pushdown.
//!
//! Every predicate here is evaluated twice: once on the GTF table, where the reader may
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
use datafusion::prelude::*;
use datafusion_bio_format_gtf::table_provider::GtfTableProvider;
use std::sync::Arc;

const MULTI_TAG_PLAIN: &str = "tests/gencode_multi_tag.gtf";
const SMALL_PLAIN: &str = "tests/test.gtf";
const MULTI_CHROM_INDEXED: &str = "tests/multi_chrom.gtf.gz";

/// Registers the GTF file as `gtf` and a materialized copy of all its rows as `mat`.
async fn register(
    path: &str,
    attr_fields: &[&str],
    zero_based: bool,
    target_partitions: usize,
) -> Result<SessionContext> {
    let ctx = SessionContext::new_with_config(
        SessionConfig::new().with_target_partitions(target_partitions),
    );
    let provider = GtfTableProvider::new(
        path.to_string(),
        Some(attr_fields.iter().map(|name| name.to_string()).collect()),
        Some(Default::default()),
        zero_based,
    )?;
    ctx.register_table("gtf", Arc::new(provider))?;
    // Read everything before any predicate exists, so no predicate can reach the reader.
    let all_rows = ctx.table("gtf").await?.collect().await?;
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
    let rows = ctx.table(table).await?.filter(predicate.clone())?;
    // GTF rows carry no unique key, so order by every comparable column.
    let order = rows
        .schema()
        .fields()
        .iter()
        .filter(|field| !field.data_type().is_nested())
        .map(|field| ident(field.name()).sort(true, true))
        .collect();
    let rows = rows.sort(order)?;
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
        match sorted_rows(ctx, "gtf", predicate).await {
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

const ATTRIBUTES: [&str; 5] = ["gene_id", "transcript_id", "gene_name", "tag", "level"];

async fn check_all(path: &str, partitions: &[usize], values_per_column: usize) -> Result<()> {
    let (mut checked, mut found) = (0, Vec::new());
    for zero_based in [false, true] {
        for &target_partitions in partitions {
            let (count, differences) = check_file(
                path,
                &ATTRIBUTES,
                zero_based,
                target_partitions,
                values_per_column,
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
