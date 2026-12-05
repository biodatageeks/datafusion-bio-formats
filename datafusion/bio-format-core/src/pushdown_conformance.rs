//! Conformance harness for filter pushdown, shared by the format crates' tests.
//!
//! A provider that accepts a filter must return the rows a post-scan filter returns.
//! The harness checks that from the outside: every predicate is evaluated once on the
//! provider, where the scan may evaluate it, and once on a fully materialized copy of
//! the same table, where only DataFusion evaluates it. The two answers must be equal.
//!
//! The predicates are generated from the values the provider emits (comparisons,
//! `BETWEEN`, `IN` lists of four items, their negations, and the position predicates
//! again under each chromosome), so a filter on a value that is visible in the output
//! can never silently return fewer rows. Each configuration is run with the raw
//! prefilter on and off, and a scan split over several partitions is compared row for
//! row with a one-partition scan.
//!
//! Enable the `test-utils` feature under `[dev-dependencies]` only.

use datafusion::arrow::array::{Array, RecordBatch};
use datafusion::arrow::compute::concat_batches;
use datafusion::arrow::datatypes::{DataType, Schema};
use datafusion::catalog::TableProvider;
use datafusion::common::{Result, ScalarValue};
use datafusion::prelude::*;
use std::sync::Arc;

/// Name the provider under test is registered as.
pub const SCAN_TABLE: &str = "scan";
/// Name of the materialized copy of the same rows.
pub const MATERIALIZED_TABLE: &str = "mat";

/// How one scan of the provider under test is configured.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ScanSetup {
    /// `target_partitions` of the session.
    pub target_partitions: usize,
    /// Whether the scan may reject records on raw bytes before decoding them.
    pub raw_prefilter: bool,
}

/// Builds the provider under test for one setup.
pub type ProviderFactory<'a> = &'a (dyn Fn(&ScanSetup) -> Result<Arc<dyn TableProvider>> + Sync);

/// What a check found.
#[derive(Debug, Default)]
pub struct Report {
    /// Number of comparisons made.
    pub checked: usize,
    /// One line per comparison that differs.
    pub differences: Vec<String>,
}

impl Report {
    /// Adds the findings of another report.
    pub fn merge(&mut self, other: Report) {
        self.checked += other.checked;
        self.differences.extend(other.differences);
    }

    /// Panics, listing every difference, unless the report is clean and not empty.
    pub fn assert_clean(&self) {
        assert!(self.checked > 0, "nothing was checked");
        assert!(
            self.differences.is_empty(),
            "{} of {} checks differ between the pushed and the post-scan answer:\n{}",
            self.differences.len(),
            self.checked,
            self.differences.join("\n")
        );
    }
}

/// Registers the provider as [`SCAN_TABLE`] and a materialized copy of all its rows as
/// [`MATERIALIZED_TABLE`].
pub async fn register(factory: ProviderFactory<'_>, setup: ScanSetup) -> Result<SessionContext> {
    let ctx = SessionContext::new_with_config(
        SessionConfig::new().with_target_partitions(setup.target_partitions),
    );
    ctx.register_table(SCAN_TABLE, factory(&setup)?)?;
    // Read everything before any predicate exists, so no predicate can reach the scan.
    let all_rows = ctx.table(SCAN_TABLE).await?.collect().await?;
    ctx.register_table(MATERIALIZED_TABLE, ctx.read_batches(all_rows)?.into_view())?;
    Ok(ctx)
}

/// Up to `cap` distinct non-null values of a column, evenly sampled in sorted order.
async fn emitted_values(
    ctx: &SessionContext,
    column: &str,
    cap: usize,
) -> Result<Vec<ScalarValue>> {
    let batches = ctx
        .table(MATERIALIZED_TABLE)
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

/// Values that are not emitted, plus the neighbours of emitted integers (off-by-one
/// probes).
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

/// Every generated predicate shape for one column, over the given literals.
fn column_predicates(column: &str, data_type: &DataType, literals: &[ScalarValue]) -> Vec<Expr> {
    let ordered = matches!(data_type, DataType::UInt32 | DataType::Float32);
    let column = || ident(column);
    let mut predicates = vec![column().is_null(), column().is_not_null()];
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
    // IN lists carry four literals: DataFusion rewrites shorter ones to OR chains.
    for start in 0..literals.len() {
        let list: Vec<Expr> = (0..4)
            .map(|offset| lit(literals[(start + offset) % literals.len()].clone()))
            .collect();
        predicates.push(column().in_list(list.clone(), false));
        predicates.push(column().in_list(list, true));
    }
    predicates
}

/// Columns whose values order rows deterministically (everything but nested columns).
fn sort_columns(schema: &Schema) -> Vec<String> {
    schema
        .fields()
        .iter()
        .filter(|field| !field.data_type().is_nested())
        .map(|field| field.name().clone())
        .collect()
}

/// All rows of `table` that satisfy `predicate`, in a deterministic order.
async fn sorted_rows(
    ctx: &SessionContext,
    table: &str,
    predicate: Option<&Expr>,
) -> Result<RecordBatch> {
    let mut rows = ctx.table(table).await?;
    if let Some(predicate) = predicate {
        rows = rows.filter(predicate.clone())?;
    }
    let order = sort_columns(rows.schema().as_arrow())
        .iter()
        .map(|column| ident(column.as_str()).sort(true, true))
        .collect();
    let rows = rows.sort(order)?;
    let schema = Arc::new(rows.schema().as_arrow().clone());
    concat_batches(&schema, &rows.collect().await?).map_err(Into::into)
}

/// Compares the pushed and the post-scan answer for each predicate.
async fn compare(ctx: &SessionContext, label: &str, predicates: &[Expr]) -> Report {
    let mut report = Report::default();
    for predicate in predicates {
        report.checked += 1;
        let expected = sorted_rows(ctx, MATERIALIZED_TABLE, Some(predicate))
            .await
            .expect("post-scan control query");
        match sorted_rows(ctx, SCAN_TABLE, Some(predicate)).await {
            Ok(actual) if actual == expected => {}
            Ok(actual) => report.differences.push(format!(
                "{label}: {predicate}: pushed {} rows, post-scan {} rows",
                actual.num_rows(),
                expected.num_rows()
            )),
            Err(error) => report.differences.push(format!(
                "{label}: {predicate}: pushed query failed ({error}), post-scan {} rows",
                expected.num_rows()
            )),
        }
    }
    report
}

/// The generated predicates of a table: every shape for every comparable column, and
/// the position predicates again under each chromosome and under one that is absent
/// (a chromosome equality turns an indexed read into a region query).
///
/// The second list is the part the raw prefilter can act on: string equalities, alone
/// and (for the first chromosome) combined with each position predicate.
async fn generated_predicates(
    ctx: &SessionContext,
    values_per_column: usize,
) -> Result<(Vec<Expr>, Vec<Expr>)> {
    let schema = ctx
        .table(MATERIALIZED_TABLE)
        .await?
        .schema()
        .as_arrow()
        .clone();
    let mut predicates = Vec::new();
    let mut prefiltered = Vec::new();
    let mut position_predicates = Vec::new();
    for field in schema.fields() {
        if !matches!(
            field.data_type(),
            DataType::Utf8 | DataType::UInt32 | DataType::Float32
        ) {
            continue; // nested columns take no comparison
        }
        let mut literals = emitted_values(ctx, field.name(), values_per_column).await?;
        literals.extend(probe_values(field.data_type(), &literals));
        let column = column_predicates(field.name(), field.data_type(), &literals);
        if matches!(field.name().as_str(), "start" | "end") {
            position_predicates.extend(column.clone());
        }
        if field.data_type() == &DataType::Utf8 {
            prefiltered.extend(
                literals
                    .iter()
                    .map(|literal| ident(field.name()).eq(lit(literal.clone()))),
            );
        }
        predicates.extend(column);
    }
    if schema.field_with_name("chrom").is_ok() {
        let mut chroms = emitted_values(ctx, "chrom", usize::MAX).await?;
        chroms.push(ScalarValue::Utf8(Some("__absent__".to_string())));
        for (index, chrom) in chroms.into_iter().enumerate() {
            for predicate in &position_predicates {
                let combined = col("chrom").eq(lit(chrom.clone())).and(predicate.clone());
                if index == 0 {
                    prefiltered.push(combined.clone());
                }
                predicates.push(combined);
            }
        }
    }
    Ok((predicates, prefiltered))
}

/// Runs the generated predicates on a provider for every listed `target_partitions`,
/// and again without the raw prefilter those it can act on. With several partitions
/// the unfiltered scan is also compared row for row with the one-partition scan.
///
/// `values_per_column` caps the emitted values each column contributes as literals.
pub async fn check_provider(
    label: &str,
    factory: ProviderFactory<'_>,
    partitions: &[usize],
    values_per_column: usize,
) -> Result<Report> {
    let mut report = Report::default();
    let single = ScanSetup {
        target_partitions: 1,
        raw_prefilter: true,
    };
    let mut unsplit: Option<RecordBatch> = None;
    for &target_partitions in partitions {
        for raw_prefilter in [true, false] {
            let setup = ScanSetup {
                target_partitions,
                raw_prefilter,
            };
            let ctx = register(factory, setup).await?;
            let label = format!("{label} partitions={target_partitions} prefilter={raw_prefilter}");
            if target_partitions > 1 && raw_prefilter {
                // Independent baseline: the split scan against a one-partition scan,
                // duplicates included (the predicates below take their expected rows
                // from the split scan itself).
                if unsplit.is_none() {
                    let ctx = register(factory, single).await?;
                    unsplit = Some(sorted_rows(&ctx, SCAN_TABLE, None).await?);
                }
                report.checked += 1;
                if Some(sorted_rows(&ctx, SCAN_TABLE, None).await?) != unsplit {
                    report.differences.push(format!(
                        "{label}: the split scan and the one-partition scan return different rows"
                    ));
                }
            }
            let (all, prefiltered) = generated_predicates(&ctx, values_per_column).await?;
            let predicates = if raw_prefilter { &all } else { &prefiltered };
            report.merge(compare(&ctx, &label, predicates).await);
        }
    }
    Ok(report)
}

/// Runs predicates written as SQL text, so that literals take the types and casts the
/// SQL planner gives them (integers arrive as Int64, decimals as Float64). Each is run
/// with the raw prefilter on and off.
pub async fn check_sql_predicates(
    label: &str,
    factory: ProviderFactory<'_>,
    target_partitions: usize,
    predicates: &[&str],
) -> Result<Report> {
    let mut report = Report::default();
    for raw_prefilter in [true, false] {
        let setup = ScanSetup {
            target_partitions,
            raw_prefilter,
        };
        let ctx = register(factory, setup).await?;
        let order = sort_columns(ctx.table(MATERIALIZED_TABLE).await?.schema().as_arrow())
            .iter()
            .map(|column| format!("\"{column}\""))
            .collect::<Vec<_>>()
            .join(", ");
        for predicate in predicates {
            report.checked += 1;
            let query =
                |table: &str| format!("SELECT * FROM {table} WHERE {predicate} ORDER BY {order}");
            let expected = ctx.sql(&query(MATERIALIZED_TABLE)).await?.collect().await?;
            let label = format!("{label} prefilter={raw_prefilter}: {predicate}");
            let rows =
                |batches: &[RecordBatch]| batches.iter().map(|b| b.num_rows()).sum::<usize>();
            let render = datafusion::arrow::util::pretty::pretty_format_batches;
            match ctx.sql(&query(SCAN_TABLE)).await?.collect().await {
                Ok(actual) if render(&actual)?.to_string() == render(&expected)?.to_string() => {}
                Ok(actual) => report.differences.push(format!(
                    "{label}: pushed {} rows, post-scan {} rows",
                    rows(&actual),
                    rows(&expected)
                )),
                Err(error) => report.differences.push(format!(
                    "{label}: pushed query failed ({error}), post-scan {} rows",
                    rows(&expected)
                )),
            }
        }
    }
    Ok(report)
}
