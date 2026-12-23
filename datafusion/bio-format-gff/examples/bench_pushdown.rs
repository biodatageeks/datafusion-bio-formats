//! Times the GFF reader with filter pushdown on and off.
//!
//! "Off" is the same provider behind a wrapper that reports every filter as
//! `Unsupported`: the scan then gets no filter, decodes every record for the columns
//! DataFusion asks for, and `FilterExec` filters. Parser, builders and file are the same,
//! so the ratio shows what filtering inside the scan gains or loses.
//!
//! One `SessionContext` (`target_partitions = 1`), one untimed run of every variant, then
//! the timed runs interleaved (on, off, on, off, ...).
//!
//! ```text
//! bench_pushdown time --path FILE [--queries a,b] [--runs 7] [--batch-size 8192] [--label plain]
//! bench_pushdown one  --path FILE --query ID --pushdown on|off      (one run, for peak RSS)
//! bench_pushdown list
//! ```
//!
//! Queries whose name starts with `q8` need an indexed file (`.tbi`/`.csi` next to it).

use async_trait::async_trait;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::catalog::{Session, TableProvider};
use datafusion::datasource::TableType;
use datafusion::error::{DataFusionError, Result};
use datafusion::logical_expr::{Expr, TableProviderFilterPushDown};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::prelude::*;
use datafusion_bio_format_gff::table_provider::GffTableProvider;
use futures_util::StreamExt;
use std::sync::Arc;
use std::time::Instant;

/// The same table, with every filter left to DataFusion.
#[derive(Debug)]
struct NoPushdown(Arc<dyn TableProvider>);

#[async_trait]
impl TableProvider for NoPushdown {
    fn schema(&self) -> SchemaRef {
        self.0.schema()
    }

    fn table_type(&self) -> TableType {
        self.0.table_type()
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> Result<Vec<TableProviderFilterPushDown>> {
        Ok(vec![
            TableProviderFilterPushDown::Unsupported;
            filters.len()
        ])
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        _filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.0.scan(state, projection, &[], limit).await
    }
}

/// Which attribute columns the table has.
#[derive(Clone, Copy, PartialEq)]
enum Mode {
    /// The nested `attributes` column.
    Nested,
    /// No attribute column.
    Flat0,
    /// `ID`, `gene_name`, `gene_type`.
    Flat3,
}

impl Mode {
    fn table(self) -> &'static str {
        match self {
            Mode::Nested => "nested",
            Mode::Flat0 => "flat0",
            Mode::Flat3 => "flat3",
        }
    }

    fn attr_fields(self) -> Option<Vec<String>> {
        match self {
            Mode::Nested => None,
            Mode::Flat0 => Some(Vec::new()),
            Mode::Flat3 => Some(
                ["ID", "gene_name", "gene_type"]
                    .iter()
                    .map(|name| name.to_string())
                    .collect(),
            ),
        }
    }
}

const REGION: &str = "chrom = 'chr1' AND start >= 1000000 AND start <= 2000000";

/// `(id, table, select list, predicate)`; the ids are those of the prototype benchmark.
const QUERIES: &[(&str, Mode, &str, &str)] = &[
    ("q0_count_flat0", Mode::Flat0, "count(*)", ""),
    ("q1_star_nested", Mode::Nested, "*", ""),
    ("q1_star_flat3", Mode::Flat3, "*", ""),
    (
        "q2_fixed4_flat0",
        Mode::Flat0,
        "chrom, start, \"end\", type",
        "",
    ),
    ("q3_gene_all_nested", Mode::Nested, "*", "type = 'gene'"),
    ("q3_gene_all_flat3", Mode::Flat3, "*", "type = 'gene'"),
    (
        "q4_gene_coords_flat0",
        Mode::Flat0,
        "chrom, start, \"end\"",
        "type = 'gene'",
    ),
    (
        "q5_gene_attrs_flat3",
        Mode::Flat3,
        "\"ID\", gene_name",
        "type = 'gene'",
    ),
    (
        "q6_attr_eq_flat3",
        Mode::Flat3,
        "chrom, start, \"end\", gene_name",
        "gene_type = 'protein_coding'",
    ),
    (
        "q6b_attr_eq_lncrna_flat3",
        Mode::Flat3,
        "chrom, start, \"end\", gene_name",
        "gene_type = 'lncRNA'",
    ),
    ("q7_strand_all_flat3", Mode::Flat3, "*", "strand = '+'"),
    ("q7_start_gt0_all_flat3", Mode::Flat3, "*", "start > 0"),
    ("q7_start_gt0_all_nested", Mode::Nested, "*", "start > 0"),
    (
        "q7_start_gt0_coords_flat0",
        Mode::Flat0,
        "chrom, start, \"end\"",
        "start > 0",
    ),
    ("q8_region_all_flat3", Mode::Flat3, "*", REGION),
    (
        "q8_region_gene_flat3",
        Mode::Flat3,
        "*",
        "chrom = 'chr1' AND start >= 1000000 AND start <= 2000000 AND type = 'gene'",
    ),
    ("q8_chr1_all_flat3", Mode::Flat3, "*", "chrom = 'chr1'"),
    (
        "q8_chr1_lower_bound_coords_flat0",
        Mode::Flat0,
        "chrom, start, \"end\"",
        "chrom = 'chr1' AND start >= 1000000",
    ),
];

fn sql(query: &(&str, Mode, &str, &str), pushdown: bool) -> String {
    let (_, mode, select, predicate) = query;
    let table = format!("{}_{}", mode.table(), if pushdown { "on" } else { "off" });
    if predicate.is_empty() {
        format!("SELECT {select} FROM {table}")
    } else {
        format!("SELECT {select} FROM {table} WHERE {predicate}")
    }
}

fn context(path: &str, batch_size: usize) -> Result<SessionContext> {
    let config = SessionConfig::new()
        .with_target_partitions(1)
        .with_batch_size(batch_size);
    let ctx = SessionContext::new_with_config(config);
    for mode in [Mode::Nested, Mode::Flat0, Mode::Flat3] {
        let provider = Arc::new(GffTableProvider::new(
            path.to_string(),
            mode.attr_fields(),
            None,
            true,
        )?);
        ctx.register_table(format!("{}_on", mode.table()), provider.clone())?;
        ctx.register_table(
            format!("{}_off", mode.table()),
            Arc::new(NoPushdown(provider)),
        )?;
    }
    Ok(ctx)
}

/// Runs a query to its end; returns the rows it produced and the seconds it took.
async fn run(ctx: &SessionContext, sql: &str) -> Result<(usize, f64)> {
    let started = Instant::now();
    let mut stream = ctx.sql(sql).await?.execute_stream().await?;
    let mut rows = 0usize;
    while let Some(batch) = stream.next().await {
        rows += batch?.num_rows();
    }
    Ok((rows, started.elapsed().as_secs_f64()))
}

fn option<'a>(args: &'a [String], name: &str) -> Option<&'a str> {
    args.iter()
        .position(|arg| arg == name)
        .and_then(|position| args.get(position + 1))
        .map(String::as_str)
}

fn median(values: &mut [f64]) -> f64 {
    values.sort_by(f64::total_cmp);
    values[values.len() / 2]
}

#[tokio::main]
async fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let usage = || DataFusionError::Execution("see the header of bench_pushdown.rs".to_string());
    let command = args.first().map(String::as_str).ok_or_else(usage)?;
    if command == "list" {
        for query in QUERIES {
            println!("{}\t{}", query.0, sql(query, true));
        }
        return Ok(());
    }
    let path = option(&args, "--path").ok_or_else(usage)?;
    let batch_size = option(&args, "--batch-size").map_or(Ok(8192), str::parse);
    let batch_size = batch_size.map_err(|_| usage())?;
    let ctx = context(path, batch_size)?;

    match command {
        "one" => {
            let id = option(&args, "--query").ok_or_else(usage)?;
            let pushdown = option(&args, "--pushdown").ok_or_else(usage)? == "on";
            let query = QUERIES
                .iter()
                .find(|query| query.0 == id)
                .ok_or_else(usage)?;
            let (rows, seconds) = run(&ctx, &sql(query, pushdown)).await?;
            println!("{id}\tpushdown={pushdown}\trows={rows}\t{seconds:.4}s");
        }
        "time" => {
            let runs: usize = option(&args, "--runs")
                .map_or(Ok(7), str::parse)
                .map_err(|_| usage())?;
            let label = option(&args, "--label").unwrap_or("-");
            let selected: Option<Vec<&str>> =
                option(&args, "--queries").map(|list| list.split(',').collect());
            println!(
                "input\tquery\trows\ton_median_s\ton_min_s\toff_median_s\toff_min_s\ton/off_median\ton/off_min"
            );
            for query in QUERIES {
                if selected.as_ref().is_some_and(|ids| !ids.contains(&query.0)) {
                    continue;
                }
                let (on_sql, off_sql) = (sql(query, true), sql(query, false));
                // Untimed: page cache, lazily initialised state, and the row check.
                let (rows, _) = run(&ctx, &on_sql).await?;
                let (off_rows, _) = run(&ctx, &off_sql).await?;
                if rows != off_rows {
                    return Err(DataFusionError::Execution(format!(
                        "{}: {rows} rows with pushdown, {off_rows} without",
                        query.0
                    )));
                }
                let (mut on, mut off) = (Vec::new(), Vec::new());
                for _ in 0..runs {
                    on.push(run(&ctx, &on_sql).await?.1);
                    off.push(run(&ctx, &off_sql).await?.1);
                }
                let (on_median, off_median) = (median(&mut on), median(&mut off));
                println!(
                    "{label}\t{}\t{rows}\t{on_median:.4}\t{:.4}\t{off_median:.4}\t{:.4}\t{:.3}\t{:.3}",
                    query.0,
                    on[0],
                    off[0],
                    on_median / off_median,
                    on[0] / off[0],
                );
            }
        }
        _ => return Err(usage()),
    }
    Ok(())
}
