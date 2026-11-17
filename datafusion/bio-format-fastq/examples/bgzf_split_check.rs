//! Check that BGZF/plain FASTQ partition splits read every record exactly once, and time
//! the scan at several partition counts.
//!
//! ```text
//! cargo run --release --example bgzf_split_check -- <file.fastq[.bgz]> [partitions...]
//! ```
//!
//! For each partition count it prints `count(*)`, `sum(length(sequence))`, a name checksum
//! and the wall time; all values must equal the one-partition values (distinct names
//! catch a record read twice when read names are unique). With  the distinct-name
//! check is skipped so the time measures the scan.
use datafusion::arrow::array::{Array, Int64Array};
use datafusion::prelude::*;
use datafusion_bio_format_fastq::FastqTableProvider;
use std::sync::Arc;
use std::time::Instant;

fn int(batch: &datafusion::arrow::record_batch::RecordBatch, i: usize) -> i64 {
    let col = batch.column(i);
    let col = datafusion::arrow::compute::cast(col, &datafusion::arrow::datatypes::DataType::Int64)
        .expect("cast to Int64");
    col.as_any()
        .downcast_ref::<Int64Array>()
        .expect("Int64")
        .value(0)
}

fn scan_partitions(plan: &Arc<dyn datafusion::physical_plan::ExecutionPlan>) -> usize {
    if plan.name() == "FastqExec" {
        return plan.properties().partitioning.partition_count();
    }
    plan.children()
        .iter()
        .map(|c| scan_partitions(c))
        .max()
        .unwrap_or(0)
}

#[tokio::main]
async fn main() -> datafusion::error::Result<()> {
    let args: Vec<String> = std::env::args().collect();
    let path = args
        .get(1)
        .expect("usage: bgzf_split_check <fastq> [partitions...]");
    let parts: Vec<usize> = if args.len() > 2 {
        args[2..]
            .iter()
            .map(|s| s.parse().expect("partition count"))
            .collect()
    } else {
        (1..=8).collect()
    };
    // FAST=1 drops the distinct-name check so the timing is dominated by the scan.
    let sql = if std::env::var("FAST").is_ok_and(|v| v == "1") {
        "SELECT count(*), sum(length(sequence)), count(*) AS n FROM fastq"
    } else {
        "SELECT count(*), sum(length(sequence)), count(DISTINCT name) FROM fastq"
    };
    let mut baseline: Option<(i64, i64, i64)> = None;
    for &n in &parts {
        let ctx = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(n));
        ctx.register_table(
            "fastq",
            Arc::new(FastqTableProvider::new(path.clone(), None)?),
        )?;
        let df = ctx.sql(sql).await?;
        let plan = df.clone().create_physical_plan().await?;
        let scan_parts = scan_partitions(&plan);
        let t0 = Instant::now();
        let batches = df.collect().await?;
        let secs = t0.elapsed().as_secs_f64();
        let b = &batches[0];
        let got = (int(b, 0), int(b, 1), int(b, 2));
        let ok = baseline.is_none_or(|base| base == got);
        baseline.get_or_insert(got);
        println!(
            "partitions={n} reads={} bases={} distinct_names={} time={secs:.3}s scan_partitions={scan_parts} {}",
            got.0,
            got.1,
            got.2,
            if ok { "OK" } else { "MISMATCH" }
        );
        if !ok {
            std::process::exit(1);
        }
    }
    Ok(())
}
