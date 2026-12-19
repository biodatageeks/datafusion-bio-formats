//! A scalar INFO/FORMAT value that fails to parse must be reported with its
//! key, and must not fail the scan when its key has no column.

use datafusion::arrow::array::{Array, Int32Array, StringArray};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::prelude::*;
use datafusion_bio_format_core::object_storage::{CompressionType, ObjectStorageOptions};
use datafusion_bio_format_vcf::table_provider::VcfTableProvider;
use std::sync::Arc;

const HEADER: &str = r#"##fileformat=VCFv4.3
##contig=<ID=chr1,length=1000>
##INFO=<ID=DP,Number=1,Type=Integer,Description="depth">
##INFO=<ID=END,Number=1,Type=Integer,Description="end">
##FORMAT=<ID=GT,Number=1,Type=String,Description="genotype">
##FORMAT=<ID=GQ,Number=1,Type=Integer,Description="genotype quality">
"#;

fn create_object_storage_options() -> ObjectStorageOptions {
    ObjectStorageOptions {
        allow_anonymous: true,
        enable_request_payer: false,
        max_retries: Some(1),
        timeout: Some(300),
        chunk_size: Some(16),
        concurrent_fetches: Some(8),
        compression_type: Some(CompressionType::NONE),
    }
}

fn fields(names: &[&str]) -> Option<Vec<String>> {
    Some(names.iter().map(|name| (*name).to_string()).collect())
}

/// Writes one record with the given samples and runs `query` over it.
async fn scan(
    info: &str,
    format: &str,
    samples: &[&str],
    info_fields: Option<Vec<String>>,
    format_fields: Option<Vec<String>>,
    query: &str,
) -> Result<Vec<RecordBatch>, String> {
    let temp_dir = tempfile::tempdir().unwrap();
    let path = temp_dir.path().join("input.vcf");
    let names: Vec<String> = (1..=samples.len()).map(|i| format!("S{i}")).collect();
    let contents = format!(
        "{HEADER}#CHROM\tPOS\tID\tREF\tALT\tQUAL\tFILTER\tINFO\tFORMAT\t{}\nchr1\t10\t.\tA\tG\t.\tPASS\t{info}\t{format}\t{}\n",
        names.join("\t"),
        samples.join("\t"),
    );
    std::fs::write(&path, contents).unwrap();

    let table = VcfTableProvider::new(
        path.to_string_lossy().into_owned(),
        info_fields,
        format_fields,
        Some(create_object_storage_options()),
        true,
    )
    .unwrap();
    let ctx = SessionContext::new();
    ctx.register_table("t", Arc::new(table)).unwrap();
    let df = ctx.sql(query).await.map_err(|e| e.to_string())?;
    df.collect().await.map_err(|e| e.to_string())
}

fn row_count(batches: &[RecordBatch]) -> usize {
    batches.iter().map(|batch| batch.num_rows()).sum()
}

fn first_string(batches: &[RecordBatch], column: &str) -> String {
    let array = batches[0].column_by_name(column).unwrap();
    let array = array.as_any().downcast_ref::<StringArray>().unwrap();
    array.value(0).to_string()
}

fn first_int(batches: &[RecordBatch], column: &str) -> i32 {
    let array = batches[0].column_by_name(column).unwrap();
    let array = array.as_any().downcast_ref::<Int32Array>().unwrap();
    array.value(0)
}

#[tokio::test]
async fn selected_scalar_format_error_names_key() {
    for samples in [&["0/1:30.5"][..], &["0/1:30.5", "0/0:20"][..]] {
        let error = scan("DP=7", "GT:GQ", samples, None, None, "SELECT * FROM t")
            .await
            .expect_err("a bad selected GQ must fail the scan");
        assert!(
            error.contains("FORMAT field 'GQ'"),
            "{} sample(s): error does not name GQ: {error}",
            samples.len()
        );
    }
}

#[tokio::test]
async fn selected_scalar_info_error_names_key() {
    let error = scan(
        "DP=7;END=10.5",
        "GT",
        &["0/1"],
        None,
        None,
        "SELECT * FROM t",
    )
    .await
    .expect_err("a bad selected END must fail the scan");
    assert!(
        error.contains("INFO field 'END'"),
        "error does not name END: {error}"
    );
}

#[tokio::test]
async fn unselected_scalar_format_value_does_not_fail_scan() {
    // The bad key comes first or last, so its position must be the one that
    // is skipped, not GT.
    for format in ["GT:GQ", "GQ:GT"] {
        let sample = if format == "GT:GQ" {
            "0/1:30.5"
        } else {
            "30.5:0/1"
        };
        let batches = scan(
            "DP=7",
            format,
            &[sample],
            None,
            fields(&["GT"]),
            "SELECT \"GT\" FROM t",
        )
        .await
        .unwrap_or_else(|e| panic!("{format}: unselected GQ failed the scan: {e}"));
        assert_eq!(row_count(&batches), 1);
        assert_eq!(first_string(&batches, "GT"), "0/1");
    }

    let batches = scan(
        "DP=7",
        "GT:GQ",
        &["0/1:30.5", "0/0:20"],
        None,
        fields(&["GT"]),
        "SELECT * FROM t",
    )
    .await
    .unwrap_or_else(|e| panic!("two samples: unselected GQ failed the scan: {e}"));
    assert_eq!(row_count(&batches), 1);
}

#[tokio::test]
async fn unselected_scalar_info_value_does_not_fail_scan() {
    let batches = scan(
        "DP=7;END=10.5",
        "GT",
        &["0/1"],
        fields(&["DP"]),
        None,
        "SELECT \"DP\" FROM t",
    )
    .await
    .unwrap_or_else(|e| panic!("unselected END failed the scan: {e}"));
    assert_eq!(row_count(&batches), 1);
    assert_eq!(first_int(&batches, "DP"), 7);
}

#[tokio::test]
async fn undeclared_reserved_keys_do_not_fail_scan() {
    // VCF 4.3 reserves NS (INFO) and MQ (FORMAT) as Integers, so noodles
    // parses them although the header does not declare them.
    let batches = scan(
        "DP=7;NS=1.5",
        "GT:MQ",
        &["0/1:30.5"],
        None,
        None,
        "SELECT \"DP\", \"GT\" FROM t",
    )
    .await
    .unwrap_or_else(|e| panic!("undeclared NS/MQ failed the scan: {e}"));
    assert_eq!(row_count(&batches), 1);
    assert_eq!(first_int(&batches, "DP"), 7);
    assert_eq!(first_string(&batches, "GT"), "0/1");
}
