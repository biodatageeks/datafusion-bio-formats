// A VCF record at POS 0 (a telomere) has no variant start in noodles.
// The scan must not panic on it: the start is refused with an error that
// names the record, and the `end` column follows noodles' virtual start of 1.
use datafusion::arrow::array::{Array, UInt32Array};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::prelude::*;
use datafusion_bio_format_core::object_storage::ObjectStorageOptions;
use datafusion_bio_format_vcf::table_provider::VcfTableProvider;
use std::io::Write;
use std::sync::Arc;

fn vcf_text(pos0_ref: &str) -> String {
    format!(
        "##fileformat=VCFv4.5\n##contig=<ID=chr1,length=1000>\n\
         #CHROM\tPOS\tID\tREF\tALT\tQUAL\tFILTER\tINFO\n\
         chr1\t0\t.\t{pos0_ref}\tG\t.\tPASS\t.\n\
         chr1\t10\t.\tA\tG\t.\tPASS\t.\n"
    )
}

async fn query(path: &std::path::Path, sql: &str) -> datafusion::error::Result<Vec<RecordBatch>> {
    let provider = VcfTableProvider::new(
        path.to_str().unwrap().to_string(),
        None,
        None,
        Some(ObjectStorageOptions::default()),
        false,
    )?;
    let ctx = SessionContext::new();
    ctx.register_table("t", Arc::new(provider))?;
    ctx.sql(sql).await?.collect().await
}

#[tokio::test]
async fn pos_zero_in_plain_gzip_is_an_error_not_a_panic() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("pos0.vcf.gz");
    // Plain gzip, not BGZF, which goes through `get_local_vcf`.
    let mut enc = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    enc.write_all(vcf_text("N").as_bytes()).unwrap();
    std::fs::write(&path, enc.finish().unwrap()).unwrap();

    let err = query(&path, "SELECT * FROM t")
        .await
        .expect_err("a POS 0 record has no start and must be refused");
    let msg = err.to_string();
    assert!(msg.contains("POS 0"), "unexpected error: {msg}");
    assert!(msg.contains("chr1"), "error must name the record: {msg}");
}

#[tokio::test]
async fn pos_zero_snv_end_uses_virtual_start() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("pos0.vcf");
    std::fs::write(&path, vcf_text("A")).unwrap();

    let batches = query(&path, "SELECT \"end\" FROM t").await.unwrap();
    let ends: Vec<u32> = batches
        .iter()
        .flat_map(|b| {
            let col = b.column(0).as_any().downcast_ref::<UInt32Array>().unwrap();
            (0..col.len()).map(|i| col.value(i)).collect::<Vec<_>>()
        })
        .collect();
    // Same value as noodles' `variant_end` gives for REF `N` at POS 0.
    assert_eq!(ends, vec![1, 10]);
}
