use datafusion::prelude::*;
use datafusion_bio_format_core::object_storage::{CompressionType, ObjectStorageOptions};
use datafusion_bio_format_vcf::storage::get_local_vcf_header;
use datafusion_bio_format_vcf::table_provider::VcfTableProvider;
use std::io::Write;
use std::sync::Arc;

const INDEL: &str = "##GATKCommandLine=<ID=ApplyVQSR,CommandLine=\"ApplyVQSR --mode INDEL\">\n";
const SNP: &str = "##GATKCommandLine=<ID=ApplyVQSR,CommandLine=\"ApplyVQSR --mode SNP\">\n";

fn vcf_text(version: &str) -> String {
    format!(
        "##fileformat=VCFv{version}\n##contig=<ID=chr1,length=1000>\n{INDEL}{SNP}\
         #CHROM\tPOS\tID\tREF\tALT\tQUAL\tFILTER\tINFO\n\
         chr1\t10\t.\tA\tG\t.\tPASS\t.\n\
         chr1\t20\t.\tC\tT\t.\tPASS\t.\n"
    )
}

fn options(compression: CompressionType) -> ObjectStorageOptions {
    ObjectStorageOptions {
        compression_type: Some(compression),
        ..ObjectStorageOptions::default()
    }
}

async fn collect_positions(path: &str, compression: CompressionType) -> Result<Vec<u32>, String> {
    let provider = VcfTableProvider::new(
        path.to_string(),
        None,
        None,
        Some(options(compression)),
        false,
    )
    .map_err(|e| e.to_string())?;
    let ctx = SessionContext::new();
    ctx.register_table("vcf", Arc::new(provider))
        .map_err(|e| e.to_string())?;
    let batches = ctx
        .sql("SELECT start FROM vcf")
        .await
        .map_err(|e| e.to_string())?
        .collect()
        .await
        .map_err(|e| e.to_string())?;
    let mut positions = Vec::new();
    for batch in batches {
        let column = batch
            .column(0)
            .as_any()
            .downcast_ref::<datafusion::arrow::array::UInt32Array>()
            .expect("start is UInt32");
        positions.extend(column.iter().map(|v| v.unwrap()));
    }
    Ok(positions)
}

fn command_line_of_kept_record(header: &noodles_vcf::Header) -> String {
    let key: noodles_vcf::header::record::key::Other = "GATKCommandLine".parse().unwrap();
    let collection = header.other_records().get(&key).expect("GATKCommandLine");
    match collection {
        noodles_vcf::header::record::value::Collection::Structured(map) => {
            assert_eq!(map.len(), 1);
            map.get("ApplyVQSR")
                .expect("ApplyVQSR")
                .other_fields()
                .get("CommandLine")
                .expect("CommandLine")
                .to_string()
        }
        other => panic!("unexpected collection: {other:?}"),
    }
}

#[tokio::test]
async fn vcf42_duplicate_other_id_keeps_first_line() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("dup.vcf");
    std::fs::write(&path, vcf_text("4.2")).unwrap();
    let path = path.to_str().unwrap();

    let positions = collect_positions(path, CompressionType::NONE)
        .await
        .expect("a VCFv4.2 file with a repeated GATKCommandLine ID must load");
    assert_eq!(positions, vec![10, 20]);

    let header = get_local_vcf_header(path.to_string(), options(CompressionType::NONE))
        .await
        .unwrap();
    assert_eq!(
        command_line_of_kept_record(&header),
        "ApplyVQSR --mode INDEL"
    );
}

#[tokio::test]
async fn vcf42_duplicate_other_id_bgzf_keeps_first_line() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("dup.vcf.gz");
    let mut writer = noodles_bgzf::io::Writer::new(std::fs::File::create(&path).unwrap());
    writer.write_all(vcf_text("4.2").as_bytes()).unwrap();
    writer.finish().unwrap();
    let path = path.to_str().unwrap();

    let positions = collect_positions(path, CompressionType::BGZF)
        .await
        .expect("a bgzipped VCFv4.2 file with a repeated GATKCommandLine ID must load");
    assert_eq!(positions, vec![10, 20]);

    let header = get_local_vcf_header(path.to_string(), options(CompressionType::BGZF))
        .await
        .unwrap();
    assert_eq!(
        command_line_of_kept_record(&header),
        "ApplyVQSR --mode INDEL"
    );
}

#[tokio::test]
async fn vcf43_duplicate_other_id_error_names_key_and_id() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("dup.vcf");
    std::fs::write(&path, vcf_text("4.3")).unwrap();
    let path = path.to_str().unwrap();

    let err = get_local_vcf_header(path.to_string(), options(CompressionType::NONE))
        .await
        .expect_err("VCFv4.3 requires unique IDs within a key");
    let message = err.to_string();
    assert!(
        message.contains("GATKCommandLine") && message.contains("ApplyVQSR"),
        "error does not name the key and the ID: {message}"
    );
}
