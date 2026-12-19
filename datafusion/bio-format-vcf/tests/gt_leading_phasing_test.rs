//! VCF 4.4 lets a GT start with a phasing indicator for its first allele.
//! When it is omitted it is implicitly `/` if any later indicator is `/`,
//! and `|` otherwise. An explicit indicator that differs from the implicit one
//! must be kept, or the GT changes its meaning.

use std::fs::File;
use std::sync::Arc;

use datafusion::arrow::array::{Array, ListArray, StringArray, StructArray};
use datafusion::prelude::SessionContext;
use datafusion_bio_format_vcf::table_provider::VcfTableProvider;
use noodles_bcf as bcf;
use noodles_vcf as vcf;
use noodles_vcf::variant::io::Write as _;

const WRITTEN: [&str; 6] = ["|0/1/2", "0/1/2", "/0|1", "0|1", "|0|1", "/0/1"];
const EXPECTED: [&str; 6] = ["|0/1/2", "0/1/2", "/0|1", "0|1", "0|1", "0/1"];

fn vcf_text(sample_names: &[&str]) -> String {
    let mut text = String::from(
        "##fileformat=VCFv4.4\n\
         ##contig=<ID=chr1,length=1000>\n\
         ##FORMAT=<ID=GT,Number=1,Type=String,Description=\"Genotype\">\n\
         #CHROM\tPOS\tID\tREF\tALT\tQUAL\tFILTER\tINFO\tFORMAT",
    );
    for name in sample_names {
        text.push('\t');
        text.push_str(name);
    }
    text.push('\n');
    for (i, gt) in WRITTEN.iter().enumerate() {
        text.push_str(&format!(
            "chr1\t{}\t.\tA\tG,T\t.\tPASS\t.\tGT",
            10 * (i + 1)
        ));
        for _ in sample_names {
            text.push('\t');
            text.push_str(gt);
        }
        text.push('\n');
    }
    text
}

async fn collect_strings(path: &str, sql: &str) -> Result<Vec<String>, Box<dyn std::error::Error>> {
    let provider = VcfTableProvider::new(
        path.to_string(),
        None,
        Some(vec!["GT".to_string()]),
        None,
        true,
    )?;
    let ctx = SessionContext::new();
    ctx.register_table("v", Arc::new(provider))?;
    let batches = ctx.sql(sql).await?.collect().await?;
    let mut values = Vec::new();
    for batch in &batches {
        let column = batch.column(0);
        if let Some(strings) = column.as_any().downcast_ref::<StringArray>() {
            values.extend((0..strings.len()).map(|i| strings.value(i).to_string()));
        } else if let Some(structs) = column.as_any().downcast_ref::<StructArray>() {
            let lists = structs
                .column_by_name("GT")
                .expect("GT in genotypes")
                .as_any()
                .downcast_ref::<ListArray>()
                .expect("GT should be a list");
            for row in 0..lists.len() {
                let list = lists.value(row);
                let strings = list
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .expect("GT list items should be Utf8");
                values.extend((0..strings.len()).map(|i| strings.value(i).to_string()));
            }
        } else {
            panic!("unexpected GT column type {:?}", column.data_type());
        }
    }
    Ok(values)
}

#[tokio::test]
async fn single_sample_gt_keeps_explicit_leading_phasing() -> Result<(), Box<dyn std::error::Error>>
{
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("single.vcf");
    std::fs::write(&path, vcf_text(&["S1"]))?;

    let got = collect_strings(
        path.to_str().unwrap(),
        "SELECT \"GT\" FROM v ORDER BY start",
    )
    .await?;
    assert_eq!(got, EXPECTED);
    Ok(())
}

#[tokio::test]
async fn multi_sample_gt_keeps_explicit_leading_phasing() -> Result<(), Box<dyn std::error::Error>>
{
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("multi.vcf");
    std::fs::write(&path, vcf_text(&["S1", "S2"]))?;

    let got = collect_strings(
        path.to_str().unwrap(),
        "SELECT genotypes FROM v ORDER BY start",
    )
    .await?;
    let expected: Vec<&str> = EXPECTED.iter().flat_map(|gt| [*gt, *gt]).collect();
    assert_eq!(got, expected);
    Ok(())
}

#[tokio::test]
async fn bcf_gt_keeps_explicit_leading_phasing() -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let vcf_path = dir.path().join("single.vcf");
    let bcf_path = dir.path().join("single.bcf");
    std::fs::write(&vcf_path, vcf_text(&["S1"]))?;

    let mut reader = vcf::io::reader::Builder::default().build_from_path(&vcf_path)?;
    let header = reader.read_header()?;
    let mut writer = bcf::io::Writer::new(File::create(&bcf_path)?);
    writer.write_header(&header)?;
    for result in reader.records() {
        writer.write_variant_record(&header, &result?)?;
    }
    writer.try_finish()?;

    let got = collect_strings(
        bcf_path.to_str().unwrap(),
        "SELECT \"GT\" FROM v ORDER BY start",
    )
    .await?;
    assert_eq!(got, EXPECTED);
    Ok(())
}

#[tokio::test]
async fn bcf_before_4_4_ignores_first_allele_phase_bit() -> Result<(), Box<dyn std::error::Error>> {
    // Written by bcftools 1.21 from a VCFv4.2 file. htslib sets the first
    // allele's phase bit to 0 (`0|1` is `0x02,0x05`), and before VCF 4.4 that
    // bit carries no meaning, so it must not show up as a leading `/`.
    let path = format!(
        "{}/tests/data/gt_phasing_htslib_v42.bcf",
        env!("CARGO_MANIFEST_DIR")
    );
    let got = collect_strings(&path, "SELECT genotypes FROM v ORDER BY start").await?;
    assert_eq!(got, ["0|1", "1/1", "./.", "0/.", ".|1", "1|."]);
    Ok(())
}
