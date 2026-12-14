//! Integration tests for VCF write functionality

use datafusion::arrow::array::{
    Float64Array, Int8Array, Int32Array, Int32Builder, LargeListBuilder, LargeStringBuilder,
    ListArray, ListBuilder, RecordBatch, StringArray, StringBuilder, StringViewBuilder,
    StructArray, UInt32Array,
};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::catalog::TableProvider;
use datafusion::datasource::MemTable;
use datafusion::prelude::*;
use datafusion_bio_format_core::metadata::{
    AltAlleleMetadata, ContigMetadata, FilterMetadata, GENOTYPE_OUTPUT_MODE_KEY,
    GENOTYPE_SAMPLE_NAMES_KEY, VCF_ALTERNATIVE_ALLELES_KEY, VCF_CONTIGS_KEY,
    VCF_FIELD_DESCRIPTION_KEY, VCF_FIELD_FIELD_TYPE_KEY, VCF_FIELD_FORMAT_ID_KEY,
    VCF_FIELD_NUMBER_KEY, VCF_FIELD_TYPE_KEY, VCF_FILE_FORMAT_KEY, VCF_FILTERS_KEY,
    VCF_FORMAT_FIELDS_KEY, VCF_SAMPLE_NAMES_KEY, VcfFieldMetadata, from_json_string,
    to_json_string,
};
use datafusion_bio_format_vcf::table_provider::VcfTableProvider;
use datafusion_bio_format_vcf::writer::VcfCompressionType;
use std::sync::Arc;
use tokio::fs;

/// Sample VCF with INFO and FORMAT fields for round-trip testing
const SAMPLE_VCF_ROUNDTRIP: &str = r#"##fileformat=VCFv4.3
##INFO=<ID=DP,Number=1,Type=Integer,Description="Total read depth">
##INFO=<ID=AF,Number=A,Type=Float,Description="Allele frequency">
##INFO=<ID=DB,Number=0,Type=Flag,Description="dbSNP membership">
##FORMAT=<ID=GT,Number=1,Type=String,Description="Genotype">
##FORMAT=<ID=DP,Number=1,Type=Integer,Description="Sample read depth">
##FORMAT=<ID=GQ,Number=1,Type=Integer,Description="Genotype quality">
#CHROM	POS	ID	REF	ALT	QUAL	FILTER	INFO	FORMAT	Sample1	Sample2
chr1	100	rs1	A	T	60	PASS	DP=50;AF=0.25;DB	GT:DP:GQ	0/1:20:99	1/1:30:95
chr1	200	rs2	G	C	80	PASS	DP=60;AF=0.10	GT:DP:GQ	0/0:25:99	0/1:35:90
"#;

/// Simple VCF for basic write tests
const SIMPLE_VCF: &str = r#"##fileformat=VCFv4.3
##INFO=<ID=DP,Number=1,Type=Integer,Description="Read Depth">
#CHROM	POS	ID	REF	ALT	QUAL	FILTER	INFO
chr1	100	rs1	A	T	30	PASS	DP=50
chr1	200	rs2	G	C	40	PASS	DP=60
"#;

async fn create_test_vcf(name: &str, content: &str) -> std::io::Result<String> {
    let path = format!("/tmp/test_write_{name}.vcf");
    fs::write(&path, content).await?;
    Ok(path)
}

async fn cleanup_files(paths: &[&str]) {
    for path in paths {
        let _ = fs::remove_file(path).await;
    }
}

fn create_read_provider(
    path: &str,
    info_fields: Option<Vec<String>>,
    format_fields: Option<Vec<String>>,
) -> VcfTableProvider {
    VcfTableProvider::new(
        path.to_string(),
        info_fields,
        format_fields,
        None, // object_storage_options
        true, // coordinate_system_zero_based
    )
    .unwrap()
}

#[tokio::test]
async fn test_write_vcf_basic() {
    let input_path = create_test_vcf("basic_input", SIMPLE_VCF).await.unwrap();
    let output_path = "/tmp/test_write_basic_output.vcf";

    let ctx = SessionContext::new();

    // Register source table (reads from existing file)
    let source = create_read_provider(&input_path, Some(vec!["DP".to_string()]), None);
    let source_schema = source.schema();
    let sample_names: Vec<String> = vec![];
    ctx.register_table("source", Arc::new(source)).unwrap();

    // Register destination table using write-only constructor
    let dest = VcfTableProvider::new_for_write(
        output_path.to_string(),
        source_schema,
        vec!["DP".to_string()],
        vec![],
        sample_names,
        true,
    );
    ctx.register_table("dest", Arc::new(dest)).unwrap();

    // Write data
    let result = ctx
        .sql("INSERT OVERWRITE dest SELECT * FROM source")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    // Verify count
    assert_eq!(result.len(), 1);
    let count = result[0]
        .column(0)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::UInt64Array>()
        .unwrap()
        .value(0);
    assert_eq!(count, 2);

    // Read back and verify
    let content = fs::read_to_string(output_path).await.unwrap();
    assert!(content.contains("##fileformat=VCF"));
    assert!(content.contains("#CHROM\tPOS"));
    assert!(content.contains("chr1\t100"));
    assert!(content.contains("chr1\t200"));

    cleanup_files(&[&input_path, output_path]).await;
}

#[tokio::test]
async fn test_write_vcf_rejects_lossy_dosage_gt_before_creating_output() {
    let dir = tempfile::tempdir().unwrap();
    let output_path = dir.path().join("dosage.vcf");

    let mut gt_metadata = std::collections::HashMap::new();
    gt_metadata.insert(VCF_FIELD_FORMAT_ID_KEY.to_string(), "GT".to_string());
    let mut schema_metadata = std::collections::HashMap::new();
    schema_metadata.insert(GENOTYPE_OUTPUT_MODE_KEY.to_string(), "dosage".to_string());
    let schema = Arc::new(Schema::new_with_metadata(
        vec![
            Field::new("chrom", DataType::Utf8, false),
            Field::new("start", DataType::UInt32, false),
            Field::new("end", DataType::UInt32, false),
            Field::new("id", DataType::Utf8, true),
            Field::new("ref", DataType::Utf8, false),
            Field::new("alt", DataType::Utf8, false),
            Field::new("qual", DataType::Float64, true),
            Field::new("filter", DataType::Utf8, true),
            Field::new("GT", DataType::Int8, true).with_metadata(gt_metadata),
        ],
        schema_metadata,
    ));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(StringArray::from(vec!["chr1"])),
            Arc::new(UInt32Array::from(vec![9u32])),
            Arc::new(UInt32Array::from(vec![10u32])),
            Arc::new(StringArray::from(vec![Some("rs1")])),
            Arc::new(StringArray::from(vec!["A"])),
            Arc::new(StringArray::from(vec!["C"])),
            Arc::new(Float64Array::from(vec![Some(50.0)])),
            Arc::new(StringArray::from(vec![Some("PASS")])),
            Arc::new(Int8Array::from(vec![Some(1)])),
        ],
    )
    .unwrap();

    let context = SessionContext::new();
    let source = MemTable::try_new(schema.clone(), vec![vec![batch]]).unwrap();
    context.register_table("source", Arc::new(source)).unwrap();
    let destination = VcfTableProvider::new_for_write(
        output_path.to_string_lossy().into_owned(),
        schema,
        vec![],
        vec!["GT".to_string()],
        vec!["S1".to_string()],
        true,
    );
    context
        .register_table("dest", Arc::new(destination))
        .unwrap();

    let error = match context
        .sql("INSERT OVERWRITE dest SELECT * FROM source")
        .await
    {
        Ok(frame) => frame
            .collect()
            .await
            .expect_err("dosage GT must not be serialized as missing VCF calls")
            .to_string(),
        Err(error) => error.to_string(),
    };
    assert!(
        error.contains("VCF serialization does not support genotype dosage input"),
        "unexpected error: {error}"
    );
    assert!(
        !output_path.exists(),
        "an invalid dosage write must not create or truncate its destination"
    );
}

/// A header carrying everything the typed metadata model cannot express.
const LOSSY_HEADER_VCF: &str = r#"##fileformat=VCFv4.2
##FILTER=<ID=PASS,Description="All filters passed">
##fileDate=20160824
##source=myCaller-1.2
##reference=file:///GRCh38.fa
##contig=<ID=chr1,length=248956422,assembly=GRCh38,md5=abc123>
##INFO=<ID=DP,Number=1,Type=Integer,Description="Read Depth">
##bcftools_normVersion=1.21+htslib-1.21
##bcftools_normCommand=norm -m -both; Date=Mon Jul 27 20:15:24 2026
#CHROM	POS	ID	REF	ALT	QUAL	FILTER	INFO
chr1	100	.	A	G	50	PASS	DP=10
"#;

/// Every one of these lines is dropped by header reconstruction: the typed model
/// has no slot for `##fileDate`/`##source`/`##reference`/`##bcftools_*`, it
/// suppresses `##FILTER=<ID=PASS>` as implicit, and it rebuilds `##contig` from
/// ID and length alone. Verbatim passthrough is the only way to keep them.
#[tokio::test]
async fn test_write_vcf_preserves_untyped_header_lines() {
    let input_path = create_test_vcf("lossy_header_input", LOSSY_HEADER_VCF)
        .await
        .unwrap();
    let output_path = "/tmp/test_write_lossy_header_output.vcf";

    let ctx = SessionContext::new();
    let source = create_read_provider(&input_path, Some(vec!["DP".to_string()]), None);
    let source_schema = source.schema();
    ctx.register_table("source", Arc::new(source)).unwrap();

    let dest = VcfTableProvider::new_for_write(
        output_path.to_string(),
        source_schema,
        vec!["DP".to_string()],
        vec![],
        vec![],
        true,
    );
    ctx.register_table("dest", Arc::new(dest)).unwrap();
    ctx.sql("INSERT OVERWRITE dest SELECT * FROM source")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    let content = fs::read_to_string(output_path).await.unwrap();
    let written: Vec<&str> = content
        .lines()
        .take_while(|l| !l.starts_with("#CHROM"))
        .collect();
    let expected: Vec<&str> = LOSSY_HEADER_VCF
        .lines()
        .take_while(|l| !l.starts_with("#CHROM"))
        .collect();

    assert_eq!(
        written, expected,
        "source header must be re-emitted verbatim and in order"
    );

    cleanup_files(&[&input_path, output_path]).await;
}

#[tokio::test]
async fn test_write_vcf_preserves_info_description() {
    let input_path = create_test_vcf("desc_input", SIMPLE_VCF).await.unwrap();
    let output_path = "/tmp/test_write_desc_output.vcf";

    let ctx = SessionContext::new();

    // Register source table
    let source = create_read_provider(&input_path, Some(vec!["DP".to_string()]), None);
    let source_schema = source.schema();
    ctx.register_table("source", Arc::new(source)).unwrap();

    // Register dest with write-only constructor
    let dest = VcfTableProvider::new_for_write(
        output_path.to_string(),
        source_schema,
        vec!["DP".to_string()],
        vec![],
        vec![],
        true,
    );
    ctx.register_table("dest", Arc::new(dest)).unwrap();

    // Write data
    ctx.sql("INSERT OVERWRITE dest SELECT * FROM source")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    // Read output and verify header contains original description
    let content = fs::read_to_string(output_path).await.unwrap();
    assert!(
        content.contains("Description=\"Read Depth\""),
        "Output should preserve original INFO description. Got: {content}"
    );

    cleanup_files(&[&input_path, output_path]).await;
}

#[tokio::test]
async fn test_write_vcf_multi_sample() {
    let input_path = create_test_vcf("multi_input", SAMPLE_VCF_ROUNDTRIP)
        .await
        .unwrap();
    let output_path = "/tmp/test_write_multi_output.vcf";

    let ctx = SessionContext::new();

    // Register source table with INFO and FORMAT fields
    let source = create_read_provider(
        &input_path,
        Some(vec!["DP".to_string(), "AF".to_string(), "DB".to_string()]),
        Some(vec!["GT".to_string(), "DP".to_string(), "GQ".to_string()]),
    );
    let source_schema = source.schema();
    let sample_names = vec!["Sample1".to_string(), "Sample2".to_string()];
    ctx.register_table("source", Arc::new(source)).unwrap();

    // Register destination table with write-only constructor
    let dest = VcfTableProvider::new_for_write(
        output_path.to_string(),
        source_schema,
        vec!["DP".to_string(), "AF".to_string(), "DB".to_string()],
        vec!["GT".to_string(), "DP".to_string(), "GQ".to_string()],
        sample_names,
        true,
    );
    ctx.register_table("dest", Arc::new(dest)).unwrap();

    // Write data
    ctx.sql("INSERT OVERWRITE dest SELECT * FROM source")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    // Read output and verify
    let content = fs::read_to_string(output_path).await.unwrap();

    // Check header metadata is preserved
    assert!(content.contains("##INFO=<ID=DP"));
    assert!(content.contains("##INFO=<ID=AF"));
    assert!(content.contains("##FORMAT=<ID=GT"));
    assert!(content.contains("##FORMAT=<ID=DP"));

    // Check sample names in header
    assert!(content.contains("Sample1"));
    assert!(content.contains("Sample2"));

    // Check data rows
    assert!(content.contains("chr1\t100"));
    assert!(content.contains("0/1")); // Sample1 GT
    assert!(content.contains("1/1")); // Sample2 GT

    cleanup_files(&[&input_path, output_path]).await;
}

#[tokio::test]
async fn test_insert_overwrite_with_inferred_fields_preserves_info_and_format() {
    let source_path = create_test_vcf("infer_fields_source", SAMPLE_VCF_ROUNDTRIP)
        .await
        .unwrap();
    // Destination must exist so VcfTableProvider::new keeps info_fields/format_fields as None.
    let output_path = create_test_vcf("infer_fields_dest", SAMPLE_VCF_ROUNDTRIP)
        .await
        .unwrap();

    let ctx = SessionContext::new();

    let source = create_read_provider(
        &source_path,
        Some(vec!["DP".to_string(), "AF".to_string(), "DB".to_string()]),
        Some(vec!["GT".to_string(), "DP".to_string(), "GQ".to_string()]),
    );
    ctx.register_table("source", Arc::new(source)).unwrap();

    // Keep None/None to validate inference from schema during INSERT OVERWRITE.
    let dest = create_read_provider(&output_path, None, None);
    ctx.register_table("dest", Arc::new(dest)).unwrap();

    ctx.sql("INSERT OVERWRITE dest SELECT * FROM source")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    let content = fs::read_to_string(&output_path).await.unwrap();

    // INFO/FORMAT headers and per-record values should be preserved.
    assert!(content.contains("##INFO=<ID=DP"));
    assert!(content.contains("##INFO=<ID=AF"));
    assert!(content.contains("##FORMAT=<ID=GT"));
    assert!(content.contains("##FORMAT=<ID=DP"));
    assert!(content.contains("GT:DP:GQ"));
    assert!(content.contains("0/1:20:99"));
    assert!(content.contains("1/1:30:95"));

    cleanup_files(&[&source_path, &output_path]).await;
}

#[tokio::test]
async fn test_write_vcf_multisample_large_list_roundtrip_preserves_gt_values() {
    let output_path = "/tmp/test_write_multisample_large_list_roundtrip.vcf";

    let mut gt_metadata = std::collections::HashMap::new();
    gt_metadata.insert(
        VCF_FIELD_DESCRIPTION_KEY.to_string(),
        "Genotype".to_string(),
    );
    gt_metadata.insert(VCF_FIELD_TYPE_KEY.to_string(), "String".to_string());
    gt_metadata.insert(VCF_FIELD_NUMBER_KEY.to_string(), "1".to_string());
    gt_metadata.insert(VCF_FIELD_FORMAT_ID_KEY.to_string(), "GT".to_string());

    // Columnar schema: genotypes: Struct<GT: List<Utf8>>
    let gt_list_field = Field::new(
        "GT",
        DataType::List(Arc::new(Field::new("item", DataType::Utf8, true))),
        true,
    )
    .with_metadata(gt_metadata);

    let schema = Arc::new(Schema::new(vec![
        Field::new("chrom", DataType::Utf8, false),
        Field::new("start", DataType::UInt32, false),
        Field::new("end", DataType::UInt32, false),
        Field::new("id", DataType::Utf8, true),
        Field::new("ref", DataType::Utf8, false),
        Field::new("alt", DataType::Utf8, false),
        Field::new("qual", DataType::Float64, true),
        Field::new("filter", DataType::Utf8, true),
        Field::new(
            "genotypes",
            DataType::Struct(vec![gt_list_field.clone()].into()),
            true,
        ),
    ]));

    // Build columnar genotypes: GT = ["0/1", "1/1"]
    let mut gt_builder = ListBuilder::new(StringBuilder::new());
    gt_builder.values().append_value("0/1");
    gt_builder.values().append_value("1/1");
    gt_builder.append(true);
    let gt_array = Arc::new(gt_builder.finish()) as Arc<dyn datafusion::arrow::array::Array>;

    let genotypes =
        Arc::new(StructArray::try_new(vec![gt_list_field].into(), vec![gt_array], None).unwrap());

    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(StringArray::from(vec!["chr1"])),
            Arc::new(UInt32Array::from(vec![99u32])),
            Arc::new(UInt32Array::from(vec![100u32])),
            Arc::new(StringArray::from(vec![Some("rs1")])),
            Arc::new(StringArray::from(vec!["A"])),
            Arc::new(StringArray::from(vec!["T"])),
            Arc::new(Float64Array::from(vec![Some(60.0)])),
            Arc::new(StringArray::from(vec![Some("PASS")])),
            genotypes,
        ],
    )
    .unwrap();

    let ctx = SessionContext::new();
    let source = MemTable::try_new(schema.clone(), vec![vec![batch]]).unwrap();
    ctx.register_table("source", Arc::new(source)).unwrap();

    let dest = VcfTableProvider::new_for_write(
        output_path.to_string(),
        schema,
        vec![],
        vec!["GT".to_string()],
        vec!["Sample1".to_string(), "Sample2".to_string()],
        true,
    );
    ctx.register_table("dest", Arc::new(dest)).unwrap();

    ctx.sql("INSERT OVERWRITE dest SELECT * FROM source")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    let content = fs::read_to_string(output_path).await.unwrap();
    assert!(content.contains("##FORMAT=<ID=GT"));
    assert!(content.contains("GT\t0/1\t1/1"));

    let roundtrip = create_read_provider(output_path, Some(vec![]), Some(vec!["GT".to_string()]));
    let ctx_read = SessionContext::new();
    ctx_read.register_table("rt", Arc::new(roundtrip)).unwrap();

    let batches = ctx_read
        .sql("SELECT genotypes FROM rt")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    // Columnar layout: genotypes is a StructArray with List<Utf8> children
    let genotypes = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<StructArray>()
        .unwrap();
    let gt_list = genotypes
        .column_by_name("GT")
        .unwrap()
        .as_any()
        .downcast_ref::<ListArray>()
        .unwrap();
    let row0_gt = gt_list.value(0);
    let gts = row0_gt.as_any().downcast_ref::<StringArray>().unwrap();

    assert_eq!(gts.value(0), "0/1");
    assert_eq!(gts.value(1), "1/1");

    cleanup_files(&[output_path]).await;
}

#[tokio::test]
async fn test_write_vcf_coordinate_conversion() {
    let input_path = create_test_vcf("coord_input", SIMPLE_VCF).await.unwrap();
    let output_path = "/tmp/test_write_coord_output.vcf";

    let ctx = SessionContext::new();

    // Read with 0-based coordinates
    let source = create_read_provider(&input_path, Some(vec!["DP".to_string()]), None);
    let source_schema = source.schema();
    ctx.register_table("source", Arc::new(source)).unwrap();

    // Write with 0-based coordinates (should convert back to 1-based in VCF)
    let dest = VcfTableProvider::new_for_write(
        output_path.to_string(),
        source_schema,
        vec!["DP".to_string()],
        vec![],
        vec![],
        true,
    );
    ctx.register_table("dest", Arc::new(dest)).unwrap();

    ctx.sql("INSERT OVERWRITE dest SELECT * FROM source")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    // Verify positions are 1-based in output (100, 200)
    let content = fs::read_to_string(output_path).await.unwrap();
    assert!(
        content.contains("chr1\t100\t"),
        "Position should be 1-based (100)"
    );
    assert!(
        content.contains("chr1\t200\t"),
        "Position should be 1-based (200)"
    );

    cleanup_files(&[&input_path, output_path]).await;
}

#[tokio::test]
async fn test_write_vcf_with_filter() {
    let input_path = create_test_vcf("filter_input", SIMPLE_VCF).await.unwrap();
    let output_path = "/tmp/test_write_filter_output.vcf";

    let ctx = SessionContext::new();

    let source = create_read_provider(&input_path, Some(vec!["DP".to_string()]), None);
    let source_schema = source.schema();
    ctx.register_table("source", Arc::new(source)).unwrap();

    let dest = VcfTableProvider::new_for_write(
        output_path.to_string(),
        source_schema,
        vec!["DP".to_string()],
        vec![],
        vec![],
        true,
    );
    ctx.register_table("dest", Arc::new(dest)).unwrap();

    // Filter to only include first record (0-based start = 99)
    ctx.sql("INSERT OVERWRITE dest SELECT * FROM source WHERE start = 99")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    let content = fs::read_to_string(output_path).await.unwrap();
    assert!(content.contains("chr1\t100\t"));
    assert!(!content.contains("chr1\t200\t"));

    cleanup_files(&[&input_path, output_path]).await;
}

#[tokio::test]
async fn test_compression_type_detection() {
    assert_eq!(
        VcfCompressionType::from_path("test.vcf"),
        VcfCompressionType::Plain
    );
    assert_eq!(
        VcfCompressionType::from_path("test.vcf.gz"),
        VcfCompressionType::Gzip
    );
    assert_eq!(
        VcfCompressionType::from_path("test.vcf.bgz"),
        VcfCompressionType::Bgzf
    );
    assert_eq!(
        VcfCompressionType::from_path("test.vcf.bgzf"),
        VcfCompressionType::Bgzf
    );
}

#[tokio::test]
async fn test_schema_field_metadata_preserved() {
    let input_path = create_test_vcf("meta_input", SAMPLE_VCF_ROUNDTRIP)
        .await
        .unwrap();

    // Create table provider and check schema metadata
    let provider = VcfTableProvider::new(
        input_path.clone(),
        Some(vec!["DP".to_string(), "AF".to_string()]),
        Some(vec!["GT".to_string()]),
        None,
        true,
    )
    .unwrap();

    let schema = provider.schema();

    // Check INFO field metadata using new bio.vcf.field.* keys
    let dp_field = schema.field_with_name("DP").unwrap();
    let dp_metadata = dp_field.metadata();
    assert_eq!(
        dp_metadata.get(VCF_FIELD_DESCRIPTION_KEY),
        Some(&"Total read depth".to_string())
    );
    assert_eq!(
        dp_metadata.get(VCF_FIELD_TYPE_KEY),
        Some(&"Integer".to_string())
    );
    assert_eq!(
        dp_metadata.get(VCF_FIELD_NUMBER_KEY),
        Some(&"1".to_string())
    );

    let af_field = schema.field_with_name("AF").unwrap();
    let af_metadata = af_field.metadata();
    assert_eq!(
        af_metadata.get(VCF_FIELD_DESCRIPTION_KEY),
        Some(&"Allele frequency".to_string())
    );
    assert_eq!(
        af_metadata.get(VCF_FIELD_TYPE_KEY),
        Some(&"Float".to_string())
    );
    assert_eq!(
        af_metadata.get(VCF_FIELD_NUMBER_KEY),
        Some(&"A".to_string())
    );

    // Check FORMAT field metadata in columnar multisample schema
    let genotypes = schema.field_with_name("genotypes").unwrap();
    let struct_fields = match genotypes.data_type() {
        DataType::Struct(fields) => fields,
        other => panic!("expected Struct for genotypes, got {other:?}"),
    };
    let gt_field = struct_fields.iter().find(|f| f.name() == "GT").unwrap();
    let gt_metadata = gt_field.metadata();
    assert_eq!(
        gt_metadata.get(VCF_FIELD_DESCRIPTION_KEY),
        Some(&"Genotype".to_string())
    );
    assert_eq!(
        gt_metadata.get(VCF_FIELD_FORMAT_ID_KEY),
        Some(&"GT".to_string())
    );

    // Check schema-level FORMAT metadata map for nested multisample schemas
    let format_fields_json = schema
        .metadata()
        .get(VCF_FORMAT_FIELDS_KEY)
        .expect("schema should include bio.vcf.format_fields metadata");
    let format_fields =
        from_json_string::<std::collections::HashMap<String, VcfFieldMetadata>>(format_fields_json)
            .expect("bio.vcf.format_fields should be valid JSON");
    let gt_def = format_fields.get("GT").expect("GT should be present");
    assert_eq!(gt_def.number, "1");
    assert_eq!(gt_def.field_type, "String");
    assert_eq!(gt_def.description, "Genotype");

    cleanup_files(&[&input_path]).await;
}

#[tokio::test]
async fn test_multisample_schema_metadata_exposes_format_descriptions() {
    let input_path = create_test_vcf("multisample_format_meta", SAMPLE_VCF_ROUNDTRIP)
        .await
        .unwrap();

    let provider = VcfTableProvider::new(
        input_path.clone(),
        Some(vec!["DP".to_string(), "AF".to_string()]),
        Some(vec!["GT".to_string(), "DP".to_string(), "GQ".to_string()]),
        None,
        true,
    )
    .unwrap();
    let schema = provider.schema();

    let format_fields_json = schema
        .metadata()
        .get(VCF_FORMAT_FIELDS_KEY)
        .expect("schema should include bio.vcf.format_fields metadata");
    let format_fields =
        from_json_string::<std::collections::HashMap<String, VcfFieldMetadata>>(format_fields_json)
            .expect("bio.vcf.format_fields should be valid JSON");

    let gt = format_fields.get("GT").expect("GT should be present");
    assert_eq!(gt.number, "1");
    assert_eq!(gt.field_type, "String");
    assert_eq!(gt.description, "Genotype");

    let dp = format_fields.get("DP").expect("DP should be present");
    assert_eq!(dp.number, "1");
    assert_eq!(dp.field_type, "Integer");
    assert_eq!(dp.description, "Sample read depth");

    cleanup_files(&[&input_path]).await;
}

#[tokio::test]
async fn test_header_metadata_roundtrip() {
    const FULL_HEADER_VCF: &str = r#"##fileformat=VCFv4.3
##FILTER=<ID=LowQual,Description="Low quality">
##contig=<ID=chr1,length=249250621>
##ALT=<ID=DEL,Description="Deletion">
##INFO=<ID=DP,Number=1,Type=Integer,Description="Read Depth">
#CHROM	POS	ID	REF	ALT	QUAL	FILTER	INFO
chr1	100	.	A	T	30	PASS	DP=50
"#;

    let input_path = create_test_vcf("header_meta", FULL_HEADER_VCF)
        .await
        .unwrap();

    let provider = create_read_provider(&input_path, Some(vec!["DP".to_string()]), None);

    let schema = provider.schema();
    let metadata = schema.metadata();

    // Verify file format
    assert_eq!(metadata.get(VCF_FILE_FORMAT_KEY).unwrap(), "VCFv4.3");

    // Verify filters using shared utilities
    let filters_json = metadata.get(VCF_FILTERS_KEY).unwrap();
    let filters = from_json_string::<Vec<FilterMetadata>>(filters_json).unwrap();
    assert!(
        filters
            .iter()
            .any(|f| f.id == "LowQual" && f.description == "Low quality")
    );

    // Verify contigs using shared utilities
    let contigs_json = metadata.get(VCF_CONTIGS_KEY).unwrap();
    let contigs = from_json_string::<Vec<ContigMetadata>>(contigs_json).unwrap();
    assert!(
        contigs
            .iter()
            .any(|c| c.id == "chr1" && c.length == Some(249250621))
    );

    // Verify ALT using shared utilities
    let alts_json = metadata.get(VCF_ALTERNATIVE_ALLELES_KEY).unwrap();
    let alts = from_json_string::<Vec<AltAlleleMetadata>>(alts_json).unwrap();
    assert!(
        alts.iter()
            .any(|a| a.id == "DEL" && a.description == "Deletion")
    );

    // Verify samples
    let samples_json = metadata.get(VCF_SAMPLE_NAMES_KEY).unwrap();
    let samples = from_json_string::<Vec<String>>(samples_json).unwrap();
    assert_eq!(samples.len(), 0); // No samples in this VCF

    cleanup_files(&[&input_path]).await;
}

/// Tests writing from a `named_struct()` transformed query where the genotypes
/// struct has no sample name metadata. The writer should infer sample count from
/// list lengths in the first batch and generate SAMPLE_0, SAMPLE_1, ... names.
#[tokio::test]
async fn test_write_vcf_from_named_struct_genotypes() {
    let output_path = "/tmp/test_write_named_struct_genotypes.vcf";

    // Build a genotypes struct column with NO sample name metadata (simulates named_struct)
    let gt_list_field = Field::new(
        "GT",
        DataType::List(Arc::new(Field::new("item", DataType::Utf8, true))),
        true,
    );

    let schema = Arc::new(Schema::new(vec![
        Field::new("chrom", DataType::Utf8, false),
        Field::new("start", DataType::UInt32, false),
        Field::new("end", DataType::UInt32, false),
        Field::new("id", DataType::Utf8, true),
        Field::new("ref", DataType::Utf8, false),
        Field::new("alt", DataType::Utf8, false),
        Field::new("qual", DataType::Float64, true),
        Field::new("filter", DataType::Utf8, true),
        Field::new(
            "genotypes",
            DataType::Struct(vec![gt_list_field.clone()].into()),
            true,
        ),
    ]));

    // Build GT = ["0/1", "1/1"] for 2 samples
    let mut gt_builder = ListBuilder::new(StringBuilder::new());
    gt_builder.values().append_value("0/1");
    gt_builder.values().append_value("1/1");
    gt_builder.append(true);
    // Second row
    gt_builder.values().append_value("0/0");
    gt_builder.values().append_value("0/1");
    gt_builder.append(true);
    let gt_array = Arc::new(gt_builder.finish()) as Arc<dyn datafusion::arrow::array::Array>;

    let genotypes =
        Arc::new(StructArray::try_new(vec![gt_list_field].into(), vec![gt_array], None).unwrap());

    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(StringArray::from(vec!["chr1", "chr1"])),
            Arc::new(UInt32Array::from(vec![99u32, 199])),
            Arc::new(UInt32Array::from(vec![100u32, 200])),
            Arc::new(StringArray::from(vec![Some("rs1"), Some("rs2")])),
            Arc::new(StringArray::from(vec!["A", "G"])),
            Arc::new(StringArray::from(vec!["T", "C"])),
            Arc::new(Float64Array::from(vec![Some(60.0), Some(80.0)])),
            Arc::new(StringArray::from(vec![Some("PASS"), Some("PASS")])),
            genotypes,
        ],
    )
    .unwrap();

    let ctx = SessionContext::new();
    let source = MemTable::try_new(schema.clone(), vec![vec![batch]]).unwrap();
    ctx.register_table("source", Arc::new(source)).unwrap();

    // Destination has empty sample_names and format_fields — will fall back to input schema
    let dest = VcfTableProvider::new_for_write(
        output_path.to_string(),
        schema,
        vec![],
        vec![],
        vec![], // empty sample_names triggers inference
        true,
    );
    ctx.register_table("dest", Arc::new(dest)).unwrap();

    ctx.sql("INSERT OVERWRITE dest SELECT * FROM source")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    let content = fs::read_to_string(output_path).await.unwrap();

    // Header should have FORMAT and generated sample names
    assert!(
        content.contains("FORMAT\tSAMPLE_0\tSAMPLE_1"),
        "Expected FORMAT\\tSAMPLE_0\\tSAMPLE_1 in header. Got:\n{content}"
    );
    assert!(
        content.contains("##FORMAT=<ID=GT"),
        "Expected GT FORMAT header line. Got:\n{content}"
    );
    // Data rows should have per-sample GT values
    assert!(
        content.contains("GT\t0/1\t1/1"),
        "Expected GT values for row 1. Got:\n{content}"
    );
    assert!(
        content.contains("GT\t0/0\t0/1"),
        "Expected GT values for row 2. Got:\n{content}"
    );

    cleanup_files(&[output_path]).await;
}

/// Tests that shared genotype sample metadata is sufficient for VCF writing.
#[tokio::test]
async fn test_write_vcf_input_shared_schema_metadata_fallback() {
    let output_path = "/tmp/test_write_input_schema_metadata_fallback.vcf";

    let gt_list_field = Field::new(
        "GT",
        DataType::List(Arc::new(Field::new("item", DataType::Utf8, true))),
        true,
    );

    // Genotypes field WITH sample name metadata
    let mut genotypes_metadata = std::collections::HashMap::new();
    genotypes_metadata.insert(
        GENOTYPE_SAMPLE_NAMES_KEY.to_string(),
        to_json_string(&vec!["NA12878".to_string(), "NA12891".to_string()]),
    );

    let schema = Arc::new(Schema::new(vec![
        Field::new("chrom", DataType::Utf8, false),
        Field::new("start", DataType::UInt32, false),
        Field::new("end", DataType::UInt32, false),
        Field::new("id", DataType::Utf8, true),
        Field::new("ref", DataType::Utf8, false),
        Field::new("alt", DataType::Utf8, false),
        Field::new("qual", DataType::Float64, true),
        Field::new("filter", DataType::Utf8, true),
        Field::new(
            "genotypes",
            DataType::Struct(vec![gt_list_field.clone()].into()),
            true,
        )
        .with_metadata(genotypes_metadata),
    ]));

    // Build GT = ["0/1", "1/1"]
    let mut gt_builder = ListBuilder::new(StringBuilder::new());
    gt_builder.values().append_value("0/1");
    gt_builder.values().append_value("1/1");
    gt_builder.append(true);
    let gt_array = Arc::new(gt_builder.finish()) as Arc<dyn datafusion::arrow::array::Array>;

    let genotypes =
        Arc::new(StructArray::try_new(vec![gt_list_field].into(), vec![gt_array], None).unwrap());

    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(StringArray::from(vec!["chr1"])),
            Arc::new(UInt32Array::from(vec![99u32])),
            Arc::new(UInt32Array::from(vec![100u32])),
            Arc::new(StringArray::from(vec![Some("rs1")])),
            Arc::new(StringArray::from(vec!["A"])),
            Arc::new(StringArray::from(vec!["T"])),
            Arc::new(Float64Array::from(vec![Some(60.0)])),
            Arc::new(StringArray::from(vec![Some("PASS")])),
            genotypes,
        ],
    )
    .unwrap();

    let ctx = SessionContext::new();
    let source = MemTable::try_new(schema.clone(), vec![vec![batch]]).unwrap();
    ctx.register_table("source", Arc::new(source)).unwrap();

    // Destination has same column structure but NO sample name metadata on genotypes,
    // and empty sample_names/format_fields — will fall back to input schema metadata
    let dest_gt_field = Field::new(
        "GT",
        DataType::List(Arc::new(Field::new("item", DataType::Utf8, true))),
        true,
    );
    let dest_schema = Arc::new(Schema::new(vec![
        Field::new("chrom", DataType::Utf8, false),
        Field::new("start", DataType::UInt32, false),
        Field::new("end", DataType::UInt32, false),
        Field::new("id", DataType::Utf8, true),
        Field::new("ref", DataType::Utf8, false),
        Field::new("alt", DataType::Utf8, false),
        Field::new("qual", DataType::Float64, true),
        Field::new("filter", DataType::Utf8, true),
        Field::new(
            "genotypes",
            DataType::Struct(vec![dest_gt_field].into()),
            true,
        ),
    ]));
    let dest = VcfTableProvider::new_for_write(
        output_path.to_string(),
        dest_schema,
        vec![],
        vec![],
        vec![], // empty — will fall back to input schema metadata
        true,
    );
    ctx.register_table("dest", Arc::new(dest)).unwrap();

    ctx.sql("INSERT OVERWRITE dest SELECT * FROM source")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    let content = fs::read_to_string(output_path).await.unwrap();

    // Should use sample names from input schema metadata
    assert!(
        content.contains("FORMAT\tNA12878\tNA12891"),
        "Expected FORMAT\\tNA12878\\tNA12891 in header. Got:\n{content}"
    );
    assert!(
        content.contains("GT\t0/1\t1/1"),
        "Expected GT values. Got:\n{content}"
    );

    cleanup_files(&[output_path]).await;
}

/// Tests that LargeListArray children in genotypes struct are handled correctly
/// for sample name inference. DataFusion and Polars default to LargeUtf8/LargeList types
/// when building structs via named_struct(), so the writer must handle both variants.
#[tokio::test]
async fn test_write_vcf_from_large_list_genotypes() {
    let output_path = "/tmp/test_write_large_list_genotypes.vcf";

    // Build a genotypes struct with LargeList<LargeUtf8> children (DataFusion default)
    let gt_large_list_field = Field::new(
        "GT",
        DataType::LargeList(Arc::new(Field::new("item", DataType::LargeUtf8, true))),
        true,
    );

    let schema = Arc::new(Schema::new(vec![
        Field::new("chrom", DataType::Utf8, false),
        Field::new("start", DataType::UInt32, false),
        Field::new("end", DataType::UInt32, false),
        Field::new("id", DataType::Utf8, true),
        Field::new("ref", DataType::Utf8, false),
        Field::new("alt", DataType::Utf8, false),
        Field::new("qual", DataType::Float64, true),
        Field::new("filter", DataType::Utf8, true),
        Field::new(
            "genotypes",
            DataType::Struct(vec![gt_large_list_field.clone()].into()),
            true,
        ),
    ]));

    // Build GT = ["0/1", "1/1"] using LargeListBuilder<LargeStringBuilder>
    let mut gt_builder = LargeListBuilder::new(LargeStringBuilder::new());
    gt_builder.values().append_value("0/1");
    gt_builder.values().append_value("1/1");
    gt_builder.append(true);
    let gt_array = Arc::new(gt_builder.finish()) as Arc<dyn datafusion::arrow::array::Array>;

    let genotypes = Arc::new(
        StructArray::try_new(vec![gt_large_list_field].into(), vec![gt_array], None).unwrap(),
    );

    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(StringArray::from(vec!["chr1"])),
            Arc::new(UInt32Array::from(vec![99u32])),
            Arc::new(UInt32Array::from(vec![100u32])),
            Arc::new(StringArray::from(vec![Some("rs1")])),
            Arc::new(StringArray::from(vec!["A"])),
            Arc::new(StringArray::from(vec!["T"])),
            Arc::new(Float64Array::from(vec![Some(60.0)])),
            Arc::new(StringArray::from(vec![Some("PASS")])),
            genotypes,
        ],
    )
    .unwrap();

    let ctx = SessionContext::new();
    let source = MemTable::try_new(schema.clone(), vec![vec![batch]]).unwrap();
    ctx.register_table("source", Arc::new(source)).unwrap();

    let dest = VcfTableProvider::new_for_write(
        output_path.to_string(),
        schema,
        vec![],
        vec![],
        vec![], // empty — triggers LargeList inference path
        true,
    );
    ctx.register_table("dest", Arc::new(dest)).unwrap();

    ctx.sql("INSERT OVERWRITE dest SELECT * FROM source")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    let content = fs::read_to_string(output_path).await.unwrap();

    assert!(
        content.contains("FORMAT\tSAMPLE_0\tSAMPLE_1"),
        "Expected FORMAT\\tSAMPLE_0\\tSAMPLE_1 in header. Got:\n{content}"
    );
    assert!(
        content.contains("GT\t0/1\t1/1"),
        "Expected GT values. Got:\n{content}"
    );

    cleanup_files(&[output_path]).await;
}

/// Tests that Utf8View (StringViewArray) values in genotypes struct are correctly serialized.
/// DataFusion uses Utf8View for string values in certain operations like named_struct().
#[tokio::test]
async fn test_write_vcf_utf8view_genotypes() {
    let output_path = "/tmp/test_write_utf8view_genotypes.vcf";

    // Build genotypes with LargeList<Utf8View> — the type DataFusion produces via named_struct()
    let gt_field = Field::new(
        "GT",
        DataType::LargeList(Arc::new(Field::new("item", DataType::Utf8View, true))),
        true,
    );

    let schema = Arc::new(Schema::new(vec![
        Field::new("chrom", DataType::Utf8, false),
        Field::new("start", DataType::UInt32, false),
        Field::new("end", DataType::UInt32, false),
        Field::new("id", DataType::Utf8, true),
        Field::new("ref", DataType::Utf8, false),
        Field::new("alt", DataType::Utf8, false),
        Field::new("qual", DataType::Float64, true),
        Field::new("filter", DataType::Utf8, true),
        Field::new(
            "genotypes",
            DataType::Struct(vec![gt_field.clone()].into()),
            true,
        ),
    ]));

    // Build GT = ["0/1", "1/1"] using LargeListBuilder<StringViewBuilder>
    let mut gt_builder = LargeListBuilder::new(StringViewBuilder::new());
    gt_builder.values().append_value("0/1");
    gt_builder.values().append_value("1/1");
    gt_builder.append(true);
    let gt_array = Arc::new(gt_builder.finish()) as Arc<dyn datafusion::arrow::array::Array>;

    let genotypes =
        Arc::new(StructArray::try_new(vec![gt_field].into(), vec![gt_array], None).unwrap());

    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(StringArray::from(vec!["chr1"])),
            Arc::new(UInt32Array::from(vec![99u32])),
            Arc::new(UInt32Array::from(vec![100u32])),
            Arc::new(StringArray::from(vec![Some("rs1")])),
            Arc::new(StringArray::from(vec!["A"])),
            Arc::new(StringArray::from(vec!["T"])),
            Arc::new(Float64Array::from(vec![Some(60.0)])),
            Arc::new(StringArray::from(vec![Some("PASS")])),
            genotypes,
        ],
    )
    .unwrap();

    let ctx = SessionContext::new();
    let source = MemTable::try_new(schema.clone(), vec![vec![batch]]).unwrap();
    ctx.register_table("source", Arc::new(source)).unwrap();

    let dest = VcfTableProvider::new_for_write(
        output_path.to_string(),
        schema,
        vec![],
        vec![],
        vec![],
        true,
    );
    ctx.register_table("dest", Arc::new(dest)).unwrap();

    ctx.sql("INSERT OVERWRITE dest SELECT * FROM source")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    let content = fs::read_to_string(output_path).await.unwrap();

    // GT values must be actual genotypes, not "."
    assert!(
        content.contains("GT\t0/1\t1/1"),
        "GT values should be '0/1' and '1/1', not '.'. Got:\n{content}"
    );

    cleanup_files(&[output_path]).await;
}

/// Tests that FORMAT field types are correctly inferred from Arrow types in the deferred
/// header path. LargeList<Int32> should produce Type=Integer, not Type=String.
#[tokio::test]
async fn test_write_vcf_format_type_inference_from_arrow_types() {
    let output_path = "/tmp/test_write_format_type_inference.vcf";

    // Build genotypes with mixed types: GT=LargeList<Utf8View>, DP=LargeList<Int32>
    let gt_field = Field::new(
        "GT",
        DataType::LargeList(Arc::new(Field::new("item", DataType::Utf8View, true))),
        true,
    );
    let dp_field = Field::new(
        "DP",
        DataType::LargeList(Arc::new(Field::new("item", DataType::Int32, true))),
        true,
    );

    let schema = Arc::new(Schema::new(vec![
        Field::new("chrom", DataType::Utf8, false),
        Field::new("start", DataType::UInt32, false),
        Field::new("end", DataType::UInt32, false),
        Field::new("id", DataType::Utf8, true),
        Field::new("ref", DataType::Utf8, false),
        Field::new("alt", DataType::Utf8, false),
        Field::new("qual", DataType::Float64, true),
        Field::new("filter", DataType::Utf8, true),
        Field::new(
            "genotypes",
            DataType::Struct(vec![gt_field.clone(), dp_field.clone()].into()),
            true,
        ),
    ]));

    // Build GT = ["0/1", "1/1"], DP = [25, 30]
    let mut gt_builder = LargeListBuilder::new(StringViewBuilder::new());
    gt_builder.values().append_value("0/1");
    gt_builder.values().append_value("1/1");
    gt_builder.append(true);
    let gt_array = Arc::new(gt_builder.finish()) as Arc<dyn datafusion::arrow::array::Array>;

    let mut dp_builder = LargeListBuilder::new(Int32Builder::new());
    dp_builder.values().append_value(25);
    dp_builder.values().append_value(30);
    dp_builder.append(true);
    let dp_array = Arc::new(dp_builder.finish()) as Arc<dyn datafusion::arrow::array::Array>;

    let genotypes = Arc::new(
        StructArray::try_new(
            vec![gt_field, dp_field].into(),
            vec![gt_array, dp_array],
            None,
        )
        .unwrap(),
    );

    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(StringArray::from(vec!["chr1"])),
            Arc::new(UInt32Array::from(vec![99u32])),
            Arc::new(UInt32Array::from(vec![100u32])),
            Arc::new(StringArray::from(vec![Some("rs1")])),
            Arc::new(StringArray::from(vec!["A"])),
            Arc::new(StringArray::from(vec!["T"])),
            Arc::new(Float64Array::from(vec![Some(60.0)])),
            Arc::new(StringArray::from(vec![Some("PASS")])),
            genotypes,
        ],
    )
    .unwrap();

    let ctx = SessionContext::new();
    let source = MemTable::try_new(schema.clone(), vec![vec![batch]]).unwrap();
    ctx.register_table("source", Arc::new(source)).unwrap();

    let dest = VcfTableProvider::new_for_write(
        output_path.to_string(),
        schema,
        vec![],
        vec![],
        vec![],
        true,
    );
    ctx.register_table("dest", Arc::new(dest)).unwrap();

    ctx.sql("INSERT OVERWRITE dest SELECT * FROM source")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    let content = fs::read_to_string(output_path).await.unwrap();

    // GT should be Type=String
    assert!(
        content.contains("##FORMAT=<ID=GT,Number=1,Type=String"),
        "GT should be Type=String. Got:\n{content}"
    );
    // DP should be Type=Integer (not Type=String)
    assert!(
        content.contains("##FORMAT=<ID=DP,Number=1,Type=Integer"),
        "DP should be Type=Integer. Got:\n{content}"
    );
    // Data should have correct values
    assert!(
        content.contains("GT:DP\t0/1:25\t1/1:30"),
        "Expected GT:DP values. Got:\n{content}"
    );

    cleanup_files(&[output_path]).await;
}

/// Reads `content` with every INFO and FORMAT field, writes it back through
/// `INSERT OVERWRITE`, and returns the output VCF text.
async fn roundtrip_vcf(name: &str, content: &str, samples: &[&str]) -> String {
    let input_path = create_test_vcf(&format!("{name}_input"), content)
        .await
        .unwrap();
    let output_path = format!("/tmp/test_write_{name}_output.vcf");

    let ctx = SessionContext::new();
    let source = create_read_provider(&input_path, None, None);
    let source_schema = source.schema();
    let info_fields: Vec<String> = source_schema
        .fields()
        .iter()
        .filter(|f| {
            f.metadata()
                .get(VCF_FIELD_FIELD_TYPE_KEY)
                .is_some_and(|t| t == "INFO")
        })
        .map(|f| f.name().clone())
        .collect();
    let format_fields: Vec<String> = match source_schema
        .field_with_name("genotypes")
        .map(|f| f.data_type().clone())
    {
        Ok(DataType::Struct(children)) => children.iter().map(|c| c.name().clone()).collect(),
        _ => source_schema
            .fields()
            .iter()
            .filter_map(|f| f.metadata().get(VCF_FIELD_FORMAT_ID_KEY).cloned())
            .collect(),
    };
    ctx.register_table("source", Arc::new(source)).unwrap();
    let dest = VcfTableProvider::new_for_write(
        output_path.clone(),
        source_schema,
        info_fields,
        format_fields,
        samples.iter().map(|s| s.to_string()).collect(),
        true,
    );
    ctx.register_table("dest", Arc::new(dest)).unwrap();
    ctx.sql("INSERT OVERWRITE dest SELECT * FROM source")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    let written = fs::read_to_string(&output_path).await.unwrap();
    cleanup_files(&[&input_path, &output_path]).await;
    written
}

/// The FORMAT column and the sample columns of each data line.
fn sample_columns(vcf: &str) -> Vec<Vec<String>> {
    vcf.lines()
        .filter(|line| !line.starts_with('#'))
        .map(|line| line.split('\t').skip(8).map(str::to_string).collect())
        .collect()
}

#[tokio::test]
async fn multisample_record_with_every_format_value_missing_keeps_its_sample_columns() {
    let vcf = "##fileformat=VCFv4.2\n\
##contig=<ID=chr1,length=1000>\n\
##FORMAT=<ID=GT,Number=1,Type=String,Description=\"Genotype\">\n\
##FORMAT=<ID=DP,Number=1,Type=Integer,Description=\"Depth\">\n\
#CHROM\tPOS\tID\tREF\tALT\tQUAL\tFILTER\tINFO\tFORMAT\tS1\tS2\n\
chr1\t100\t.\tA\tG\t50\tPASS\t.\tGT:DP\t0|1:10\t1/1:20\n\
chr1\t200\t.\tC\tT\t60\tPASS\t.\tDP\t.\t.\n\
chr1\t300\t.\tG\tA\t70\tPASS\t.\t.\t.\t.\n";
    let written = roundtrip_vcf("all_missing_multi", vcf, &["S1", "S2"]).await;
    assert_eq!(
        sample_columns(&written),
        vec![
            vec!["GT:DP", "0|1:10", "1/1:20"],
            vec![".", ".", "."],
            vec![".", ".", "."],
        ]
    );
}

#[tokio::test]
async fn single_sample_record_with_every_format_value_missing_keeps_its_sample_column() {
    let vcf = "##fileformat=VCFv4.2\n\
##contig=<ID=chr1,length=1000>\n\
##FORMAT=<ID=GT,Number=1,Type=String,Description=\"Genotype\">\n\
#CHROM\tPOS\tID\tREF\tALT\tQUAL\tFILTER\tINFO\tFORMAT\tS1\n\
chr1\t100\t.\tA\tG\t50\tPASS\t.\tGT\t0/1\n\
chr1\t200\t.\tC\tT\t60\tPASS\t.\tGT\t.\n";
    let written = roundtrip_vcf("all_missing_single", vcf, &["S1"]).await;
    assert_eq!(
        sample_columns(&written),
        vec![vec!["GT", "0/1"], vec![".", "."]]
    );
}

/// In a multisample schema a top-level `fmt_DP` is an INFO field, not the
/// reader's alias for FORMAT `DP`: the FORMAT declaration comes from the
/// nested `genotypes` child.
#[tokio::test]
async fn multisample_format_declaration_ignores_an_info_field_named_like_its_alias() {
    let vcf = "##fileformat=VCFv4.2\n\
##contig=<ID=chr1,length=1000>\n\
##INFO=<ID=fmt_DP,Number=1,Type=String,Description=\"An INFO field\">\n\
##FORMAT=<ID=GT,Number=1,Type=String,Description=\"Genotype\">\n\
##FORMAT=<ID=DP,Number=1,Type=Integer,Description=\"Depth\">\n\
#CHROM\tPOS\tID\tREF\tALT\tQUAL\tFILTER\tINFO\tFORMAT\tS1\tS2\n\
chr1\t100\t.\tA\tG\t50\tPASS\tfmt_DP=x\tGT:DP\t0|1:10\t1/1:20\n";
    let written = roundtrip_vcf("nested_format_alias", vcf, &["S1", "S2"]).await;
    let dp: Vec<&str> = written
        .lines()
        .filter(|line| line.starts_with("##FORMAT=<ID=DP,"))
        .collect();
    assert_eq!(
        dp,
        vec!["##FORMAT=<ID=DP,Number=1,Type=Integer,Description=\"Depth\">"]
    );
    assert!(
        written.contains("##INFO=<ID=fmt_DP,Number=1,Type=String,Description=\"An INFO field\">")
    );
    assert_eq!(
        sample_columns(&written),
        vec![vec!["GT:DP", "0|1:10", "1/1:20"]]
    );
}

const UNDECLARED_FORMAT_VCF: &str = "##fileformat=VCFv4.3\n\
##contig=<ID=chr1,length=1000>\n\
#CHROM\tPOS\tID\tREF\tALT\tQUAL\tFILTER\tINFO\tFORMAT\tS1\tS2\n\
chr1\t100\t.\tA\tG\t50\tPASS\t.\tGT:DP\t0/1:12\t1/1:7\n\
chr1\t200\t.\tC\tT\t50\tPASS\t.\tGT:DP:XY\t0|1:9:a\t./.:.:b\n";

fn format_declarations(vcf: &str) -> Vec<&str> {
    vcf.lines()
        .filter(|line| line.starts_with("##FORMAT="))
        .collect()
}

#[tokio::test]
async fn undeclared_format_keys_get_typed_columns() {
    let path = create_test_vcf("undeclared_format_schema", UNDECLARED_FORMAT_VCF)
        .await
        .unwrap();
    let schema = create_read_provider(&path, None, None).schema();
    let DataType::Struct(children) = schema.field_with_name("genotypes").unwrap().data_type()
    else {
        panic!("two samples should nest FORMAT in a genotypes struct");
    };
    let types: Vec<(String, DataType)> = children
        .iter()
        .map(|child| match child.data_type() {
            DataType::List(item) => (child.name().clone(), item.data_type().clone()),
            other => panic!("unexpected genotypes child type {other:?}"),
        })
        .collect();
    // DP is reserved (one Integer); XY is reserved by no version, so it
    // is read as a list of Strings: the definitions the record decoder
    // applies.
    assert_eq!(
        types[..2],
        [
            ("GT".to_string(), DataType::Utf8),
            ("DP".to_string(), DataType::Int32),
        ]
    );
    assert_eq!(types[2].0, "XY");
    assert!(
        matches!(&types[2].1, DataType::List(item) if item.data_type() == &DataType::Utf8),
        "{types:?}"
    );

    let explicit = create_read_provider(&path, None, Some(vec!["GT".to_string()])).schema();
    let DataType::Struct(children) = explicit.field_with_name("genotypes").unwrap().data_type()
    else {
        panic!("two samples should nest FORMAT in a genotypes struct");
    };
    assert_eq!(
        children
            .iter()
            .map(|c| c.name().as_str())
            .collect::<Vec<_>>(),
        vec!["GT"],
        "an explicit format_fields list is taken as given"
    );
    cleanup_files(&[&path]).await;
}

#[tokio::test]
async fn multisample_undeclared_format_keys_round_trip_with_declarations() {
    let written = roundtrip_vcf(
        "undeclared_format_multi",
        UNDECLARED_FORMAT_VCF,
        &["S1", "S2"],
    )
    .await;
    assert_eq!(
        sample_columns(&written),
        vec![
            vec!["GT:DP", "0/1:12", "1/1:7"],
            vec!["GT:DP:XY", "0|1:9:a", "./.:.:b"],
        ]
    );
    let declarations = format_declarations(&written);
    assert_eq!(declarations.len(), 3, "{declarations:?}");
    assert!(declarations[0].starts_with("##FORMAT=<ID=GT,Number=1,Type=String,"));
    assert!(declarations[1].starts_with("##FORMAT=<ID=DP,Number=1,Type=Integer,"));
    assert_eq!(
        declarations[2],
        "##FORMAT=<ID=XY,Number=.,Type=String,Description=\"Not declared in the input header; added by the reader\">"
    );
}

#[tokio::test]
async fn single_sample_undeclared_format_keys_round_trip() {
    let vcf = "##fileformat=VCFv4.2\n\
##contig=<ID=chr1,length=1000>\n\
#CHROM\tPOS\tID\tREF\tALT\tQUAL\tFILTER\tINFO\tFORMAT\tS1\n\
chr1\t100\t.\tA\tG\t50\tPASS\t.\tGT:DP:PP\t0/1:12:x\n";
    let written = roundtrip_vcf("undeclared_format_single", vcf, &["S1"]).await;
    assert_eq!(sample_columns(&written), vec![vec!["GT:DP:PP", "0/1:12:x"]]);
    // VCF 4.2 reserves DP as one Integer, as 4.3 does. PP is reserved only
    // from 4.3 on, so in a 4.2 file it is a list of Strings like any other
    // key.
    let declarations = format_declarations(&written);
    assert_eq!(declarations.len(), 3, "{declarations:?}");
    assert!(declarations[1].starts_with("##FORMAT=<ID=DP,Number=1,Type=Integer,"));
    assert_eq!(
        declarations[2],
        "##FORMAT=<ID=PP,Number=.,Type=String,Description=\"Not declared in the input header; added by the reader\">"
    );
}

/// A file older than VCF 4.3 gets VCF 4.2's definitions: `CNL` is a list of
/// Floats of any length, and `ADF`, which 4.2 does not reserve, is a list of
/// Strings.
#[tokio::test]
async fn legacy_undeclared_format_keys_use_vcf_4_2_definitions() {
    let vcf = "##fileformat=VCFv4.2\n\
##contig=<ID=chr1,length=1000>\n\
#CHROM\tPOS\tID\tREF\tALT\tQUAL\tFILTER\tINFO\tFORMAT\tS1\tS2\n\
chr1\t100\t.\tA\tG\t50\tPASS\t.\tGT:CNL:ADF\t0/1:-1.5,-2.5,-3.5:x\t1/1:-0.5:y\n";
    let written = roundtrip_vcf("undeclared_format_legacy", vcf, &["S1", "S2"]).await;
    let declarations = format_declarations(&written);
    assert_eq!(declarations.len(), 3, "{declarations:?}");
    assert!(
        declarations[1].starts_with("##FORMAT=<ID=CNL,Number=.,Type=Float,"),
        "{declarations:?}"
    );
    assert_eq!(
        declarations[2],
        "##FORMAT=<ID=ADF,Number=.,Type=String,Description=\"Not declared in the input header; added by the reader\">"
    );
    assert_eq!(
        sample_columns(&written),
        vec![vec!["GT:CNL:ADF", "0/1:-1.5,-2.5,-3.5:x", "1/1:-0.5:y"]]
    );
}

/// A FORMAT key that cannot be a `##FORMAT` ID, such as a mistyped `GT,DP`,
/// gets no column, so the written header still parses.
#[tokio::test]
async fn undeclared_format_key_that_is_not_a_valid_id_is_not_read() {
    let vcf = "##fileformat=VCFv4.3\n\
##contig=<ID=chr1,length=1000>\n\
#CHROM\tPOS\tID\tREF\tALT\tQUAL\tFILTER\tINFO\tFORMAT\tS1\tS2\n\
chr1\t100\t.\tA\tG\t50\tPASS\t.\tGT:GQ,DP\t0/1:12\t1/1:7\n";
    let written = roundtrip_vcf("undeclared_format_invalid_id", vcf, &["S1", "S2"]).await;
    let declarations = format_declarations(&written);
    assert_eq!(declarations.len(), 1, "{declarations:?}");
    assert!(declarations[0].starts_with("##FORMAT=<ID=GT,"));
    let mut reader = noodles_vcf::io::Reader::new(written.as_bytes());
    reader.read_header().expect("the written header parses");
}

/// A key no version reserves keeps its commas as list separators: VCF 4.2
/// does not reserve `AD`, and `10,8` is written back as `10,8`.
#[tokio::test]
async fn undeclared_unreserved_format_key_keeps_its_list_values() {
    let vcf = "##fileformat=VCFv4.2\n\
##contig=<ID=chr1,length=1000>\n\
#CHROM\tPOS\tID\tREF\tALT\tQUAL\tFILTER\tINFO\tFORMAT\tS1\tS2\n\
chr1\t100\t.\tA\tG\t50\tPASS\t.\tGT:AD\t0/1:10,8\t1/1:0,12\n";
    let written = roundtrip_vcf("undeclared_format_list", vcf, &["S1", "S2"]).await;
    assert_eq!(
        sample_columns(&written),
        vec![vec!["GT:AD", "0/1:10,8", "1/1:0,12"]]
    );
    let single = "##fileformat=VCFv4.2\n\
##contig=<ID=chr1,length=1000>\n\
#CHROM\tPOS\tID\tREF\tALT\tQUAL\tFILTER\tINFO\tFORMAT\tS1\n\
chr1\t100\t.\tA\tG\t50\tPASS\t.\tGT:AD\t0/1:10,8\n";
    let written = roundtrip_vcf("undeclared_format_list_single", single, &["S1"]).await;
    assert_eq!(sample_columns(&written), vec![vec!["GT:AD", "0/1:10,8"]]);
}

/// Before VCF 4.3 a FORMAT key may start with a digit.
#[tokio::test]
async fn legacy_undeclared_format_key_may_start_with_a_digit() {
    let vcf = "##fileformat=VCFv4.2\n\
##contig=<ID=chr1,length=1000>\n\
#CHROM\tPOS\tID\tREF\tALT\tQUAL\tFILTER\tINFO\tFORMAT\tS1\tS2\n\
chr1\t100\t.\tA\tG\t50\tPASS\t.\tGT:1KG\t0/1:a\t1/1:b\n";
    let written = roundtrip_vcf("undeclared_format_digit", vcf, &["S1", "S2"]).await;
    assert_eq!(
        sample_columns(&written),
        vec![vec!["GT:1KG", "0/1:a", "1/1:b"]]
    );
}

/// An explicitly requested FORMAT field that cannot be a `##FORMAT` ID is
/// refused when the table is created.
#[tokio::test]
async fn explicitly_requested_invalid_format_id_is_an_error() {
    let path = create_test_vcf("undeclared_format_explicit_invalid", UNDECLARED_FORMAT_VCF)
        .await
        .unwrap();
    let result = VcfTableProvider::new(
        path.clone(),
        None,
        Some(vec!["GQ,DP".to_string()]),
        None,
        true,
    );
    cleanup_files(&[&path]).await;
    let Err(error) = result else {
        panic!("an invalid ID is refused");
    };
    let error = error.to_string();
    assert!(error.contains("not a valid FORMAT ID"), "{error}");
}

/// A multisample record that has FORMAT text but too few sample columns is
/// truncated: reading it is an error, not a missing call.
#[tokio::test]
async fn multisample_record_with_too_few_sample_columns_is_an_error() {
    let vcf = "##fileformat=VCFv4.2\n##contig=<ID=chr1,length=1000>\n\
##FORMAT=<ID=GT,Number=1,Type=String,Description=\"Genotype\">\n\
#CHROM\tPOS\tID\tREF\tALT\tQUAL\tFILTER\tINFO\tFORMAT\tS1\tS2\n\
chr1\t100\t.\tA\tG\t50\tPASS\t.\tGT\t0/1\t1/1\n\
chr1\t200\t.\tC\tT\t50\tPASS\t.\tGT\t0/1\n\
chr1\t300\t.\tG\tA\t50\tPASS\t.\t.\t.\t.\n";
    let path = create_test_vcf("multisample_too_few_sample_columns", vcf)
        .await
        .unwrap();
    let ctx = SessionContext::new();
    ctx.register_table("t", Arc::new(create_read_provider(&path, None, None)))
        .unwrap();
    let result = ctx.sql("SELECT * FROM t").await.unwrap().collect().await;
    cleanup_files(&[&path]).await;
    let error = result
        .expect_err("a truncated record is reported")
        .to_string();
    assert!(error.contains("sample columns"), "{error}");
}

#[tokio::test]
async fn explicitly_requested_undeclared_format_key_reads_with_the_decoders_type() {
    let path = create_test_vcf("undeclared_format_explicit", UNDECLARED_FORMAT_VCF)
        .await
        .unwrap();
    let ctx = SessionContext::new();
    let provider = create_read_provider(&path, None, Some(vec!["DP".to_string()]));
    ctx.register_table("t", Arc::new(provider)).unwrap();
    let batches = ctx
        .sql("SELECT genotypes FROM t")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let genotypes = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<StructArray>()
        .unwrap();
    let dp = genotypes
        .column_by_name("DP")
        .unwrap()
        .as_any()
        .downcast_ref::<ListArray>()
        .unwrap();
    let first = dp.value(0);
    let first = first.as_any().downcast_ref::<Int32Array>().unwrap();
    assert_eq!(first.iter().collect::<Vec<_>>(), vec![Some(12), Some(7)]);
    cleanup_files(&[&path]).await;
}

async fn select_all_row_count(name: &str, content: &str) -> usize {
    let path = create_test_vcf(name, content).await.unwrap();
    let ctx = SessionContext::new();
    ctx.register_table("t", Arc::new(create_read_provider(&path, None, None)))
        .unwrap();
    let batches = ctx
        .sql("SELECT * FROM t")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    cleanup_files(&[&path]).await;
    batches.iter().map(RecordBatch::num_rows).sum()
}

#[tokio::test]
async fn single_sample_record_without_format_reads_alongside_one_with_it() {
    let body = "#CHROM\tPOS\tID\tREF\tALT\tQUAL\tFILTER\tINFO\tFORMAT\tS1\n\
chr1\t100\t.\tA\tG\t50\tPASS\t.\tGT\t0/1\n\
chr1\t200\t.\tC\tT\t50\tPASS\t.\t.\t.\n";
    let declared = format!(
        "##fileformat=VCFv4.2\n##contig=<ID=chr1,length=1000>\n\
##FORMAT=<ID=GT,Number=1,Type=String,Description=\"Genotype\">\n{body}"
    );
    let undeclared = format!("##fileformat=VCFv4.2\n##contig=<ID=chr1,length=1000>\n{body}");
    assert_eq!(
        select_all_row_count("missing_format_declared", &declared).await,
        2
    );
    assert_eq!(
        select_all_row_count("missing_format_undeclared", &undeclared).await,
        2
    );
}

/// A record that names FORMAT keys but has no sample column is truncated,
/// not a record without genotypes: reading it is an error, not a null.
#[tokio::test]
async fn single_sample_record_with_format_but_no_sample_column_is_an_error() {
    let vcf = "##fileformat=VCFv4.2\n##contig=<ID=chr1,length=1000>\n\
##FORMAT=<ID=GT,Number=1,Type=String,Description=\"Genotype\">\n\
#CHROM\tPOS\tID\tREF\tALT\tQUAL\tFILTER\tINFO\tFORMAT\tS1\n\
chr1\t100\t.\tA\tG\t50\tPASS\t.\tGT\t0/1\n\
chr1\t200\t.\tC\tT\t50\tPASS\t.\tGT\n";
    let path = create_test_vcf("format_without_sample_column", vcf)
        .await
        .unwrap();
    let ctx = SessionContext::new();
    ctx.register_table("t", Arc::new(create_read_provider(&path, None, None)))
        .unwrap();
    let result = ctx.sql("SELECT * FROM t").await.unwrap().collect().await;
    cleanup_files(&[&path]).await;
    let error = result
        .expect_err("a truncated record is reported")
        .to_string();
    assert!(error.contains("sample column"), "{error}");
}

#[tokio::test]
async fn inferred_description_with_quotes_is_escaped_and_reads_back() {
    // VCF 4.3's FT description quotes a word: `... was "called"`.
    let vcf = "##fileformat=VCFv4.3\n\
##contig=<ID=chr1,length=1000>\n\
#CHROM\tPOS\tID\tREF\tALT\tQUAL\tFILTER\tINFO\tFORMAT\tS1\tS2\n\
chr1\t100\t.\tA\tG\t50\tPASS\t.\tGT:FT\t0/1:PASS\t1/1:LowQ\n";
    let written = roundtrip_vcf("undeclared_format_ft", vcf, &["S1", "S2"]).await;
    let ft = written
        .lines()
        .find(|line| line.starts_with("##FORMAT=<ID=FT,"))
        .expect("FT is declared");
    assert!(ft.contains("\\\"called\\\""), "{ft}");

    // The written header parses, and FT is declared in it.
    let header_text: String = written
        .lines()
        .take_while(|line| line.starts_with('#'))
        .map(|line| format!("{line}\n"))
        .collect();
    let header: noodles_vcf::Header = header_text.parse().expect("written header parses");
    assert_eq!(
        header.formats().get("FT").map(|f| f.description()),
        Some("Filter indicating if this genotype was \"called\"")
    );
}

/// The scan's byte budget counts whole record lines: a FORMAT of `.` still
/// has a column per sample, and a cohort's run of such records must not let
/// the scan read past its budget.
#[tokio::test]
async fn undeclared_format_scan_counts_sample_columns_of_a_record_without_format() {
    use datafusion_bio_format_vcf::storage::{get_header, scan_undeclared_format_keys};

    let samples = 1000;
    let names: Vec<String> = (0..samples).map(|i| format!("S{i}")).collect();
    let missing = vec!["."; samples].join("\t");
    let with_xy = vec!["1"; samples].join("\t");
    let vcf = format!(
        "##fileformat=VCFv4.3\n\
##contig=<ID=chr1,length=1000>\n\
#CHROM\tPOS\tID\tREF\tALT\tQUAL\tFILTER\tINFO\tFORMAT\t{}\n\
chr1\t100\t.\tA\tG\t50\tPASS\t.\t.\t{missing}\n\
chr1\t200\t.\tC\tT\t50\tPASS\t.\tXY\t{with_xy}\n",
        names.join("\t")
    );
    let path = create_test_vcf("undeclared_format_scan_budget", &vcf)
        .await
        .unwrap();
    let header = get_header(path.clone(), None).await.unwrap();
    // The first record's line alone is over 2 bytes per sample, so it uses
    // the budget up.
    let keys = scan_undeclared_format_keys(path.clone(), None, &header, 10, 2 * samples)
        .await
        .unwrap();
    assert!(keys.is_empty(), "{keys:?}");
    let keys = scan_undeclared_format_keys(path.clone(), None, &header, 10, 1 << 20)
        .await
        .unwrap();
    assert_eq!(keys, vec!["XY".to_string()]);
    cleanup_files(&[&path]).await;
}

/// Fields the scan does not otherwise look at, such as a long QUAL, count
/// against its byte budget too.
#[tokio::test]
async fn undeclared_format_scan_counts_every_field_of_a_record_line() {
    use datafusion_bio_format_vcf::storage::{get_header, scan_undeclared_format_keys};

    let qual = format!("50.{}", "0".repeat(4000));
    let vcf = format!(
        "##fileformat=VCFv4.3\n\
##contig=<ID=chr1,length=1000>\n\
##FORMAT=<ID=GT,Number=1,Type=String,Description=\"Genotype\">\n\
#CHROM\tPOS\tID\tREF\tALT\tQUAL\tFILTER\tINFO\tFORMAT\tS1\n\
chr1\t100\t.\tA\tG\t{qual}\tPASS\t.\tGT\t0/1\n\
chr1\t200\t.\tC\tT\t50\tPASS\t.\tXY\t1\n"
    );
    let path = create_test_vcf("undeclared_format_scan_qual", &vcf)
        .await
        .unwrap();
    let header = get_header(path.clone(), None).await.unwrap();
    let keys = scan_undeclared_format_keys(path.clone(), None, &header, 10, 1000)
        .await
        .unwrap();
    cleanup_files(&[&path]).await;
    assert!(keys.is_empty(), "{keys:?}");
}

/// A record the scan cannot read is reported, not taken as the end of the
/// file: a scan that stopped early would build a schema without the keys
/// after it, and the query would drop their values.
#[tokio::test]
async fn undeclared_format_scan_reports_a_record_it_cannot_read() {
    use datafusion_bio_format_vcf::storage::{get_header, scan_undeclared_format_keys};

    let vcf = "##fileformat=VCFv4.3\n\
##contig=<ID=chr1,length=1000>\n\
#CHROM\tPOS\tID\tREF\tALT\tQUAL\tFILTER\tINFO\tFORMAT\tS1\n\
chr1\t100\t.\tA\tG\t50\tPASS\t.\tGT\t0/1\n\
chr1\t200\n";
    let path = create_test_vcf("undeclared_format_scan_error", vcf)
        .await
        .unwrap();
    let header = get_header(path.clone(), None).await.unwrap();
    let result = scan_undeclared_format_keys(path.clone(), None, &header, 10, 1 << 20).await;
    assert!(result.is_err(), "{result:?}");
    cleanup_files(&[&path]).await;
}

/// A file the scan cannot open is an error to return, not a panic.
#[tokio::test]
async fn undeclared_format_scan_of_a_missing_file_is_an_error() {
    use datafusion_bio_format_vcf::storage::{VcfLocalReader, scan_undeclared_format_keys};

    let header = noodles_vcf::Header::default();
    let path = "/tmp/test_write_undeclared_format_scan_missing.vcf".to_string();
    let result = scan_undeclared_format_keys(path.clone(), None, &header, 10, 1 << 20).await;
    assert!(result.is_err(), "{result:?}");
    let reader = VcfLocalReader::try_new(path, Default::default()).await;
    assert!(reader.is_err());
}

/// Registering a provider from inside a Tokio task scans the leading records
/// through `block_on`. Plain-file reads spend the task's cooperative budget,
/// and a nested executor never yields to restore it, so a scan longer than
/// the budget must not depend on it.
#[test]
fn undeclared_format_scan_of_a_long_prefix_does_not_hang_registration() {
    let mut vcf = String::from(
        "##fileformat=VCFv4.3\n\
##contig=<ID=chr1,length=100000000>\n\
##FORMAT=<ID=GT,Number=1,Type=String,Description=\"Genotype\">\n\
#CHROM\tPOS\tID\tREF\tALT\tQUAL\tFILTER\tINFO\tFORMAT\tS1\tS2\n",
    );
    let info = "X".repeat(4096);
    for pos in 1..=1000 {
        vcf.push_str(&format!(
            "chr1\t{pos}\t.\tA\tG\t50\tPASS\tNOTE={info}\tGT\t0/1\t1/1\n"
        ));
    }
    let path = "/tmp/test_write_undeclared_format_scan_long_prefix.vcf".to_string();
    std::fs::write(&path, vcf).unwrap();
    // Register from a Tokio task on a thread of its own, so a hang fails the
    // test after the timeout instead of stalling the whole run.
    let (sender, receiver) = std::sync::mpsc::channel();
    let thread_path = path.clone();
    std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let task =
            runtime.spawn(async move { create_read_provider(&thread_path, None, None).schema() });
        let schema = runtime.block_on(task).unwrap();
        let _ = sender.send(schema);
    });
    let registered = receiver.recv_timeout(std::time::Duration::from_secs(30));
    let _ = std::fs::remove_file(&path);
    let schema = registered.expect("registration did not finish within 30 s");
    assert!(schema.field_with_name("genotypes").is_ok());
}
