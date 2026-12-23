//! What the shared pushdown module guarantees for GTF beyond equal results: the scan
//! itself removes rows, every read path applies the line rules of the crate's record
//! reader, and a coordinate the columns cannot hold fails exactly the queries that would
//! return its record.

use datafusion::arrow::array::{Array, AsArray};
use datafusion::arrow::datatypes::{Float32Type, UInt32Type};
use datafusion::arrow::util::pretty::pretty_format_batches;
use datafusion::catalog::TableProvider;
use datafusion::error::Result;
use datafusion::prelude::*;
use datafusion_bio_format_core::pushdown_conformance::{
    Report, ScanSetup, check_provider, check_sql_predicates,
};
use datafusion_bio_format_gtf::storage::{GtfLocalReader, GtfRecordTrait};
use datafusion_bio_format_gtf::table_provider::GtfTableProvider;
use std::io::{Read, Write};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

const MULTI_TAG_PLAIN: &str = "tests/gencode_multi_tag.gtf";
const SMALL_PLAIN: &str = "tests/test.gtf";
const NAN_SCORES_PLAIN: &str = "tests/nan_scores.gtf";
const MULTI_CHROM_INDEXED: &str = "tests/multi_chrom.gtf.gz";
const MULTI_MEMBER_GZIP: &str = "tests/multimember_pigz.gtf.gz";
const ATTRIBUTES: [&str; 5] = ["gene_id", "transcript_id", "gene_name", "tag", "level"];

fn provider(path: &str, attr_fields: Option<&[&str]>, zero_based: bool) -> GtfTableProvider {
    GtfTableProvider::new(
        path.to_string(),
        attr_fields.map(|names| names.iter().map(|name| name.to_string()).collect()),
        None,
        zero_based,
    )
    .unwrap()
}

async fn count(ctx: &SessionContext, sql: &str) -> Result<usize> {
    let batches = ctx.sql(sql).await?.collect().await?;
    Ok(batches.iter().map(|batch| batch.num_rows()).sum())
}

/// Rows the query returns, and rows the scan emitted for it.
async fn returned_and_scanned(provider: &GtfTableProvider, predicate: &str) -> (usize, usize) {
    let ctx = SessionContext::new();
    ctx.register_table("gtf", Arc::new(provider.clone()))
        .unwrap();
    let counters = provider.scan_counters();
    counters.reset();
    let returned = count(&ctx, &format!("SELECT * FROM gtf WHERE {predicate}"))
        .await
        .unwrap();
    (returned, counters.rows_out())
}

fn write_plain(path: &Path, text: &str) {
    std::fs::write(path, text).unwrap();
}

fn write_gzip(path: &Path, text: &str) {
    let mut encoder = flate2::write::GzEncoder::new(
        std::fs::File::create(path).unwrap(),
        flate2::Compression::default(),
    );
    encoder.write_all(text.as_bytes()).unwrap();
    encoder.finish().unwrap();
}

fn write_bgzf(path: &Path, text: &str) {
    let mut writer = noodles_bgzf::io::Writer::new(std::fs::File::create(path).unwrap());
    writer.write_all(text.as_bytes()).unwrap();
    writer.finish().unwrap();
}

/// Writes `text` as plain text, gzip and BGZF (none of them indexed).
fn write_all_forms(dir: &Path, name: &str, text: &str) -> Vec<String> {
    let plain = dir.join(format!("{name}.gtf"));
    write_plain(&plain, text);
    let gzip = dir.join(format!("{name}_gzip.gtf.gz"));
    write_gzip(&gzip, text);
    let bgzf = dir.join(format!("{name}_bgzf.gtf.gz"));
    write_bgzf(&bgzf, text);
    [plain, gzip, bgzf]
        .iter()
        .map(|path| path.to_str().unwrap().to_string())
        .collect()
}

/// The decompressed text of a gzip or BGZF fixture.
fn decompressed(path: &str) -> String {
    let mut text = String::new();
    flate2::read::MultiGzDecoder::new(std::fs::File::open(path).unwrap())
        .read_to_string(&mut text)
        .unwrap();
    text
}

/// A copy of the indexed fixture that has only its CSI index.
fn csi_only_copy(dir: &Path) -> String {
    let data = dir.join("multi_chrom.gtf.gz");
    std::fs::copy(MULTI_CHROM_INDEXED, &data).unwrap();
    std::fs::copy(
        format!("{MULTI_CHROM_INDEXED}.csi"),
        dir.join("multi_chrom.gtf.gz.csi"),
    )
    .unwrap();
    data.to_str().unwrap().to_string()
}

#[tokio::test]
async fn the_scan_itself_removes_the_rows_a_predicate_rejects() {
    // Scores: 0, -0, NaN, -NaN and ordinary values. DataFusion's own filter would hide
    // a scan that passes every row on, so the scan's row counter is checked.
    let scores = provider(NAN_SCORES_PLAIN, Some(&["gene_id"]), true);
    let all = returned_and_scanned(&scores, "true").await.0;
    assert_eq!(all, 7);
    for predicate in [
        "score = 0",
        "score = CAST('NaN' AS FLOAT)",
        "score > 0",
        "score IS NULL",
        "score IN (0, 1, 2, 3)",
        "NOT (score <= 0)",
    ] {
        let (returned, scanned) = returned_and_scanned(&scores, predicate).await;
        assert_eq!(
            scanned, returned,
            "{predicate}: rows left to DataFusion's filter"
        );
        assert!(returned < all, "{predicate} rejects nothing in the fixture");
    }
    assert!(returned_and_scanned(&scores, "score = 0").await.0 > 0);
    assert!(
        returned_and_scanned(&scores, "score = CAST('NaN' AS FLOAT)")
            .await
            .0
            > 0
    );
    assert_eq!(returned_and_scanned(&scores, "score IS NULL").await, (1, 1));

    // Fixed columns and attribute columns, a repeated key included: `tag` is the join
    // of its values.
    let multi_tag = provider(MULTI_TAG_PLAIN, Some(&ATTRIBUTES), false);
    for (predicate, rows) in [
        ("type = 'gene'", 2),
        ("\"tag\" = 'basic,Ensembl_canonical'", 4),
        ("\"tag\" <> 'basic,Ensembl_canonical'", 6),
        ("\"tag\" = 'basic'", 0),
        ("\"transcript_id\" IS NULL", 2),
        ("start BETWEEN 11869 AND 13000 AND source = 'HAVANA'", 4),
        ("type = 'gene' OR \"level\" = '3'", 6),
        (
            "\"gene_name\" IN ('DDX11L2', 'a', 'b', 'c') AND phase IS NULL",
            5,
        ),
    ] {
        let (returned, scanned) = returned_and_scanned(&multi_tag, predicate).await;
        assert_eq!(returned, rows, "{predicate}");
        assert_eq!(scanned, returned, "{predicate}");
    }
}

#[tokio::test]
async fn a_string_equality_is_decided_on_raw_bytes_and_gives_the_same_rows() {
    // The indexed fixture as plain text: three chromosomes, both strands, no index.
    let dir = tempfile::tempdir().unwrap();
    let plain = dir.path().join("multi_chrom.gtf");
    write_plain(&plain, &decompressed(MULTI_CHROM_INDEXED));
    let on = provider(plain.to_str().unwrap(), Some(&["gene_id"]), false);
    let off = on.clone().with_raw_prefilter(false);
    let counters = on.scan_counters();
    for (predicate, rows) in [
        ("type = 'gene'", 4),
        ("strand = '-' AND start > 10", 3),
        ("chrom = 'chr2'", 3),
        ("'GENCODE' = source AND chrom = 'chrX'", 2),
    ] {
        let with_prefilter = returned_and_scanned(&on, predicate).await;
        let records = counters.records();
        let prefiltered = counters.prefiltered();
        assert_eq!(records, 10, "{predicate}");
        assert_eq!(
            prefiltered,
            10 - rows,
            "{predicate}: records rejected on raw bytes"
        );
        let without = returned_and_scanned(&off, predicate).await;
        assert_eq!(counters.prefiltered(), 0);
        assert_eq!(with_prefilter, without, "{predicate}");
        assert_eq!(with_prefilter, (rows, rows), "{predicate}");
    }
    // An attribute value is unquoted and joined: never compared raw.
    assert_eq!(
        returned_and_scanned(&on, "\"gene_id\" = 'ENSG_1'").await,
        (4, 4)
    );
    assert_eq!(counters.prefiltered(), 0);
}

#[tokio::test]
async fn an_index_answers_chromosome_and_start_filters() {
    let dir = tempfile::tempdir().unwrap();
    // Index discovery prefers the TBI next to the fixture; the copy has only the CSI.
    for path in [MULTI_CHROM_INDEXED.to_string(), csi_only_copy(dir.path())] {
        let indexed = provider(&path, Some(&["gene_id"]), false);
        let counters = indexed.scan_counters();
        let load = |counter: &AtomicUsize| counter.load(Ordering::Relaxed);
        let (returned, scanned) =
            returned_and_scanned(&indexed, "chrom = 'chr1' AND start >= 100").await;
        assert_eq!((returned, scanned), (5, 5), "{path}");
        assert_eq!(counters.records(), 5, "{path}: only chr1 is read");
        assert_eq!(
            load(&counters.filters_evaluated),
            0,
            "{path}: the regions answer both filters"
        );
        assert_eq!(load(&counters.filters_answered), 2, "{path}");
        assert_eq!(
            counters.rounds(),
            0,
            "{path}: no filter evaluated, no round"
        );
        // An upper bound on `end` narrows the region but is still evaluated.
        let (returned, scanned) =
            returned_and_scanned(&indexed, "chrom = 'chr1' AND \"end\" <= 5000").await;
        assert_eq!((returned, scanned), (4, 4), "{path}");
        assert_eq!(load(&counters.filters_evaluated), 1, "{path}");
        assert!(load(&counters.filters_answered) >= 1, "{path}");
        // A chromosome the index does not list: nothing is read.
        let (returned, scanned) = returned_and_scanned(&indexed, "chrom = 'chr9'").await;
        assert_eq!((returned, scanned, counters.records()), (0, 0, 0), "{path}");
        // Without a filter every chromosome of the index is read.
        assert_eq!(returned_and_scanned(&indexed, "true").await, (10, 10));
        // Next to a filter the scan does not evaluate (`abs`), the scan removes no row:
        // the index selects no region and every record is passed on to DataFusion.
        let (returned, scanned) =
            returned_and_scanned(&indexed, "chrom = 'chr1' AND abs(start) >= 100").await;
        assert_eq!((returned, scanned), (5, 10), "{path}");
        assert_eq!(load(&counters.filters_evaluated), 0, "{path}");
        assert_eq!(load(&counters.filters_answered), 0, "{path}");
    }
}

#[tokio::test]
async fn the_object_storage_path_reads_like_the_local_one() -> Result<()> {
    // A remote file takes this path: plain text and BGZF through the conformance checks.
    // The generated predicates already run on every local path; here one literal per
    // column is enough to show that this path decodes and filters alike.
    let mut report = Report::default();
    for (path, zero_based) in [(MULTI_TAG_PLAIN, false), (MULTI_CHROM_INDEXED, true)] {
        let factory = move |setup: &ScanSetup| -> Result<Arc<dyn TableProvider>> {
            Ok(Arc::new(
                provider(path, Some(&ATTRIBUTES), zero_based)
                    .with_object_storage_reader()
                    .with_raw_prefilter(setup.raw_prefilter),
            ))
        };
        let label = format!("object storage {path} zero_based={zero_based}");
        report.merge(check_provider(&label, &factory, &[1], 1).await?);
    }
    report.assert_clean();

    // Row for row the same table as the sequential local read, nested attributes
    // included: plain text, multi-member gzip and BGZF.
    let dir = tempfile::tempdir().unwrap();
    let plain = dir.path().join("multi_chrom.gtf");
    write_plain(&plain, &decompressed(MULTI_CHROM_INDEXED));
    let plain = plain.to_str().unwrap();
    for (local, remote, rows) in [
        (MULTI_TAG_PLAIN, MULTI_TAG_PLAIN, 10),
        (SMALL_PLAIN, SMALL_PLAIN, 23),
        (plain, plain, 10),
        (plain, MULTI_CHROM_INDEXED, 10),
        (MULTI_MEMBER_GZIP, MULTI_MEMBER_GZIP, 2000),
    ] {
        let ctx = SessionContext::new();
        ctx.register_table("local", Arc::new(provider(local, None, true)))?;
        ctx.register_table(
            "remote",
            Arc::new(provider(remote, None, true).with_object_storage_reader()),
        )?;
        let local_rows = ctx.sql("SELECT * FROM local").await?.collect().await?;
        let remote_rows = ctx.sql("SELECT * FROM remote").await?.collect().await?;
        assert_eq!(
            remote_rows
                .iter()
                .map(|batch| batch.num_rows())
                .sum::<usize>(),
            rows,
            "{remote}"
        );
        assert_eq!(
            pretty_format_batches(&local_rows)?.to_string(),
            pretty_format_batches(&remote_rows)?.to_string(),
            "{local} read locally and {remote} read through object storage"
        );
    }
    Ok(())
}

#[tokio::test]
async fn filters_on_nested_attributes_and_the_sentinel_match_post_scan() -> Result<()> {
    let predicates = [
        "attributes IS NOT NULL",
        "cardinality(attributes) >= 6",
        "cardinality(attributes) = 0 OR type = 'gene'",
        "attributes[1]['tag'] = 'gene_id'",
        "attributes[1]['value'] LIKE 'ENSG%1'",
        "attributes[2]['tag'] = 'transcript_id'",
        "type = 'gene' AND cardinality(attributes) > 1",
    ];
    let mut report = Report::default();
    for path in [MULTI_TAG_PLAIN, MULTI_CHROM_INDEXED] {
        // Nested only, then the sentinel next to selected attribute columns.
        for attr_fields in [None, Some(&["gene_id", "attributes", "tag"][..])] {
            let factory = move |setup: &ScanSetup| -> Result<Arc<dyn TableProvider>> {
                Ok(Arc::new(
                    provider(path, attr_fields, false).with_raw_prefilter(setup.raw_prefilter),
                ))
            };
            let label = format!("{path} attr_fields={attr_fields:?}");
            report.merge(check_sql_predicates(&label, &factory, 2, &predicates).await?);
            if attr_fields.is_some() {
                let both = [
                    "\"gene_id\" = 'ENSG00000243485.5' OR cardinality(attributes) > 9",
                    "\"gene_id\" = 'ENSG_1' AND cardinality(attributes) = 3",
                    "\"tag\" IS NULL",
                    "\"tag\" LIKE 'basic,%' AND cardinality(attributes) > 5",
                ];
                report.merge(check_sql_predicates(&label, &factory, 2, &both).await?);
            }
        }
    }
    report.assert_clean();

    // The harness compares two answers; make sure they are not both empty.
    let ctx = SessionContext::new();
    ctx.register_table(
        "gtf",
        Arc::new(provider(
            MULTI_TAG_PLAIN,
            Some(&["gene_id", "attributes", "tag"]),
            false,
        )),
    )?;
    for (predicate, rows) in [
        ("attributes[2]['tag'] = 'transcript_id'", 8),
        ("cardinality(attributes) = 5", 2),
        ("\"tag\" LIKE 'basic,%' AND cardinality(attributes) > 5", 8),
    ] {
        let found = count(&ctx, &format!("SELECT * FROM gtf WHERE {predicate}")).await?;
        assert_eq!(found, rows, "{predicate}");
    }
    Ok(())
}

#[tokio::test]
async fn a_coordinate_beyond_u32_fails_only_queries_that_return_its_record() {
    let dir = tempfile::tempdir().unwrap();
    let text = "##format: gtf\n\
        chr1\tsrc\tgene\t100\t200\t.\t+\t.\tgene_id \"small\";\n\
        chr1\tsrc\tregion\t1\t4294967300\t.\t+\t.\tgene_id \"long\";\n\
        chr1\tsrc\tgene\t4294967296\t4294967297\t.\t-\t.\tgene_id \"far\";\n\
        chr2\tsrc\tgene\t300\t400\t0.5\t+\t.\tgene_id \"other\";\n";
    for path in write_all_forms(dir.path(), "overflow", text) {
        for object_storage in [false, true] {
            for zero_based in [false, true] {
                let mut table = provider(&path, Some(&["gene_id"]), zero_based);
                if object_storage {
                    table = table.with_object_storage_reader();
                }
                let ctx = SessionContext::new();
                ctx.register_table("gtf", Arc::new(table)).unwrap();
                let label =
                    format!("{path} object_storage={object_storage} zero_based={zero_based}");
                // Queries that return the long or the far record fail, whatever they
                // select.
                for query in [
                    "SELECT * FROM gtf",
                    "SELECT count(*) FROM gtf",
                    "SELECT \"gene_id\" FROM gtf WHERE chrom = 'chr1'",
                    "SELECT \"gene_id\" FROM gtf WHERE type = 'region'",
                    "SELECT chrom FROM gtf WHERE \"end\" >= 2000",
                    "SELECT chrom FROM gtf WHERE start > 4000000000",
                    "SELECT chrom FROM gtf WHERE \"gene_id\" = 'far'",
                    // The oversized value is tested by a later filter stage, on the
                    // rows an earlier stage left, and its record is returned.
                    "SELECT chrom FROM gtf WHERE type <> 'region' AND (\"end\" >= 2000 OR \"gene_id\" = 'x')",
                    "SELECT chrom FROM gtf WHERE strand <> '-' AND (start > 4000000000 OR \"gene_id\" = 'long')",
                    // Next to a filter the scan does not evaluate (`abs`), a plain
                    // filter that keeps the record does not save the query.
                    "SELECT chrom FROM gtf WHERE type = 'region' AND abs(start) > 0",
                    "SELECT count(*) FROM gtf WHERE \"end\" >= 2000 AND abs(start) > 0",
                    "SELECT count(*) FROM gtf WHERE abs(start) > 0",
                ] {
                    let error = count(&ctx, query).await.expect_err(query).to_string();
                    assert!(
                        error.contains("out of range for a UInt32 column"),
                        "{label}: {query}: {error}"
                    );
                }
                let error = count(&ctx, "SELECT chrom FROM gtf WHERE type = 'region'")
                    .await
                    .unwrap_err()
                    .to_string();
                assert!(
                    error.contains("GTF end 4294967300 is out of range for a UInt32 column"),
                    "{label}: {error}"
                );
                // Queries whose predicates reject both records succeed.
                for (query, rows) in [
                    ("SELECT * FROM gtf WHERE chrom = 'chr2'", 1),
                    ("SELECT * FROM gtf WHERE \"end\" <= 2000", 2),
                    ("SELECT * FROM gtf WHERE \"end\" < 4294967297", 2),
                    ("SELECT * FROM gtf WHERE type = 'gene' AND strand = '+'", 2),
                    ("SELECT * FROM gtf WHERE start BETWEEN 50 AND 500", 2),
                    // A later filter stage rejects the oversized value, or never sees
                    // its row.
                    (
                        "SELECT * FROM gtf WHERE type <> 'region' AND (\"end\" <= 2000 OR \"gene_id\" = 'x')",
                        2,
                    ),
                    (
                        "SELECT * FROM gtf WHERE strand <> '-' AND (\"end\" <= 2000 OR \"gene_id\" = 'x')",
                        2,
                    ),
                    (
                        "SELECT * FROM gtf WHERE \"gene_id\" IN ('small', 'other', 'x', 'y')",
                        2,
                    ),
                    // Next to a filter the scan does not evaluate, a plain filter that
                    // rejects both records still keeps them from failing the query.
                    (
                        "SELECT * FROM gtf WHERE chrom = 'chr2' AND abs(start) > 0",
                        1,
                    ),
                    (
                        "SELECT * FROM gtf WHERE \"end\" <= 2000 AND abs(start) > 0",
                        2,
                    ),
                    (
                        "SELECT * FROM gtf WHERE type = 'gene' AND strand = '+' AND abs(start) > 150",
                        1,
                    ),
                    ("SELECT chrom FROM gtf WHERE score = 0.5", 1),
                ] {
                    match count(&ctx, query).await {
                        Ok(found) => assert_eq!(found, rows, "{label}: {query}"),
                        Err(error) => panic!("{label}: {query}: {error}"),
                    }
                }
            }
        }
    }
}

/// The fixed columns of one record: chrom, start, end, type, source, score (as bits, so
/// that NaN compares), strand, phase.
type FixedColumns = (
    String,
    u32,
    u32,
    String,
    String,
    Option<u32>,
    String,
    Option<u32>,
);

/// What the record reader of this crate returns for a local file: the records in file
/// order, or the error it stops at. It is the reference for the line rules of the scan.
fn reference_records(path: &str) -> std::result::Result<Vec<FixedColumns>, String> {
    GtfLocalReader::new(path)
        .map_err(|error| error.to_string())?
        .into_sync_iterator()
        .map(|record| -> std::result::Result<FixedColumns, String> {
            let record = record.map_err(|error| error.to_string())?;
            Ok((
                record.reference_sequence_name().to_string(),
                record.start(),
                record.end(),
                record.ty().to_string(),
                record.source().to_string(),
                record.score().map(f32::to_bits),
                record.strand().to_string(),
                record.phase().map(u32::from),
            ))
        })
        .collect()
}

/// The fixed columns a one-partition scan returns, in the order it returns them.
async fn scanned_records(table: GtfTableProvider) -> Result<Vec<FixedColumns>> {
    let ctx = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(1));
    ctx.register_table("gtf", Arc::new(table))?;
    let batches = ctx
        .sql("SELECT chrom, start, \"end\", type, source, score, strand, phase FROM gtf")
        .await?
        .collect()
        .await?;
    let mut records = Vec::new();
    for batch in &batches {
        let text = |column: usize| batch.column(column).as_string::<i32>();
        let number = |column: usize| batch.column(column).as_primitive::<UInt32Type>();
        let scores = batch.column(5).as_primitive::<Float32Type>();
        for row in 0..batch.num_rows() {
            records.push((
                text(0).value(row).to_string(),
                number(1).value(row),
                number(2).value(row),
                text(3).value(row).to_string(),
                text(4).value(row).to_string(),
                scores.is_valid(row).then(|| scores.value(row).to_bits()),
                text(6).value(row).to_string(),
                number(7).is_valid(row).then(|| number(7).value(row)),
            ));
        }
    }
    Ok(records)
}

#[tokio::test]
async fn every_read_path_returns_the_records_of_the_record_reader() -> Result<()> {
    // Sequential plain text, gzip and BGZF, the TBI index, and the same files through
    // the object storage layer.
    for (path, rows, indexed) in [
        (SMALL_PLAIN, 23, false),
        (MULTI_TAG_PLAIN, 10, false),
        (NAN_SCORES_PLAIN, 7, false),
        (MULTI_CHROM_INDEXED, 10, true),
        ("tests/multi_chrom_no_dictionary.gtf.gz", 10, false),
        ("tests/last_base.gtf.gz", 3, true),
        ("tests/multimember_split.gtf.gz", 100, false),
        (MULTI_MEMBER_GZIP, 2000, false),
    ] {
        let expected = reference_records(path).unwrap();
        assert_eq!(expected.len(), rows, "{path}");
        let local = provider(path, None, false);
        let mut from_local = scanned_records(local.clone()).await?;
        let mut expected_from_local = expected.clone();
        if indexed {
            // Read region by region: the same records, in the order of the index.
            from_local.sort();
            expected_from_local.sort();
        }
        assert_eq!(from_local, expected_from_local, "{path}");
        assert_eq!(
            scanned_records(local.with_object_storage_reader()).await?,
            expected,
            "{path} through object storage"
        );
    }
    Ok(())
}

/// Lines that are skipped or read leniently; none of them fails a query.
const LENIENT_LINES: &str = "##description: line rules\n\
    #!genome-build GRCh38\n\
    chr1\tsrc\tgene\t100\t200\t.\t+\t.\tgene_id \"kept\";\n\
    \n\
    # a comment\n\
    \r\n\
    chr1\tsrc\tgene\t300\t400\thigh\t+\tx\tgene_id \"crlf\"; tag \"a\";\r\n\
    chr1\tsrc\tgene\t500\t600\t1e2\t+\t.\t\n\
    chr1\tsrc\tgene\t700\t800\t.\t+\t.\tgene_id \"extra\";\tignored \"x\";\tfields\n\
    chr2\tsrc\tgene\t+900\t0950\t.\t-\t2\tgene_id \"spaces\";  \n\
    chr2\tsrc\tgene\t1000\t1100\t.\t-\t.\t.";

#[tokio::test]
async fn lines_that_are_not_records_behave_as_in_the_record_reader_on_every_path() {
    let dir = tempfile::tempdir().unwrap();
    let paths = write_all_forms(dir.path(), "lenient", LENIENT_LINES);
    let expected = reference_records(&paths[0]).unwrap();
    assert_eq!(expected.len(), 6);
    for path in &paths {
        for object_storage in [false, true] {
            let label = format!("{path} object_storage={object_storage}");
            let table = |attr_fields: Option<&[&str]>| {
                let table = provider(path, attr_fields, false);
                if object_storage {
                    table.with_object_storage_reader()
                } else {
                    table
                }
            };
            assert_eq!(
                scanned_records(table(None)).await.unwrap(),
                expected,
                "{label}"
            );

            let ctx = SessionContext::new();
            ctx.register_table("gtf", Arc::new(table(Some(&["gene_id", "tag"]))))
                .unwrap();
            ctx.register_table("nested", Arc::new(table(None))).unwrap();
            // The same six records whichever columns the query reads.
            for (query, rows) in [
                ("SELECT * FROM gtf", 6),
                ("SELECT chrom FROM gtf", 6),
                ("SELECT score FROM gtf", 6),
                ("SELECT \"gene_id\" FROM gtf WHERE type = 'gene'", 6),
                // A score or a phase that is not a number is NULL.
                ("SELECT * FROM gtf WHERE score IS NULL", 5),
                ("SELECT * FROM gtf WHERE score = 100", 1),
                ("SELECT * FROM gtf WHERE phase IS NULL", 5),
                ("SELECT * FROM gtf WHERE phase = 2", 1),
                ("SELECT * FROM gtf WHERE start = 900 AND \"end\" = 950", 1),
                // An empty ninth field and `.` carry no attribute.
                ("SELECT * FROM gtf WHERE \"gene_id\" IS NULL", 2),
                ("SELECT * FROM nested WHERE cardinality(attributes) = 0", 2),
                // The line ending is not part of the last value; fields past the ninth
                // are ignored.
                (
                    "SELECT * FROM gtf WHERE \"gene_id\" = 'crlf' AND \"tag\" = 'a'",
                    1,
                ),
                ("SELECT * FROM nested WHERE cardinality(attributes) = 2", 1),
                ("SELECT * FROM gtf WHERE \"gene_id\" = 'extra'", 1),
                ("SELECT * FROM nested WHERE cardinality(attributes) = 1", 3),
                (
                    "SELECT * FROM gtf WHERE \"gene_id\" IN ('kept', 'crlf', 'extra', 'spaces')",
                    4,
                ),
            ] {
                assert_eq!(count(&ctx, query).await.unwrap(), rows, "{label}: {query}");
            }
        }
    }
}

#[tokio::test]
async fn a_line_that_is_neither_skipped_nor_a_record_fails_every_query_on_every_path() {
    let dir = tempfile::tempdir().unwrap();
    let record = |start: &str, end: &str| {
        format!("chr1\tsrc\tgene\t{start}\t{end}\t.\t+\t.\tgene_id \"bad\";\n")
    };
    for (name, bad_line, message) in [
        (
            "short",
            "chr1\tsrc\tgene\t100\n".to_string(),
            "GTF line has 4 fields, expected 9",
        ),
        (
            "no_attributes",
            "chr1\tsrc\tgene\t100\t200\t.\t+\t.\n".to_string(),
            "GTF line has 8 fields, expected 9",
        ),
        (
            "blank",
            "  \n".to_string(),
            "GTF line has 1 fields, expected 9",
        ),
        (
            "indented_comment",
            " # not a comment\n".to_string(),
            "GTF line has 1 fields, expected 9",
        ),
        (
            "bad_start",
            record("abc", "200"),
            "Invalid start position 'abc': invalid digit found in string",
        ),
        (
            "bad_end",
            record("100", ""),
            "Invalid end position '': cannot parse integer from empty string",
        ),
        (
            "negative_end",
            record("100", "-5"),
            "Invalid end position '-5': invalid digit found in string",
        ),
        (
            "huge_start",
            record("99999999999999999999", "200"),
            "Invalid start position '99999999999999999999': number too large to fit in target type",
        ),
    ] {
        let text = format!(
            "chr1\tsrc\tgene\t100\t200\t.\t+\t.\tgene_id \"first\";\n\
             {bad_line}\
             chr2\tsrc\tgene\t300\t400\t.\t+\t.\tgene_id \"last\";\n"
        );
        let paths = write_all_forms(dir.path(), name, &text);
        // The record reader stops at the same line with the same message.
        let reference = reference_records(&paths[0]).unwrap_err();
        assert!(reference.contains(message), "{name}: {reference}");
        for path in &paths {
            for object_storage in [false, true] {
                let mut table = provider(path, Some(&["gene_id"]), false);
                if object_storage {
                    table = table.with_object_storage_reader();
                }
                let ctx = SessionContext::new();
                ctx.register_table("gtf", Arc::new(table)).unwrap();
                // Whatever the query reads, and whatever its predicates would reject.
                for query in [
                    "SELECT * FROM gtf",
                    "SELECT chrom FROM gtf",
                    "SELECT count(*) FROM gtf",
                    "SELECT score FROM gtf WHERE chrom = 'chr2'",
                    "SELECT \"gene_id\" FROM gtf WHERE \"gene_id\" = 'first'",
                ] {
                    let error = count(&ctx, query).await.expect_err(query).to_string();
                    assert!(
                        error.contains(message),
                        "{path} object_storage={object_storage}: {query}: {error}"
                    );
                }
            }
        }
    }
}

#[tokio::test]
async fn compression_is_detected_from_the_content_of_a_local_file() -> Result<()> {
    // The names say nothing about the compression, or say the wrong thing.
    let dir = tempfile::tempdir()?;
    let text = std::fs::read_to_string(SMALL_PLAIN)?;
    let gzip = dir.path().join("gzip_without_suffix.gtf");
    write_gzip(&gzip, &text);
    let bgzf = dir.path().join("bgzf_without_suffix.gtf");
    write_bgzf(&bgzf, &text);
    let plain = dir.path().join("plain_text.gtf.gz");
    write_plain(&plain, &text);
    let expected = scanned_records(provider(SMALL_PLAIN, None, false)).await?;
    assert!(!expected.is_empty());
    for path in [gzip, bgzf, plain] {
        let path = path.to_str().unwrap();
        let found = scanned_records(provider(path, None, false)).await?;
        assert_eq!(found, expected, "{path}");
    }
    Ok(())
}

/// chrom, start and end of every row, in the order a one-partition scan returns them.
async fn positions_in_scan_order(path: &str, filter: &str) -> Result<Vec<(String, u32, u32)>> {
    let ctx = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(1));
    ctx.register_table("gtf", Arc::new(provider(path, None, false)))?;
    let batches = ctx
        .sql(&format!("SELECT chrom, start, \"end\" FROM gtf {filter}"))
        .await?
        .collect()
        .await?;
    let mut rows = Vec::new();
    for batch in &batches {
        let chrom = batch.column(0).as_string::<i32>();
        let start = batch.column(1).as_primitive::<UInt32Type>();
        let end = batch.column(2).as_primitive::<UInt32Type>();
        for row in 0..batch.num_rows() {
            rows.push((
                chrom.value(row).to_string(),
                start.value(row),
                end.value(row),
            ));
        }
    }
    Ok(rows)
}

#[tokio::test]
async fn a_one_partition_indexed_scan_returns_the_rows_in_file_order() -> Result<()> {
    let in_file: Vec<(String, u32, u32)> = decompressed(MULTI_CHROM_INDEXED)
        .lines()
        .filter(|line| !line.starts_with('#'))
        .map(|line| {
            let fields: Vec<&str> = line.split('\t').collect();
            (
                fields[0].to_string(),
                fields[3].parse().unwrap(),
                fields[4].parse().unwrap(),
            )
        })
        .collect();
    assert_eq!(in_file.len(), 10);
    assert_eq!(
        positions_in_scan_order(MULTI_CHROM_INDEXED, "").await?,
        in_file
    );
    // A chromosome list is read in the order of the file, not of the list.
    let listed: Vec<_> = in_file
        .iter()
        .filter(|row| row.0 != "chr2")
        .cloned()
        .collect();
    assert_eq!(
        positions_in_scan_order(
            MULTI_CHROM_INDEXED,
            "WHERE chrom IN ('chrX', 'chr1', 'nope', 'absent')"
        )
        .await?,
        listed
    );
    Ok(())
}

#[tokio::test]
async fn comment_lines_between_the_records_of_an_indexed_file_are_skipped() -> Result<()> {
    // The records of the edge-case file with a comment after each one. An index query
    // returns those lines with the records.
    let path = "tests/comments_between_records.gtf.gz";
    let plain = "tests/pushdown_edge_cases.gtf";
    let ctx = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(4));
    ctx.register_table("gtf", Arc::new(provider(path, Some(&["gene_id"]), false)))?;
    let plan = ctx.table("gtf").await?.create_physical_plan().await?;
    assert!(
        datafusion::physical_plan::ExecutionPlanProperties::output_partitioning(&plan)
            .partition_count()
            > 1,
        "the index was not used"
    );
    assert_eq!(count(&ctx, "SELECT * FROM gtf").await?, 14);
    for filter in [
        "",
        "WHERE chrom = 'chr1'",
        "WHERE chrom = 'chr1' AND start >= 300",
        "WHERE chrom = 'chr1' AND start BETWEEN 40 AND 1000 AND \"end\" < 2000",
        "WHERE chrom IN ('chr2', 'chrX', 'nope', 'absent') AND type <> 'gene'",
    ] {
        let expected = positions_in_scan_order(plain, filter).await?;
        assert!(!expected.is_empty(), "{filter}");
        assert_eq!(
            positions_in_scan_order(path, filter).await?,
            expected,
            "{filter}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn the_plan_names_the_scan_and_its_projection() -> Result<()> {
    for path in [SMALL_PLAIN, MULTI_CHROM_INDEXED] {
        let ctx = SessionContext::new();
        ctx.register_table("gtf", Arc::new(provider(path, Some(&["gene_id"]), false)))?;
        for (query, scan) in [
            (
                "SELECT * FROM gtf",
                "GtfExec: projection=[chrom, start, end, type, source, score, strand, phase, gene_id]",
            ),
            (
                "SELECT start, gene_id FROM gtf WHERE chrom = 'chr1'",
                "GtfExec: projection=[chrom, start, gene_id]",
            ),
        ] {
            let batches = ctx
                .sql(&format!("EXPLAIN {query}"))
                .await?
                .collect()
                .await?;
            let plan = pretty_format_batches(&batches)?.to_string();
            assert!(plan.contains(scan), "{path}: {query}:\n{plan}");
        }
    }
    Ok(())
}

#[tokio::test]
async fn filters_that_can_fail_behave_as_on_a_materialized_table() -> Result<()> {
    // A cast fails on `NA`. Whether the query fails is decided by DataFusion's own
    // evaluation order on the full table, so the scan must neither raise the error
    // itself nor remove the row that causes it. A function that reads the schema
    // (`arrow_field`) must see the schema of the table.
    let dir = tempfile::tempdir()?;
    let record = |source: &str, kind: &str| {
        format!("chr1\t{source}\t{kind}\t1\t200\t.\t+\t.\tgene_id \"a\";\n")
    };
    let queries = [
        "source <> 'NA' AND CAST(source AS INT) > 0",
        "CAST(source AS INT) > 0 AND source <> 'NA'",
        "CAST(source AS INT) > 0 AND type = 'gene'",
        "type = 'gene' AND CAST(source AS INT) > 0",
        "NOT arrow_field(start)['nullable']",
        "chrom = 'chr1' AND NOT arrow_field(start)['nullable']",
        // Functions that cannot fail are pushed like comparisons.
        "upper(type) = 'GENE' AND length(source) = 1",
        "starts_with(lower(source), 'n') OR trim(type) = 'gene'",
    ];
    for (name, text) in [
        ("guarded.gtf", record("NA", "gene")),
        ("exon.gtf", record("NA", "exon")),
        (
            "mixed.gtf",
            record("NA", "exon") + &record("5", "gene") + &record("0", "gene"),
        ),
    ] {
        let path = dir.path().join(name);
        std::fs::write(&path, text)?;
        let ctx = SessionContext::new();
        ctx.register_table(
            "gtf",
            Arc::new(provider(path.to_str().unwrap(), None, false)),
        )?;
        let all_rows = ctx.table("gtf").await?.collect().await?;
        ctx.register_table("mat", ctx.read_batches(all_rows)?.into_view())?;
        for query in queries {
            let on = |table: &str| format!("SELECT * FROM {table} WHERE {query}");
            let expected = count(&ctx, &on("mat")).await.ok();
            let found = count(&ctx, &on("gtf")).await.ok();
            assert_eq!(found, expected, "{name}: {query}");
        }
        // The cases as reported: no error where the guard rejects the only row, the
        // error where the cast comes first, and the row a schema test keeps.
        let outcome = |index: usize| {
            let ctx = ctx.clone();
            async move {
                let query = format!("SELECT * FROM gtf WHERE {}", queries[index]);
                count(&ctx, &query).await.ok()
            }
        };
        if name.starts_with("guarded") {
            assert_eq!(outcome(0).await, Some(0));
            assert_eq!(outcome(4).await, Some(1));
        }
        if name.starts_with("exon") {
            assert_eq!(outcome(2).await, None);
        }
    }
    Ok(())
}

#[tokio::test]
async fn an_index_with_a_name_that_is_not_utf8_is_not_used() -> Result<()> {
    // The chromosome of the one record is the bytes `chr\xff`. A lossy copy of the
    // name in the index would not match the record, and the scan would return nothing.
    let path = "tests/non_utf8_chrom.gtf.gz";
    let ctx = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(4));
    ctx.register_table("gtf", Arc::new(provider(path, None, false)))?;
    assert_eq!(count(&ctx, "SELECT start FROM gtf").await?, 1);
    assert_eq!(
        count(&ctx, "SELECT start FROM gtf WHERE start >= 50").await?,
        1
    );
    // The name is still not text: a query that returns it fails, as without an index.
    assert!(count(&ctx, "SELECT chrom FROM gtf").await.is_err());
    Ok(())
}

#[tokio::test]
async fn a_session_function_named_like_a_built_in_is_not_pushed() -> Result<()> {
    // A session can register its own `upper`. Nothing is known about that function, so
    // its filter is not evaluated by the scan, and the scan removes no row next to it:
    // the error DataFusion reports on the full table is reported here as well.
    use datafusion::arrow::datatypes::DataType;
    use datafusion::logical_expr::{ColumnarValue, Volatility, create_udf};
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("exon.gtf");
    std::fs::write(&path, "chr1\tNA\texon\t1\t200\t.\t+\t.\tgene_id \"a\";\n")?;
    let ctx = SessionContext::new();
    ctx.register_udf(create_udf(
        "upper",
        vec![DataType::Utf8],
        DataType::Utf8,
        Volatility::Immutable,
        Arc::new(|_: &[ColumnarValue]| {
            datafusion::common::exec_err!("this upper accepts no value")
        }),
    ));
    ctx.register_table(
        "gtf",
        Arc::new(provider(path.to_str().unwrap(), None, false)),
    )?;
    let all_rows = ctx.table("gtf").await?.collect().await?;
    ctx.register_table("mat", ctx.read_batches(all_rows)?.into_view())?;
    for table in ["mat", "gtf"] {
        let query = format!(
            "SELECT * FROM {table} WHERE upper(source) = 'OK' AND lower(btrim(type)) = 'gene'"
        );
        let error = count(&ctx, &query).await.expect_err(table).to_string();
        assert!(
            error.contains("this upper accepts no value"),
            "{table}: {error}"
        );
    }
    Ok(())
}

#[cfg(unix)]
#[test]
fn opening_a_pipe_does_not_block_the_runtime() {
    // The runtime has one thread, and the writer opens the pipe only after another task
    // of that runtime has run. An open on the runtime thread would wait for the writer
    // and keep that task from running, for ever.
    use std::sync::mpsc::channel;
    use std::time::Duration;
    let dir = tempfile::tempdir().unwrap();
    let fifo = dir.path().join("piped.gtf");
    assert!(
        std::process::Command::new("mkfifo")
            .arg(&fifo)
            .status()
            .unwrap()
            .success()
    );
    let (start_writer, writer_may_start) = channel::<()>();
    let (done, result) = channel::<usize>();
    {
        let fifo = fifo.clone();
        std::thread::spawn(move || {
            if writer_may_start.recv().is_ok() {
                std::fs::write(fifo, "chr1\tNA\texon\t1\t200\t.\t+\t.\tgene_id \"a\";\n").unwrap();
            }
        });
    }
    std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap();
        let rows = runtime.block_on(async {
            let ctx = SessionContext::new();
            ctx.register_table(
                "gtf",
                Arc::new(provider(fifo.to_str().unwrap(), None, false)),
            )
            .unwrap();
            let other_task = async {
                tokio::time::sleep(Duration::from_millis(20)).await;
                start_writer.send(()).unwrap();
            };
            let (rows, ()) = tokio::join!(count(&ctx, "SELECT * FROM gtf"), other_task);
            rows.unwrap()
        });
        let _ = done.send(rows);
    });
    let rows = result
        .recv_timeout(Duration::from_secs(20))
        .expect("opening the pipe blocked the only thread of the runtime");
    assert_eq!(rows, 1);
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_pipe_is_read_from_its_first_byte() -> Result<()> {
    // A pipe cannot be opened twice: the bytes read to detect the compression must
    // reach the reader.
    let dir = tempfile::tempdir()?;
    let fifo = dir.path().join("piped.gtf");
    assert!(
        std::process::Command::new("mkfifo")
            .arg(&fifo)
            .status()?
            .success()
    );
    let text = "chr1\tsrc\tgene\t100\t200\t.\t+\t.\tgene_id \"a\";\n";
    let writer = {
        let fifo = fifo.clone();
        std::thread::spawn(move || std::fs::write(fifo, text).unwrap())
    };
    let ctx = SessionContext::new();
    ctx.register_table(
        "gtf",
        Arc::new(provider(fifo.to_str().unwrap(), None, false)),
    )?;
    let rows = tokio::time::timeout(
        std::time::Duration::from_secs(30),
        count(&ctx, "SELECT * FROM gtf"),
    )
    .await
    .expect("the pipe was read a second time")?;
    assert_eq!(rows, 1);
    writer.join().unwrap();
    Ok(())
}

/// Whether another task gets to run while a query that returns no rows is part-way
/// through a file of `records` records.
async fn another_task_runs_during_a_scan_of(records: usize) -> Result<bool> {
    use std::sync::atomic::{AtomicBool, Ordering};
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("many.gtf");
    let mut text = String::new();
    for record in 0..records {
        text.push_str(&format!(
            "chr1\tsrc\tgene\t{}\t{}\t.\t+\t.\tgene_id \"a\";\n",
            record + 1,
            record + 10
        ));
    }
    std::fs::write(&path, text)?;
    let ctx = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(1));
    let table = provider(path.to_str().unwrap(), None, false);
    let counters = table.scan_counters();
    ctx.register_table("gtf", Arc::new(table))?;
    let rows = ctx
        .sql("SELECT * FROM gtf WHERE type LIKE '%missing'")
        .await?;
    let done = AtomicBool::new(false);
    let query = async {
        let batches = rows.collect().await;
        done.store(true, Ordering::SeqCst);
        batches
    };
    // The observer runs each time the query yields. Opening the file is one such time,
    // before a record is read; the others are pauses of the scan itself.
    let observer = async {
        let mut part_way = false;
        while !done.load(Ordering::SeqCst) {
            let read = counters.records();
            part_way |= read > 0 && read < records;
            tokio::task::yield_now().await;
        }
        part_way
    };
    let (batches, part_way) = tokio::join!(query, observer);
    assert_eq!(
        batches?.iter().map(|batch| batch.num_rows()).sum::<usize>(),
        0
    );
    Ok(part_way)
}

#[tokio::test]
async fn a_scan_that_returns_no_rows_still_lets_other_tasks_run() -> Result<()> {
    // A small file is read without a pause, which shows that nothing else in the query
    // yields between its records; a large one is not.
    assert!(!another_task_runs_during_a_scan_of(100).await?);
    assert!(another_task_runs_during_a_scan_of(200_000).await?);
    Ok(())
}
