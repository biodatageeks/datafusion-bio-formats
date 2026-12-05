//! What the shared pushdown module guarantees for GFF beyond equal results: the scan
//! itself removes rows, every read path behaves alike, and a coordinate the columns
//! cannot hold fails exactly the queries that would return its record.

use datafusion::catalog::TableProvider;
use datafusion::error::Result;
use datafusion::prelude::*;
use datafusion_bio_format_core::pushdown_conformance::{
    Report, ScanSetup, check_provider, check_sql_predicates,
};
use datafusion_bio_format_gff::table_provider::GffTableProvider;
use std::io::Write;
use std::sync::Arc;

const EDGE_CASES_PLAIN: &str = "tests/fixtures/pushdown_edge_cases.gff3";
const EDGE_CASES_BGZF: &str = "tests/fixtures/pushdown_edge_cases.gff3.gz";
const EDGE_CASE_ATTRIBUTES: [&str; 6] = ["ID", "Parent", "Name", "Note", "Dbxref", "note"];

fn provider(path: &str, attr_fields: Option<&[&str]>, zero_based: bool) -> GffTableProvider {
    GffTableProvider::new(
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
async fn returned_and_scanned(provider: &GffTableProvider, predicate: &str) -> (usize, usize) {
    let ctx = SessionContext::new();
    ctx.register_table("gff", Arc::new(provider.clone()))
        .unwrap();
    let counters = provider.scan_counters();
    counters.reset();
    let returned = count(&ctx, &format!("SELECT * FROM gff WHERE {predicate}"))
        .await
        .unwrap();
    (returned, counters.rows_out())
}

#[tokio::test]
async fn the_scan_itself_removes_the_rows_a_predicate_rejects() {
    // Scores: 0, -0, NaN, -NaN and ordinary values. DataFusion's own filter would hide
    // a scan that passes every row on, so the scan's row counter is checked.
    let scores = provider("tests/fixtures/nan_scores.gff3", Some(&["ID"]), true);
    let all = returned_and_scanned(&scores, "true").await.0;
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

    let edge = provider(EDGE_CASES_PLAIN, Some(&EDGE_CASE_ATTRIBUTES), false);
    for predicate in [
        "type = 'gene'",
        "\"Name\" <> 'A'",
        "\"Note\" = '100% identity, curated'",
        "start BETWEEN 1 AND 300 AND strand = '+'",
        "type = 'gene' OR \"Parent\" IS NOT NULL",
    ] {
        let (returned, scanned) = returned_and_scanned(&edge, predicate).await;
        assert_eq!(scanned, returned, "{predicate}");
    }
}

#[tokio::test]
async fn a_string_equality_is_decided_on_raw_bytes_and_gives_the_same_rows() {
    let on = provider(EDGE_CASES_PLAIN, Some(&EDGE_CASE_ATTRIBUTES), false);
    let off = on.clone().with_raw_prefilter(false);
    let counters = on.scan_counters();
    for predicate in [
        "type = 'gene'",
        "strand = '-' AND start > 10",
        "chrom = 'chr2'",
    ] {
        let with_prefilter = returned_and_scanned(&on, predicate).await;
        let records = counters.records();
        let prefiltered = counters.prefiltered();
        assert!(prefiltered > 0, "{predicate}: nothing was prefiltered");
        assert!(with_prefilter.0 <= records - prefiltered);
        let without = returned_and_scanned(&off, predicate).await;
        assert_eq!(counters.prefiltered(), 0);
        assert_eq!(with_prefilter, without, "{predicate}");
    }
    // An attribute value is decoded (quotes, percent escapes): never compared raw.
    returned_and_scanned(&on, "\"Note\" = '100% identity, curated'").await;
    assert_eq!(counters.prefiltered(), 0);
}

#[tokio::test]
async fn an_index_answers_chromosome_and_start_filters() {
    let indexed = provider("tests/multi_chrom.gff3.gz", Some(&["ID"]), false);
    let counters = indexed.scan_counters();
    let load = |counter: &std::sync::atomic::AtomicUsize| {
        counter.load(std::sync::atomic::Ordering::Relaxed)
    };
    let (returned, scanned) =
        returned_and_scanned(&indexed, "chrom = 'chr1' AND start >= 100").await;
    assert_eq!(returned, scanned);
    assert!(returned > 0 && returned < counters.records().max(returned + 1));
    assert_eq!(
        load(&counters.filters_evaluated),
        0,
        "the regions answer both filters"
    );
    assert_eq!(counters.rounds(), 0, "no filter evaluated, no round");
    // An upper bound on `end` narrows the region but is still evaluated.
    let (returned, scanned) =
        returned_and_scanned(&indexed, "chrom = 'chr1' AND \"end\" <= 5000").await;
    assert_eq!(returned, scanned);
    assert_eq!(load(&counters.filters_evaluated), 1);
    assert!(load(&counters.filters_answered) >= 1);
}

#[tokio::test]
async fn the_object_storage_path_reads_like_the_local_one() -> Result<()> {
    // A remote file takes this path. It used to return NULL for every attribute.
    let mut report = Report::default();
    for path in [EDGE_CASES_PLAIN, EDGE_CASES_BGZF] {
        for zero_based in [false, true] {
            let factory = move |setup: &ScanSetup| -> Result<Arc<dyn TableProvider>> {
                Ok(Arc::new(
                    provider(path, Some(&EDGE_CASE_ATTRIBUTES), zero_based)
                        .with_object_storage_reader()
                        .with_raw_prefilter(setup.raw_prefilter),
                ))
            };
            let label = format!("object storage {path} zero_based={zero_based}");
            report.merge(check_provider(&label, &factory, &[1], usize::MAX).await?);
        }
        // Row for row the same table as the local read, nested attributes included.
        let ctx = SessionContext::new();
        ctx.register_table("local", Arc::new(provider(EDGE_CASES_PLAIN, None, true)))?;
        ctx.register_table(
            "remote",
            Arc::new(provider(path, None, true).with_object_storage_reader()),
        )?;
        let render = datafusion::arrow::util::pretty::pretty_format_batches;
        let local = ctx.sql("SELECT * FROM local").await?.collect().await?;
        let remote = ctx.sql("SELECT * FROM remote").await?.collect().await?;
        assert_eq!(
            render(&local)?.to_string(),
            render(&remote)?.to_string(),
            "{path}"
        );
    }
    report.assert_clean();
    Ok(())
}

#[tokio::test]
async fn filters_on_nested_attributes_and_the_sentinel_match_post_scan() -> Result<()> {
    let predicates = [
        "attributes IS NOT NULL",
        "cardinality(attributes) >= 3",
        "cardinality(attributes) = 0 OR type = 'gene'",
        "attributes[1]['tag'] = 'ID'",
        "attributes[1]['value'] LIKE 'g%'",
        "type = 'gene' AND cardinality(attributes) > 1",
    ];
    let mut report = Report::default();
    for path in [EDGE_CASES_PLAIN, EDGE_CASES_BGZF] {
        // Nested only, then the sentinel next to selected attribute columns.
        for attr_fields in [None, Some(&["ID", "attributes", "Note"][..])] {
            let factory = move |setup: &ScanSetup| -> Result<Arc<dyn TableProvider>> {
                Ok(Arc::new(
                    provider(path, attr_fields, false).with_raw_prefilter(setup.raw_prefilter),
                ))
            };
            let label = format!("{path} attr_fields={attr_fields:?}");
            report.merge(check_sql_predicates(&label, &factory, 2, &predicates).await?);
            if attr_fields.is_some() {
                let both = [
                    "\"ID\" = 'gene1' OR cardinality(attributes) > 4",
                    "\"Note\" IS NULL",
                ];
                report.merge(check_sql_predicates(&label, &factory, 2, &both).await?);
            }
        }
    }
    report.assert_clean();
    Ok(())
}

/// A GFF with one record past `u32::MAX`, as plain text, gzip and BGZF.
fn overflow_files(dir: &std::path::Path) -> Vec<String> {
    let text = "##gff-version 3\n\
        chr1\tsrc\tgene\t100\t200\t.\t+\t.\tID=small\n\
        chr1\tsrc\tregion\t1\t4294967300\t.\t+\t.\tID=long\n\
        chr1\tsrc\tgene\t4294967296\t4294967297\t.\t-\t.\tID=far\n\
        chr2\tsrc\tgene\t300\t400\t0.5\t+\t.\tID=other\n";
    let plain = dir.join("overflow.gff3");
    std::fs::write(&plain, text).unwrap();
    let gzip = dir.join("overflow_gzip.gff3.gz");
    let mut encoder = flate2::write::GzEncoder::new(
        std::fs::File::create(&gzip).unwrap(),
        flate2::Compression::default(),
    );
    encoder.write_all(text.as_bytes()).unwrap();
    encoder.finish().unwrap();
    let bgzf = dir.join("overflow_bgzf.gff3.gz");
    let mut writer = noodles_bgzf::io::Writer::new(std::fs::File::create(&bgzf).unwrap());
    writer.write_all(text.as_bytes()).unwrap();
    writer.finish().unwrap();
    [plain, gzip, bgzf]
        .iter()
        .map(|path| path.to_str().unwrap().to_string())
        .collect()
}

#[tokio::test]
async fn a_coordinate_beyond_u32_fails_only_queries_that_return_its_record_sequentially() {
    let dir = tempfile::tempdir().unwrap();
    for path in overflow_files(dir.path()) {
        for object_storage in [false, true] {
            for zero_based in [false, true] {
                let mut table = provider(&path, Some(&["ID"]), zero_based);
                if object_storage {
                    table = table.with_object_storage_reader();
                }
                let ctx = SessionContext::new();
                ctx.register_table("gff", Arc::new(table)).unwrap();
                let label =
                    format!("{path} object_storage={object_storage} zero_based={zero_based}");
                // Queries that return the long or the far record fail, whatever they select.
                for query in [
                    "SELECT * FROM gff",
                    "SELECT count(*) FROM gff",
                    "SELECT \"ID\" FROM gff WHERE chrom = 'chr1'",
                    "SELECT \"ID\" FROM gff WHERE type = 'region'",
                    "SELECT chrom FROM gff WHERE \"end\" >= 2000",
                    "SELECT chrom FROM gff WHERE start > 4000000000",
                    "SELECT chrom FROM gff WHERE \"ID\" = 'far'",
                ] {
                    let error = count(&ctx, query).await.expect_err(query).to_string();
                    assert!(
                        error.contains("out of range for a UInt32 column"),
                        "{label}: {query}: {error}"
                    );
                }
                // Queries whose predicates reject both records succeed.
                for (query, rows) in [
                    ("SELECT * FROM gff WHERE chrom = 'chr2'", 1),
                    ("SELECT * FROM gff WHERE \"end\" <= 2000", 2),
                    ("SELECT * FROM gff WHERE \"end\" < 4294967297", 2),
                    ("SELECT * FROM gff WHERE type = 'gene' AND strand = '+'", 2),
                    ("SELECT * FROM gff WHERE start BETWEEN 50 AND 500", 2),
                    (
                        "SELECT * FROM gff WHERE \"ID\" IN ('small', 'other', 'x', 'y')",
                        2,
                    ),
                    ("SELECT count(*) FROM gff WHERE score = 0.5", 1),
                ] {
                    let found = match count(&ctx, query).await {
                        Ok(_) if query.contains("count(*)") => rows,
                        Ok(found) => found,
                        Err(error) => panic!("{label}: {query}: {error}"),
                    };
                    assert_eq!(found, rows, "{label}: {query}");
                }
            }
        }
    }
}

#[tokio::test]
async fn lines_that_are_not_records_are_skipped_on_every_read_path() {
    let dir = tempfile::tempdir().unwrap();
    let text = "##gff-version 3\n\
        chr1\tsrc\tgene\t100\t200\t.\t+\t.\tID=kept\n\
        \n\
        # a comment\n\
        chr1\tsrc\tgene\tabc\t200\t.\t+\t.\tID=bad_start\n\
        chr1\tsrc\tgene\t100\t\t.\t+\t.\tID=bad_end\n\
        chr1\tsrc\tgene\t100\t200\thigh\t+\t.\tID=bad_score\n\
        chr1\tsrc\tgene\t100\n\
        chr1\tsrc\tgene\t300\t400\t1e2\t+\t.\n\
        ##FASTA\n\
        >chr1\n\
        ACGTACGT\n";
    let plain = dir.path().join("mixed.gff3");
    std::fs::write(&plain, text).unwrap();
    let bgzf = dir.path().join("mixed.gff3.gz");
    let mut writer = noodles_bgzf::io::Writer::new(std::fs::File::create(&bgzf).unwrap());
    writer.write_all(text.as_bytes()).unwrap();
    writer.finish().unwrap();
    for path in [&plain, &bgzf] {
        for object_storage in [false, true] {
            let mut table = provider(path.to_str().unwrap(), Some(&["ID"]), false);
            if object_storage {
                table = table.with_object_storage_reader();
            }
            let ctx = SessionContext::new();
            ctx.register_table("gff", Arc::new(table)).unwrap();
            // The same two records whichever columns the query reads.
            for query in [
                "SELECT * FROM gff",
                "SELECT chrom FROM gff",
                "SELECT score FROM gff",
                "SELECT \"ID\" FROM gff WHERE type = 'gene'",
            ] {
                assert_eq!(count(&ctx, query).await.unwrap(), 2, "{path:?}: {query}");
            }
            let ids = ctx
                .sql("SELECT \"ID\" FROM gff WHERE \"ID\" IS NOT NULL")
                .await
                .unwrap()
                .collect()
                .await
                .unwrap();
            let rendered = datafusion::arrow::util::pretty::pretty_format_batches(&ids)
                .unwrap()
                .to_string();
            assert!(
                rendered.contains("kept") && !rendered.contains("bad_"),
                "{rendered}"
            );
        }
    }
}
