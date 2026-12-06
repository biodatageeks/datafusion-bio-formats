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
    // Next to a filter the scan does not evaluate (`abs`), the scan removes no row: the
    // index selects no region and every record is passed on to DataFusion.
    let all = returned_and_scanned(&indexed, "true").await.1;
    let (returned, scanned) =
        returned_and_scanned(&indexed, "chrom = 'chr1' AND abs(start) >= 100").await;
    assert!(returned > 0 && returned < all);
    assert_eq!(scanned, all);
    assert_eq!(load(&counters.filters_evaluated), 0);
    assert_eq!(load(&counters.filters_answered), 0);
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
                    // The oversized value is tested by a later filter stage, on the
                    // rows an earlier stage left, and its record is returned.
                    "SELECT chrom FROM gff WHERE type <> 'region' AND (\"end\" >= 2000 OR \"ID\" = 'x')",
                    "SELECT chrom FROM gff WHERE strand <> '-' AND (start > 4000000000 OR \"ID\" = 'long')",
                    // Next to a filter the scan does not evaluate (`abs`), a plain
                    // filter that keeps the record does not save the query.
                    "SELECT chrom FROM gff WHERE type = 'region' AND abs(start) > 0",
                    "SELECT count(*) FROM gff WHERE \"end\" >= 2000 AND abs(start) > 0",
                    "SELECT count(*) FROM gff WHERE abs(start) > 0",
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
                    // A later filter stage rejects the oversized value, or never sees
                    // its row.
                    (
                        "SELECT * FROM gff WHERE type <> 'region' AND (\"end\" <= 2000 OR \"ID\" = 'x')",
                        2,
                    ),
                    (
                        "SELECT * FROM gff WHERE strand <> '-' AND (\"end\" <= 2000 OR \"ID\" = 'x')",
                        2,
                    ),
                    (
                        "SELECT * FROM gff WHERE \"ID\" IN ('small', 'other', 'x', 'y')",
                        2,
                    ),
                    // Next to a filter the scan does not evaluate, a plain filter that
                    // rejects both records still keeps them from failing the query.
                    (
                        "SELECT * FROM gff WHERE chrom = 'chr2' AND abs(start) > 0",
                        1,
                    ),
                    (
                        "SELECT * FROM gff WHERE \"end\" <= 2000 AND abs(start) > 0",
                        2,
                    ),
                    (
                        "SELECT * FROM gff WHERE type = 'gene' AND strand = '+' AND abs(start) > 150",
                        1,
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

/// Every row of a file as text, in the order a one-partition scan returns them.
async fn rows_in_scan_order(path: &str, columns: &str, filter: &str) -> Result<Vec<String>> {
    let ctx = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(1));
    ctx.register_table("gff", Arc::new(provider(path, Some(&["ID"]), false)))?;
    let batches = ctx
        .sql(&format!("SELECT {columns} FROM gff {filter}"))
        .await?
        .collect()
        .await?;
    let table = datafusion::arrow::util::pretty::pretty_format_batches(&batches)?.to_string();
    // Header and borders off: three lines above the rows, one below.
    let lines: Vec<String> = table.lines().map(|line| line.to_string()).collect();
    Ok(lines
        .get(3..lines.len().saturating_sub(1))
        .unwrap_or_default()
        .to_vec())
}

#[tokio::test]
async fn compression_is_detected_from_the_content_of_a_local_file() -> Result<()> {
    // The names say nothing about the compression, or say the wrong thing.
    let dir = tempfile::tempdir()?;
    let text = std::fs::read_to_string(EDGE_CASES_PLAIN)?;
    let gzip = dir.path().join("gzip_without_suffix.gff3");
    let mut encoder = flate2::write::GzEncoder::new(
        std::fs::File::create(&gzip)?,
        flate2::Compression::default(),
    );
    encoder.write_all(text.as_bytes())?;
    encoder.finish()?;
    let bgzf = dir.path().join("bgzf_without_suffix.gff3");
    let mut writer = noodles_bgzf::io::Writer::new(std::fs::File::create(&bgzf)?);
    writer.write_all(text.as_bytes())?;
    writer.finish()?;
    let plain = dir.path().join("plain_text.gff3.gz");
    std::fs::write(&plain, &text)?;
    let expected = rows_in_scan_order(EDGE_CASES_PLAIN, "*", "").await?;
    assert_eq!(expected.len(), 14);
    for path in [gzip, bgzf, plain] {
        let path = path.to_str().unwrap();
        assert_eq!(rows_in_scan_order(path, "*", "").await?, expected, "{path}");
    }
    Ok(())
}

#[tokio::test]
async fn a_one_partition_indexed_scan_returns_the_rows_in_file_order() -> Result<()> {
    // The plain file holds the records of the indexed one in the same order.
    let columns = "chrom, start, \"end\", type, \"ID\"";
    let in_file = rows_in_scan_order(EDGE_CASES_PLAIN, columns, "").await?;
    assert_eq!(in_file.len(), 14);
    assert_eq!(
        rows_in_scan_order(EDGE_CASES_BGZF, columns, "").await?,
        in_file
    );
    // A chromosome list is read in the order of the file, not of the list.
    let filter = "WHERE chrom IN ('chrX', 'chr1', 'nope', 'absent')";
    let listed = rows_in_scan_order(EDGE_CASES_PLAIN, columns, filter).await?;
    assert_eq!(listed.len(), 11);
    assert_eq!(
        rows_in_scan_order(EDGE_CASES_BGZF, columns, filter).await?,
        listed
    );
    Ok(())
}

#[tokio::test]
async fn comment_lines_between_the_records_of_an_indexed_file_are_skipped() -> Result<()> {
    // The records of the edge-case file with a directive or a comment after each one;
    // `###` lines are common in GFF3. An index query returns those lines with the records.
    let path = "tests/fixtures/directives_between_records.gff3.gz";
    let ctx = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(4));
    ctx.register_table("gff", Arc::new(provider(path, Some(&["ID"]), false)))?;
    let plan = ctx.table("gff").await?.create_physical_plan().await?;
    assert!(
        datafusion::physical_plan::ExecutionPlanProperties::output_partitioning(&plan)
            .partition_count()
            > 1,
        "the index was not used"
    );
    assert_eq!(count(&ctx, "SELECT * FROM gff").await?, 14);
    let columns = "chrom, start, \"end\", type, \"ID\"";
    for filter in [
        "",
        "WHERE chrom = 'chr1'",
        "WHERE chrom = 'chr1' AND start >= 300",
        "WHERE chrom = 'chr1' AND start BETWEEN 40 AND 1000 AND \"end\" < 2000",
        "WHERE chrom IN ('chr2', 'chrX', 'nope', 'absent') AND type <> 'gene'",
        "WHERE chrom = 'chr2' AND \"ID\" = 'c5'",
    ] {
        assert_eq!(
            rows_in_scan_order(path, columns, filter).await?,
            rows_in_scan_order(EDGE_CASES_PLAIN, columns, filter).await?,
            "{filter}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn the_plan_names_the_scan_and_its_projection() -> Result<()> {
    for path in [EDGE_CASES_PLAIN, EDGE_CASES_BGZF] {
        let ctx = SessionContext::new();
        ctx.register_table("gff", Arc::new(provider(path, Some(&["ID"]), false)))?;
        for (query, scan) in [
            (
                "SELECT * FROM gff",
                "GffExec: projection=[chrom, start, end, type, source, score, strand, phase, ID]",
            ),
            (
                "SELECT start, \"ID\" FROM gff WHERE chrom = 'chr1'",
                "GffExec: projection=[chrom, start, ID]",
            ),
        ] {
            let batches = ctx
                .sql(&format!("EXPLAIN {query}"))
                .await?
                .collect()
                .await?;
            let plan =
                datafusion::arrow::util::pretty::pretty_format_batches(&batches)?.to_string();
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
    let record =
        |source: &str, kind: &str| format!("chr1\t{source}\t{kind}\t1\t200\t.\t+\t.\tID=a\n");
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
        ("guarded.gff3", record("NA", "gene")),
        ("exon.gff3", record("NA", "exon")),
        (
            "mixed.gff3",
            record("NA", "exon") + &record("5", "gene") + &record("0", "gene"),
        ),
    ] {
        let path = dir.path().join(name);
        std::fs::write(&path, text)?;
        let ctx = SessionContext::new();
        ctx.register_table(
            "gff",
            Arc::new(provider(path.to_str().unwrap(), None, false)),
        )?;
        let all_rows = ctx.table("gff").await?.collect().await?;
        ctx.register_table("mat", ctx.read_batches(all_rows)?.into_view())?;
        for query in queries {
            let on = |table: &str| format!("SELECT * FROM {table} WHERE {query}");
            let expected = count(&ctx, &on("mat")).await.ok();
            let found = count(&ctx, &on("gff")).await.ok();
            assert_eq!(found, expected, "{name}: {query}");
        }
        // The cases as reported: no error where the guard rejects the only row, the
        // error where the cast comes first, and the row a schema test keeps.
        let outcome = |index: usize| {
            let ctx = ctx.clone();
            async move {
                let query = format!("SELECT * FROM gff WHERE {}", queries[index]);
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
    let path = "tests/fixtures/non_utf8_chrom.gff3.gz";
    let ctx = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(4));
    ctx.register_table("gff", Arc::new(provider(path, None, false)))?;
    assert_eq!(count(&ctx, "SELECT start FROM gff").await?, 1);
    assert_eq!(
        count(&ctx, "SELECT start FROM gff WHERE start >= 50").await?,
        1
    );
    // The name is still not text: a query that returns it fails, as without an index.
    assert!(count(&ctx, "SELECT chrom FROM gff").await.is_err());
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
    let path = dir.path().join("exon.gff3");
    std::fs::write(&path, "chr1\tNA\texon\t1\t200\t.\t+\t.\tID=a\n")?;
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
        "gff",
        Arc::new(provider(path.to_str().unwrap(), None, false)),
    )?;
    let all_rows = ctx.table("gff").await?.collect().await?;
    ctx.register_table("mat", ctx.read_batches(all_rows)?.into_view())?;
    for table in ["mat", "gff"] {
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
    let fifo = dir.path().join("piped.gff3");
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
                std::fs::write(fifo, "chr1\tNA\texon\t1\t200\t.\t+\t.\tID=a\n").unwrap();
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
                "gff",
                Arc::new(provider(fifo.to_str().unwrap(), None, false)),
            )
            .unwrap();
            let other_task = async {
                tokio::time::sleep(Duration::from_millis(20)).await;
                start_writer.send(()).unwrap();
            };
            let (rows, ()) = tokio::join!(count(&ctx, "SELECT * FROM gff"), other_task);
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
    let fifo = dir.path().join("piped.gff3");
    assert!(
        std::process::Command::new("mkfifo")
            .arg(&fifo)
            .status()?
            .success()
    );
    let text = "chr1\tsrc\tgene\t100\t200\t.\t+\t.\tID=a\n";
    let writer = {
        let fifo = fifo.clone();
        std::thread::spawn(move || std::fs::write(fifo, text).unwrap())
    };
    let ctx = SessionContext::new();
    ctx.register_table(
        "gff",
        Arc::new(provider(fifo.to_str().unwrap(), None, false)),
    )?;
    let rows = tokio::time::timeout(
        std::time::Duration::from_secs(30),
        count(&ctx, "SELECT * FROM gff"),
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
    let path = dir.path().join("many.gff3");
    let mut text = String::new();
    for record in 0..records {
        text.push_str(&format!(
            "chr1\tsrc\tgene\t{}\t{}\t.\t+\t.\tID=a\n",
            record + 1,
            record + 10
        ));
    }
    std::fs::write(&path, text)?;
    let ctx = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(1));
    let table = provider(path.to_str().unwrap(), None, false);
    let counters = table.scan_counters();
    ctx.register_table("gff", Arc::new(table))?;
    let rows = ctx
        .sql("SELECT * FROM gff WHERE type LIKE '%missing'")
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

#[tokio::test]
async fn an_indexed_scan_of_many_small_regions_lets_other_tasks_run() -> Result<()> {
    use std::sync::atomic::{AtomicBool, Ordering};
    // Sixteen contigs of 8,192 records in one partition: no region is long enough to
    // yield on its own.
    let path = "tests/fixtures/many_contigs.gff3.gz";
    let ctx = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(1));
    ctx.register_table("gff", Arc::new(provider(path, None, false)))?;
    let rows = ctx
        .sql("SELECT * FROM gff WHERE type LIKE '%missing'")
        .await?;
    let (done, ran_before_the_end) = (AtomicBool::new(false), AtomicBool::new(false));
    let query = async {
        let batches = rows.collect().await;
        done.store(true, Ordering::SeqCst);
        batches
    };
    let observer =
        async { ran_before_the_end.store(!done.load(Ordering::SeqCst), Ordering::SeqCst) };
    let (batches, ()) = tokio::join!(query, observer);
    assert_eq!(
        batches?.iter().map(|batch| batch.num_rows()).sum::<usize>(),
        0
    );
    assert!(ran_before_the_end.load(Ordering::SeqCst));
    Ok(())
}
