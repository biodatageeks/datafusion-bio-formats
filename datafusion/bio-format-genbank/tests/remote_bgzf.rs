use datafusion::arrow::{array::AsArray, record_batch::RecordBatch};
use datafusion::{catalog::TableProvider, physical_plan::ExecutionPlanProperties, prelude::*};
use datafusion_bio_format_genbank::GenBankTableProvider;
use noodles_bgzf as bgzf;
use std::{
    io::Write,
    ops::Range,
    sync::{Arc, Mutex},
};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;

fn fixture(padding: usize, first_extra: usize) -> (Vec<u8>, Vec<u8>) {
    let mut writer = bgzf::io::Writer::new(Vec::new());
    let mut index = 15_u64.to_le_bytes().to_vec();
    let mut logical = 0_u64;
    for i in 0..16 {
        if i != 0 {
            index.extend(writer.position().to_le_bytes());
            index.extend(logical.to_le_bytes());
        }
        let record = format!(
            "LOCUS R{i:02} 1 bp\nCOMMENT     {}\n//\nLOCUS S{i:02} 1 bp\n//\n",
            "x".repeat(padding + if i == 0 { first_extra } else { 0 })
        );
        writer.write_all(record.as_bytes()).unwrap();
        writer.flush().unwrap();
        logical += record.len() as u64;
    }
    (writer.finish().unwrap(), index)
}

fn bad_probe_index(index: &[u8]) -> Vec<u8> {
    // The last entry still validates, but the probe starts inside an intermediate block.
    let mut bad = index.to_vec();
    for entry in bad[8..].chunks_exact_mut(16).take(14).skip(6) {
        let physical = u64::from_le_bytes(entry[..8].try_into().unwrap());
        entry[..8].copy_from_slice(&(physical + 1).to_le_bytes());
    }
    bad
}

fn corrupt_probe_block(data: &[u8], index: &[u8]) -> Vec<u8> {
    let block = u64::from_le_bytes(index[8 + 6 * 16..16 + 6 * 16].try_into().unwrap());
    let mut corrupt = data.to_vec();
    corrupt[block as usize] = 0;
    corrupt
}

fn assert_record_names(batches: &[RecordBatch], case: &str) {
    let mut names: Vec<_> = batches
        .iter()
        .flat_map(|batch| batch.column(0).as_string::<i32>().iter().flatten())
        .collect();
    names.sort_unstable();
    let expected: Vec<_> = ["R", "S"]
        .into_iter()
        .flat_map(|prefix| (0..16).map(move |i| format!("{prefix}{i:02}")))
        .collect();
    assert_eq!(names, expected, "{case}");
}

#[tokio::test]
async fn local_bgzf_reads_all_records_with_an_unusable_gzi() {
    let dir = tempfile::tempdir().unwrap();
    let (data, index) = fixture(16_001, 0);
    let corrupt = corrupt_probe_block(&data, &index);
    let mut invalid = index.clone();
    invalid[8..16].copy_from_slice(&0_u64.to_le_bytes());
    for (case, targets, partitions, gzi) in [
        ("serial", 1, 1, None),
        ("no sidecar", 2, 2, None),
        ("fresh", 2, 2, Some(index.clone())),
        ("invalid offset", 2, 1, Some(invalid)),
        ("stale probe", 4, 1, Some(bad_probe_index(&index))),
        ("truncated", 2, 1, Some(index[..index.len() - 1].to_vec())),
        ("invalid count", 2, 1, Some(u64::MAX.to_le_bytes().to_vec())),
        ("corrupt data", 2, 1, Some(index.clone())),
    ] {
        let path = dir.path().join(format!("{case}.gb.bgz"));
        std::fs::write(
            &path,
            if case == "corrupt data" {
                &corrupt
            } else {
                &data
            },
        )
        .unwrap();
        if let Some(bytes) = gzi {
            std::fs::write(path.with_extension("bgz.gzi"), bytes).unwrap();
        }
        let ctx =
            SessionContext::new_with_config(SessionConfig::new().with_target_partitions(targets));
        let provider =
            GenBankTableProvider::new(path.display().to_string(), None, "records", None, true)
                .unwrap();
        let plan = provider
            .scan(&ctx.state(), Some(&vec![0]), &[], None)
            .await
            .unwrap_or_else(|err| panic!("{case}: {err}"));
        assert_eq!(
            plan.output_partitioning().partition_count(),
            partitions,
            "{case}"
        );
        let result = datafusion::physical_plan::collect(plan, ctx.task_ctx()).await;
        if case == "corrupt data" {
            assert!(result.unwrap_err().to_string().contains("BGZF"));
            continue;
        }
        assert_record_names(&result.unwrap(), case);
    }
}

#[tokio::test]
async fn remote_bgzf_plans_with_a_gzi_or_streams_without_one() {
    // The first block grows by one short record's length, while its compressed size
    // stays the same. Every entry in the old index still points to a real block.
    let extra = "LOCUS S00 1 bp\n//\n".len();
    let padding = 16_001;
    let (previous, old_logical_index) = fixture(padding, 0);
    let (data, index) = fixture(padding, extra);
    assert_eq!(data.len(), previous.len());
    assert_ne!(index, old_logical_index);
    for (new, old) in index[8..]
        .chunks_exact(16)
        .zip(old_logical_index[8..].chunks_exact(16))
    {
        assert_eq!(&new[..8], &old[..8]);
    }
    let bad_probe_index = bad_probe_index(&index);
    let mut stale_index = index.clone();
    stale_index[8..16].copy_from_slice(&0_u64.to_le_bytes());
    let corrupt_data = corrupt_probe_block(&data, &index);
    let size = data.len();
    let reads = Arc::new(Mutex::new(Vec::<Range<usize>>::new()));
    let requests = reads.clone();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        loop {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut lines = BufReader::new(&mut socket).lines();
            let request = lines.next_line().await.unwrap().unwrap();
            let mut fields = request.split_whitespace();
            let get = fields.next() == Some("GET");
            let path = fields.next().unwrap();
            let mut range = None;
            while let Some(line) = lines.next_line().await.unwrap() {
                if line.is_empty() {
                    break;
                }
                if let Some(value) = line.to_ascii_lowercase().strip_prefix("range: bytes=") {
                    let (start, end) = value.split_once('-').unwrap();
                    range = Some((start.parse::<usize>().unwrap(), end.parse::<usize>().ok()));
                }
            }
            let body = match path {
                "/indexed.gb.bgz"
                | "/unindexed.gb.bgz"
                | "/stale.gb.bgz"
                | "/old-logical.gb.bgz"
                | "/bad-probe.gb.bgz" => &data,
                "/old-logical.gb.bgz.gzi" => &old_logical_index,
                "/bad-probe.gb.bgz.gzi" => &bad_probe_index,
                "/corrupt.gb.bgz" => &corrupt_data,
                "/indexed.gb.bgz.gzi" | "/corrupt.gb.bgz.gzi" => &index,
                "/stale.gb.bgz.gzi" => &stale_index,
                _ => {
                    socket.write_all(b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").await.unwrap();
                    continue;
                }
            };
            let mut headers = String::new();
            let bytes = match range {
                Some((start, end)) => {
                    let end = end.unwrap_or(body.len() - 1);
                    headers.push_str(&format!(
                        "HTTP/1.1 206 Partial Content\r\nContent-Range: bytes {start}-{end}/{}\r\n",
                        body.len()
                    ));
                    start..end + 1
                }
                None => {
                    headers.push_str("HTTP/1.1 200 OK\r\n");
                    0..body.len()
                }
            };
            headers.push_str(&format!(
                "Content-Length: {}\r\nConnection: close\r\n\r\n",
                bytes.len()
            ));
            if get && path.ends_with(".bgz") {
                requests.lock().unwrap().push(bytes.clone());
            }
            socket.write_all(headers.as_bytes()).await.unwrap();
            if get {
                socket.write_all(&body[bytes]).await.unwrap();
            }
        }
    });

    for (file, targets, partitions) in [
        ("indexed", 2, 2),
        ("unindexed", 2, 1),
        ("stale", 2, 1),
        ("old-logical", 2, 2),
        ("bad-probe", 2, 1),
        ("bad-probe", 4, 1),
        ("corrupt", 2, 1),
    ] {
        let ctx =
            SessionContext::new_with_config(SessionConfig::new().with_target_partitions(targets));
        reads.lock().unwrap().clear();
        let url = format!("http://{address}/{file}.gb.bgz");
        let provider = GenBankTableProvider::new(url, None, "records", None, true).unwrap();
        let plan = provider
            .scan(&ctx.state(), Some(&vec![0]), &[], None)
            .await
            .unwrap();
        assert_eq!(
            plan.output_partitioning().partition_count(),
            partitions,
            "{file}, {targets} targets"
        );
        let planning = std::mem::take(&mut *reads.lock().unwrap());
        if matches!(file, "unindexed" | "stale") {
            assert_eq!(planning.len(), 1, "{planning:?}");
            assert_eq!(planning[0], 0..18);
        } else if targets == 2 {
            assert!(
                planning.iter().map(Range::len).sum::<usize>() < size,
                "{planning:?}"
            );
        }

        let result = datafusion::physical_plan::collect(plan, ctx.task_ctx()).await;
        if file == "corrupt" {
            assert!(result.unwrap_err().to_string().contains("BGZF"));
            continue;
        }
        assert_record_names(&result.unwrap(), file);
        if partitions == 1 {
            let execution = reads.lock().unwrap();
            assert_eq!(execution.len(), 1, "{execution:?}");
            assert_eq!(execution[0], 0..size);
        }
    }
    server.abort();
}
