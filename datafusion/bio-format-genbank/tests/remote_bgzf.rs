use datafusion::arrow::array::AsArray;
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

fn fixture() -> (Vec<u8>, Vec<u8>) {
    let mut writer = bgzf::io::Writer::new(Vec::new());
    let mut index = 15_u64.to_le_bytes().to_vec();
    let mut logical = 0_u64;
    for i in 0..16 {
        if i != 0 {
            index.extend(writer.position().to_le_bytes());
            index.extend(logical.to_le_bytes());
        }
        let record = format!(
            "LOCUS R{i:02} 1 bp\nCOMMENT     {}\n//\n",
            "x".repeat(16 * 1024)
        );
        writer.write_all(record.as_bytes()).unwrap();
        writer.flush().unwrap();
        logical += record.len() as u64;
    }
    (writer.finish().unwrap(), index)
}

#[tokio::test]
async fn remote_bgzf_plans_with_a_gzi_or_streams_without_one() {
    let (data, index) = fixture();
    let mut stale_index = index.clone();
    stale_index[8..16].copy_from_slice(&0_u64.to_le_bytes());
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
                "/indexed.gb.bgz" | "/unindexed.gb.bgz" | "/stale.gb.bgz" => &data,
                "/indexed.gb.bgz.gzi" => &index,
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

    let ctx = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(2));
    for (file, partitions) in [("indexed", 2), ("unindexed", 1), ("stale", 1)] {
        reads.lock().unwrap().clear();
        let url = format!("http://{address}/{file}.gb.bgz");
        let provider = GenBankTableProvider::new(url, None, "records", None, true).unwrap();
        let plan = provider
            .scan(&ctx.state(), Some(&vec![0]), &[], None)
            .await
            .unwrap();
        assert_eq!(plan.output_partitioning().partition_count(), partitions);
        let planning = std::mem::take(&mut *reads.lock().unwrap());
        if partitions == 1 {
            assert_eq!(planning.len(), 1, "{planning:?}");
            assert_eq!(planning[0], 0..18);
        } else {
            assert!(
                planning.iter().map(Range::len).sum::<usize>() < size,
                "{planning:?}"
            );
        }

        let batches = datafusion::physical_plan::collect(plan, ctx.task_ctx())
            .await
            .unwrap();
        let mut names: Vec<_> = batches
            .iter()
            .flat_map(|batch| batch.column(0).as_string::<i32>().iter().flatten())
            .collect();
        names.sort_unstable();
        assert_eq!(
            names,
            (0..16).map(|i| format!("R{i:02}")).collect::<Vec<_>>()
        );
        if partitions == 1 {
            let execution = reads.lock().unwrap();
            assert_eq!(execution.len(), 1, "{execution:?}");
            assert_eq!(execution[0], 0..size);
        }
    }
    server.abort();
}
