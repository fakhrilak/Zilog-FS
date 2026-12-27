use std::io::Write;
use std::net::{TcpListener, TcpStream};
use std::path::PathBuf;
use std::time::Duration;
use tempfile::TempDir;
use zilog_fs::s3::serve_s3;
use zilog_fs::ZilogFs;

fn init_s3_cluster(batch_size_mb: usize) -> (TempDir, PathBuf, PathBuf, u16) {
    let tmp = TempDir::new().unwrap();
    let cfg_path = tmp.path().join("zilog-fs.toml");
    let stage_root = tmp.path().join("s3_tmp");
    std::fs::create_dir_all(&stage_root).unwrap();
    let d1 = tmp.path().join("disk1");
    let d2 = tmp.path().join("disk2");
    let d3 = tmp.path().join("disk3");
    let _zfs = ZilogFs::init(
        &cfg_path,
        2,
        1,
        vec![("d1".into(), d1), ("d2".into(), d2), ("d3".into(), d3)],
    )
    .unwrap();
    let cfg_txt = std::fs::read_to_string(&cfg_path).unwrap();
    let mut lines: Vec<String> = cfg_txt
        .lines()
        .filter(|l| !l.trim_start().starts_with("batch_size_mb"))
        .map(|l| l.to_string())
        .collect();
    lines.insert(0, format!("batch_size_mb = {batch_size_mb}"));
    lines.insert(1, format!("tmp_dir = \"{}\"", stage_root.display()));
    std::fs::write(&cfg_path, lines.join("\n") + "\n").unwrap();

    // Pick a free ephemeral port and start S3 server in a background thread.
    let probe = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = probe.local_addr().unwrap().port();
    drop(probe);

    let cfg_cl = cfg_path.clone();
    let addr = format!("127.0.0.1:{port}");
    std::thread::spawn(move || {
        let _ = serve_s3(&addr, &cfg_cl, 0);
    });

    // Wait until S3 server accepts TCP connections.
    for _ in 0..50 {
        if TcpStream::connect(("127.0.0.1", port)).is_ok() {
            break;
        }
        std::thread::sleep(Duration::from_millis(50));
    }

    (tmp, cfg_path, stage_root, port)
}

#[test]
fn s3_single_put_streams_multi_chunk_with_zero_tmp_files() {
    let (_tmp, cfg_path, stage_root, port) = init_s3_cluster(1); // 1 MiB chunks
    let total_size = 2 * 1024 * 1024 + 512 * 1024; // 2.5 MiB -> 2 full chunks + 0.5 MiB tail
    let payload: Vec<u8> = (0..total_size)
        .map(|i: usize| ((i.wrapping_mul(29) ^ (i >> 7)) & 0xFF) as u8)
        .collect();

    let url = format!("http://127.0.0.1:{port}/testbucket/streamed_single.bin");
    let resp = ureq::put(&url).send_bytes(&payload).unwrap();
    assert_eq!(resp.status(), 200);
    assert!(resp.header("ETag").is_some());

    // Single PUT must NOT create any files in tmp_dir.
    let tmp_entries = std::fs::read_dir(&stage_root).unwrap().count();
    assert_eq!(tmp_entries, 0, "single PUT should not stage to tmp_dir");

    // Verify full byte-for-byte integrity via ZilogFs and HTTP GET.
    let zfs = ZilogFs::open_readonly(&cfg_path).unwrap();
    let stored = zfs.get("testbucket/streamed_single.bin").unwrap();
    assert_eq!(stored, payload);

    let mut downloaded = Vec::new();
    ureq::get(&url)
        .call()
        .unwrap()
        .into_reader()
        .read_to_end(&mut downloaded)
        .unwrap();
    assert_eq!(downloaded, payload);
}

#[test]
fn s3_multipart_complete_streams_without_assembled_bin_and_cleans_up() {
    let (_tmp, cfg_path, stage_root, port) = init_s3_cluster(1); // 1 MiB chunks
    let base_url = format!("http://127.0.0.1:{port}/testbucket/mpu_stream.bin");

    // 1. Initiate multipart upload.
    let init_xml = ureq::post(&format!("{base_url}?uploads"))
        .call()
        .unwrap()
        .into_string()
        .unwrap();
    let start = init_xml.find("<UploadId>").unwrap() + "<UploadId>".len();
    let end = init_xml.find("</UploadId>").unwrap();
    let upload_id = &init_xml[start..end];

    // Confirm staging dir lives under configured `tmp_dir/zilog_s3_mpu/<upload_id>`.
    let upload_dir = stage_root.join("zilog_s3_mpu").join(upload_id);
    assert!(upload_dir.is_dir(), "MPU must use configured tmp_dir");

    // 2. Upload 3 parts out of order (part 2, part 1, part 3).
    let part1 = vec![0x11u8; 1024 * 1024];
    let part2 = vec![0x22u8; 1024 * 1024];
    let part3 = vec![0x33u8; 512 * 1024];

    for (num, data) in [(2, &part2), (1, &part1), (3, &part3)] {
        let resp = ureq::put(&format!("{base_url}?partNumber={num}&uploadId={upload_id}"))
            .send_bytes(data)
            .unwrap();
        assert_eq!(resp.status(), 200);
    }

    // 3. Complete multipart upload -> streams parts directly via SharedStreamWriter.
    let complete_resp = ureq::post(&format!("{base_url}?uploadId={upload_id}"))
        .send_string("<CompleteMultipartUpload></CompleteMultipartUpload>")
        .unwrap();
    assert_eq!(complete_resp.status(), 200);

    // Stage directory for this upload must be completely removed.
    assert!(
        !upload_dir.exists(),
        "MPU upload dir must be removed after completion"
    );

    let mut expected = Vec::with_capacity(part1.len() + part2.len() + part3.len());
    expected.extend_from_slice(&part1);
    expected.extend_from_slice(&part2);
    expected.extend_from_slice(&part3);

    let zfs = ZilogFs::open_readonly(&cfg_path).unwrap();
    let stored = zfs.get("testbucket/mpu_stream.bin").unwrap();
    assert_eq!(stored, expected);
}

#[test]
fn s3_single_put_incomplete_body_rolls_back_cleanly() {
    let (_tmp, cfg_path, _stage_root, port) = init_s3_cluster(1); // 1 MiB chunks

    // Send HTTP PUT claiming Content-Length: 2 MiB, then close socket after 1.2 MiB
    // so chunk 0 (1 MiB) was already streamed to disks before the client dropped.
    let mut sock = TcpStream::connect(("127.0.0.1", port)).unwrap();
    let header = "PUT /testbucket/aborted_put.bin HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Length: 2097152\r\nConnection: close\r\n\r\n";
    sock.write_all(header.as_bytes()).unwrap();
    let partial = vec![0xABu8; 1200 * 1024];
    sock.write_all(&partial).unwrap();
    sock.shutdown(std::net::Shutdown::Write).unwrap();
    drop(sock);

    // Give server a moment to detect EOF and roll back.
    std::thread::sleep(Duration::from_millis(300));

    let zfs = ZilogFs::open_readonly(&cfg_path).unwrap();
    assert!(
        zfs.get("testbucket/aborted_put.bin").is_err(),
        "aborted PUT must not commit a partial object"
    );
    assert_eq!(zfs.status().total_files, 0);
}
