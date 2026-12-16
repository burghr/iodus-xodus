use super::*;
use std::{
    sync::Mutex,
    sync::atomic::{AtomicUsize, Ordering},
    time::Duration,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

/// A local server for byte ranges, with the faults that a test needs.
pub(crate) struct Fake {
    pub url: String,
    pub requests: Arc<Mutex<Vec<(u64, u64)>>>,
    pub most: Arc<AtomicUsize>,
    task: tokio::task::JoinHandle<()>,
}
impl Drop for Fake {
    fn drop(&mut self) {
        self.task.abort();
    }
}
#[derive(Clone, Copy, Default)]
pub(crate) struct Faults {
    /// Each n-th request closes after half of its bytes.
    pub cut_every: usize,
    /// The request for this first byte gets status 404.
    pub refuse: Option<u64>,
    /// The first response is slow, so the later parts are complete before it.
    pub slow_first: bool,
    /// Ranges after the first byte report a different package size.
    pub other_size: bool,
}
pub(crate) async fn fake(body: Arc<Vec<u8>>, faults: Faults) -> Fake {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/package", listener.local_addr().unwrap());
    let requests = Arc::new(Mutex::new(vec![]));
    let (open, most) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
    let (log, peak) = (requests.clone(), most.clone());
    let task = tokio::spawn(async move {
        while let Ok((mut socket, _)) = listener.accept().await {
            let (body, log, open, peak) = (body.clone(), log.clone(), open.clone(), peak.clone());
            tokio::spawn(async move {
                let mut head = vec![];
                while !head.ends_with(b"\r\n\r\n") {
                    match socket.read_u8().await {
                        Ok(byte) => head.push(byte),
                        Err(_) => return,
                    }
                }
                let head = String::from_utf8(head).unwrap().to_lowercase();
                let size = body.len() as u64;
                let range = head.lines().find_map(|line| line.strip_prefix("range: bytes="));
                let (start, end) = match range {
                    Some(range) => {
                        let (start, end) = range.split_once('-').unwrap();
                        (start.parse().unwrap(), end.parse().unwrap_or(size - 1))
                    }
                    None => (0, size - 1),
                };
                let count = {
                    let mut log = log.lock().unwrap();
                    log.push((start, end));
                    log.len()
                };
                peak.fetch_max(open.fetch_add(1, Ordering::SeqCst) + 1, Ordering::SeqCst);
                if faults.slow_first && count == 1 {
                    tokio::time::sleep(Duration::from_millis(150)).await;
                } else {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
                let shown = if faults.other_size && start > 0 { size + 1 } else { size };
                let mut data = &body[start as usize..=end as usize];
                let status = match range {
                    _ if faults.refuse == Some(start) => "404 Test",
                    Some(_) => "206 Test",
                    None => "200 OK",
                };
                let reply = format!(
                    "HTTP/1.1 {status}\r\nContent-Length: {}\r\nContent-Range: bytes {start}-{end}/{shown}\r\nConnection: close\r\n\r\n",
                    data.len()
                );
                if faults.cut_every > 0 && count % faults.cut_every == 0 {
                    data = &data[..data.len() / 2];
                }
                socket.write_all(reply.as_bytes()).await.ok();
                socket.write_all(data).await.ok();
                socket.shutdown().await.ok();
                open.fetch_sub(1, Ordering::SeqCst);
            });
        }
    });
    Fake { url, requests, most, task }
}
pub(crate) fn body(length: usize) -> Arc<Vec<u8>> {
    let mut value = 1u32;
    Arc::new(
        (0..length)
            .map(|_| {
                value = value.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
                (value >> 24) as u8
            })
            .collect(),
    )
}
fn reader(fake: &Fake, start: u64, end: u64, limits: &Arc<Limits>) -> ParallelReader {
    let policy = Policy { backoff: Duration::from_millis(2), ..Policy::default() };
    let mut reader = ParallelReader::new(&reqwest::Client::new(), &fake.url, start, end, policy);
    reader.part_size = 10_000;
    reader.limits = limits.clone();
    reader
}
async fn collect(reader: &mut ParallelReader) -> Result<Vec<u8>, TransferError> {
    let mut bytes = vec![];
    while let Some(chunk) = reader.next().await? {
        bytes.extend_from_slice(&chunk);
    }
    Ok(bytes)
}

#[tokio::test]
async fn parallel_parts_arrive_in_order_and_respect_the_connection_limit() {
    let body = body(1_003_333);
    let fake = fake(body.clone(), Faults { slow_first: true, ..Default::default() }).await;
    let limits = Limits::new(5, 9);
    let bytes = collect(&mut reader(&fake, 777, 1_000_001, &limits)).await.unwrap();
    assert!(bytes == body[777..=1_000_001]);
    let most = fake.most.load(Ordering::SeqCst);
    assert!((2..=5).contains(&most), "{most} connections");
    let mut requests = fake.requests.lock().unwrap().clone();
    requests.sort();
    assert!(requests.windows(2).all(|pair| pair[0].1 + 1 == pair[1].0), "no byte is requested two times");
    assert_eq!(limits.buffers.available_permits(), 9);
}
#[tokio::test]
async fn a_lost_connection_repeats_only_the_missing_bytes() {
    let body = body(400_000);
    let fake = fake(body.clone(), Faults { cut_every: 3, ..Default::default() }).await;
    let bytes = collect(&mut reader(&fake, 0, 399_999, &Limits::new(4, 8))).await.unwrap();
    assert!(bytes == body[..]);
}
#[tokio::test]
async fn a_refused_part_fails_after_the_bytes_before_it() {
    let fake = fake(body(200_000), Faults { refuse: Some(50_000), ..Default::default() }).await;
    let limits = Limits::new(4, 8);
    let mut reader = reader(&fake, 0, 199_999, &limits);
    let mut received = 0;
    let error = loop {
        match reader.next().await {
            Ok(Some(bytes)) => received += bytes.len(),
            Ok(None) => panic!("the range cannot be complete"),
            Err(error) => break error,
        }
    };
    assert_eq!((error, received), (TransferError::new("transfer-http", 404), 50_000));
    assert_eq!(limits.buffers.available_permits(), 8);
}
#[tokio::test]
async fn parts_of_a_different_package_are_refused() {
    let fake = fake(body(200_000), Faults { other_size: true, ..Default::default() }).await;
    let error = collect(&mut reader(&fake, 0, 199_999, &Limits::new(4, 8))).await.unwrap_err();
    assert_eq!(error, TransferError::new("transfer-range", 206));
}
#[tokio::test]
async fn pause_and_cancelled_reads_keep_every_byte() {
    let body = body(300_000);
    let fake = fake(body.clone(), Faults::default()).await;
    let limits = Limits::new(4, 8);
    let mut reader = reader(&fake, 0, 299_999, &limits);
    let mut bytes = vec![];
    let mut turn = 0;
    loop {
        turn += 1;
        if turn % 7 == 0 {
            reader.disconnect();
            assert_eq!(limits.buffers.available_permits(), 8, "a pause releases the parts");
        }
        match tokio::time::timeout(Duration::from_millis(turn % 4 * 4), reader.next()).await {
            Ok(Ok(Some(chunk))) => bytes.extend_from_slice(&chunk),
            Ok(Ok(None)) => break,
            Ok(Err(error)) => panic!("{error}"),
            Err(_) => {}
        }
    }
    assert!(bytes == body[..]);
}
#[tokio::test]
async fn many_files_share_the_limits_without_a_deadlock() {
    let body = body(150_000);
    let fake = fake(body.clone(), Faults::default()).await;
    // Fewer buffers than files: each file must still get its turn.
    let limits = Limits::new(2, 3);
    let files = (0..8).map(|_| {
        let mut reader = reader(&fake, 0, 149_999, &limits);
        async move { collect(&mut reader).await.unwrap() }
    });
    let all = tokio::time::timeout(Duration::from_secs(20), futures_util::future::join_all(files)).await.unwrap();
    assert!(all.iter().all(|bytes| bytes == &body[..]));
    assert!(fake.most.load(Ordering::SeqCst) <= 2);
}
/// Reads a real package, writes nothing: XODUS_SPEED_URL=... cargo test -- --ignored
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs a package address"]
async fn measure_a_real_server() {
    let url = std::env::var("XODUS_SPEED_URL").unwrap();
    let mut reader = ParallelReader::new(&reqwest::Client::new(), &url, 5_000_000_000, 40_000_000_000, Policy::default());
    let start = std::time::Instant::now();
    let (mut second, mut bytes, mut total) = (1, 0, 0);
    while second <= 20 {
        let length = reader.next().await.unwrap().unwrap().len();
        bytes += length;
        total += length;
        if start.elapsed().as_secs() >= second {
            print!("{} ", bytes / 1_000_000);
            bytes = 0;
            second += 1;
        }
    }
    println!("MB in each second, mean {:.0} MB/s", total as f64 / start.elapsed().as_secs_f64() / 1e6);
}
