//! A resumed download uses the recorded package prefix again, if it is correct.
use super::*;
use crate::parallel_http::tests::{Fake, Faults, body, fake};
use std::{path::PathBuf, sync::Arc};
use tokio::io::{AsyncReadExt, AsyncSeekExt};

const SIZE: usize = 12 * 1024 * 1024;
const PREFIX: usize = 9 * 1024 * 1024;

fn folder() -> PathBuf {
    let path = std::env::temp_dir().join(format!("xodus-reuse-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir(&path).unwrap();
    path
}
async fn open(server: &Fake, cache: &PathBuf) -> PrefixCacheFile<HttpRead<'static>> {
    let http = HttpRead::open(reqwest::Client::new(), &server.url, None::<fn(u64, u64)>).await.unwrap();
    let length = http.len();
    PrefixCacheFile::reuse(http, length, cache).await.unwrap()
}
async fn read(file: &mut PrefixCacheFile<HttpRead<'static>>, start: usize, length: usize) -> Vec<u8> {
    let mut bytes = vec![0; length];
    file.seek(SeekFrom::Start(start as u64)).await.unwrap();
    file.read_exact(&mut bytes).await.unwrap();
    bytes
}
/// Read the metadata of `package` and record it, as a first download does.
async fn record(package: &Arc<Vec<u8>>, cache: &PathBuf) {
    let server = fake(package.clone(), Faults::default()).await;
    let mut file = open(&server, cache).await;
    assert!(read(&mut file, 0, PREFIX).await == package[..PREFIX]);
    assert!(server.requests.lock().unwrap().len() > 1, "a long prefix uses several connections");
    file.save_prefix(cache).await.unwrap();
}

#[tokio::test]
async fn a_recorded_prefix_is_not_downloaded_again() {
    let (folder, package) = (folder(), body(SIZE));
    let cache = folder.join("tmp.msixvc");
    record(&package, &cache).await;
    let server = fake(package.clone(), Faults::default()).await;
    let mut file = open(&server, &cache).await;
    assert!(read(&mut file, 0, PREFIX).await == package[..PREFIX]);
    assert_eq!(*server.requests.lock().unwrap(), [(0, SIZE as u64 - 1)], "only the header check");
    // A read after the prefix continues from the server.
    assert!(read(&mut file, PREFIX - 10, SIZE - PREFIX + 10).await == package[PREFIX - 10..]);
    file.save_prefix(&cache).await.unwrap();
    assert!(std::fs::read(&cache).unwrap() == package[..]);
    assert_eq!(crate::prefix_record::verified(&cache, SIZE as u64), Some(SIZE as u64));
    std::fs::remove_dir_all(folder).unwrap();
}
#[tokio::test]
async fn a_changed_package_or_a_damaged_prefix_is_downloaded_again() {
    for case in ["changed package", "changed size", "damaged", "short", "bad record", "no record"] {
        let (folder, old) = (folder(), body(SIZE));
        let cache = folder.join("tmp.msixvc");
        record(&old, &cache).await;
        let mut package = old.to_vec();
        let json = crate::prefix_record::path(&cache);
        match case {
            "changed package" => {
                package[100] ^= 1;
                package[PREFIX - 5] ^= 1;
            }
            "changed size" => package.push(7),
            "damaged" => {
                let mut bytes = std::fs::read(&cache).unwrap();
                bytes[PREFIX / 2] ^= 1;
                std::fs::write(&cache, bytes).unwrap();
            }
            "short" => std::fs::File::options().write(true).open(&cache).unwrap().set_len(1000).unwrap(),
            "bad record" => std::fs::write(json, "{}").unwrap(),
            _ => std::fs::remove_file(json).unwrap(),
        }
        let package = Arc::new(package);
        let server = fake(package.clone(), Faults::default()).await;
        let mut file = open(&server, &cache).await;
        assert!(read(&mut file, 0, PREFIX).await == package[..PREFIX], "{case}");
        assert!(server.requests.lock().unwrap().len() > 1, "{case}: downloaded again");
        std::fs::remove_dir_all(folder).unwrap();
    }
}
