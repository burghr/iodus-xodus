//! The record of a complete package prefix on the disk: its length and checksum.
//! A prefix without a correct record is downloaded again.
use sha2::{Digest, Sha256};
use std::{
    fs::{self, File, OpenOptions},
    io::{self, Read, Write},
    os::unix::fs::OpenOptionsExt,
    path::{Path, PathBuf},
};

pub fn path(cache: &Path) -> PathBuf {
    cache.with_extension("json")
}

fn digest(file: &File, length: u64) -> io::Result<String> {
    let mut hash = Sha256::new();
    let mut input = file.take(length);
    let mut buffer = vec![0u8; 1024 * 1024];
    let mut read = 0u64;
    loop {
        match input.read(&mut buffer) {
            Ok(0) => break,
            Ok(count) => {
                hash.update(&buffer[..count]);
                read += count as u64;
            }
            Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
            Err(error) => return Err(error),
        }
    }
    if read != length {
        return Err(io::ErrorKind::UnexpectedEof.into());
    }
    Ok(hash.finalize().iter().map(|byte| format!("{byte:02x}")).collect())
}

/// Sync the prefix, then publish its record.
pub(crate) fn save(cache: &Path, length: u64, package: u64) -> io::Result<()> {
    let file = File::open(cache)?;
    file.sync_all()?;
    let record = format!(
        "{{\"schema\":1,\"length\":{length},\"package\":{package},\"sha256\":\"{}\"}}\n",
        digest(&file, length)?
    );
    let target = path(cache);
    let temporary = target.with_extension("json.new");
    remove_file(&temporary)?;
    let mut output = OpenOptions::new().write(true).create_new(true).mode(0o600).open(&temporary)?;
    output.write_all(record.as_bytes())?;
    output.sync_all()?;
    fs::rename(temporary, target)
}

/// The length of the prefix, if the record and the checksum are correct.
pub(crate) fn verified(cache: &Path, package: u64) -> Option<u64> {
    let mut text = String::new();
    File::open(path(cache)).ok()?.take(1024).read_to_string(&mut text).ok()?;
    let body = text.strip_prefix("{\"schema\":1,\"length\":")?;
    let (length, body) = body.split_once(",\"package\":")?;
    let (size, body) = body.split_once(",\"sha256\":\"")?;
    let sha256 = body.strip_suffix("\"}\n")?;
    let length = length.parse::<u64>().ok()?;
    if size.parse::<u64>().ok()? != package || length == 0 || length > package {
        return None;
    }
    if !fs::symlink_metadata(cache).ok()?.is_file() {
        return None;
    }
    (digest(&File::open(cache).ok()?, length).ok()? == sha256).then_some(length)
}

fn remove_file(path: &Path) -> io::Result<()> {
    match fs::remove_file(path) {
        Err(error) if error.kind() != io::ErrorKind::NotFound => Err(error),
        _ => Ok(()),
    }
}

pub fn remove(cache: &Path) -> io::Result<()> {
    remove_file(&path(cache))
}
