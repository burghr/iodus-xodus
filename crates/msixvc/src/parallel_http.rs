//! One byte range over several connections, delivered in order.
//!
//! The server limits the speed of one connection, so a large range is split into
//! parts. The caller still receives the bytes from start to end, so that its
//! checkpoints stay a single offset for each file.
use crate::streaming_http::{Policy, RangeReader, TransferError};
use bytes::Bytes;
use std::{
    collections::VecDeque,
    sync::{Arc, LazyLock, OnceLock},
};
use tokio::{
    sync::{OwnedSemaphorePermit, Semaphore, mpsc},
    task::AbortHandle,
};

/// Larger parts gave less speed: the parts after a slow one wait for it.
pub(crate) const PART: u64 = 2 * 1024 * 1024;
/// More connections gave no extra speed on a line of 1 Gbit/s.
const CONNECTIONS: usize = 16;
/// Parts in memory, for all files together (128 MiB). More than CONNECTIONS, so
/// that one slow part does not stop the others.
const BUFFERED: usize = 64;

/// The limits of all readers that share it.
pub(crate) struct Limits {
    connections: Arc<Semaphore>,
    buffers: Arc<Semaphore>,
}
impl Limits {
    fn new(connections: usize, buffers: usize) -> Arc<Self> {
        Arc::new(Self {
            connections: Arc::new(Semaphore::new(connections)),
            buffers: Arc::new(Semaphore::new(buffers)),
        })
    }
}
static SHARED: LazyLock<Arc<Limits>> = LazyLock::new(|| Limits::new(CONNECTIONS, BUFFERED));

struct Part {
    chunks: mpsc::UnboundedReceiver<Result<Bytes, TransferError>>,
    left: u64,
    task: AbortHandle,
    // Until the caller has all bytes: this bounds the memory.
    _buffer: OwnedSemaphorePermit,
}
impl Drop for Part {
    fn drop(&mut self) {
        self.task.abort();
    }
}

pub(crate) struct ParallelReader {
    client: reqwest::Client,
    url: String,
    /// The next byte for the caller.
    position: u64,
    /// The first byte that no part covers yet.
    next_part: u64,
    end: u64,
    parts: VecDeque<Part>,
    part_size: u64,
    window: usize,
    max_window: usize,
    policy: Policy,
    limits: Arc<Limits>,
    total: Arc<OnceLock<u64>>,
}
impl ParallelReader {
    pub fn new(client: &reqwest::Client, url: &str, start: u64, end: u64, policy: Policy) -> Self {
        Self {
            client: client.clone(),
            url: url.to_owned(),
            position: start,
            next_part: start,
            end,
            parts: VecDeque::new(),
            part_size: PART,
            window: 1,
            max_window: BUFFERED,
            policy,
            limits: SHARED.clone(),
            total: Arc::default(),
        }
    }
    /// For a reader that can stop before the end: fewer bytes are then lost.
    pub fn with_max_window(mut self, parts: usize) -> Self {
        self.max_window = parts.max(1);
        self
    }
    /// Close all connections. The next read continues at the last delivered byte.
    pub fn disconnect(&mut self) {
        self.parts.clear();
        self.next_part = self.position;
        self.window = 1;
    }
    /// A slow limit uses few parts: a stop loses the parts that are not complete.
    fn allowed(&self) -> usize {
        match crate::bandwidth::limit() {
            0 => self.window,
            limit => self.window.min((limit / PART).max(1) as usize),
        }
    }
    fn start_part(&mut self, buffer: OwnedSemaphorePermit) {
        let start = self.next_part;
        let last = start.saturating_add(self.part_size - 1).min(self.end);
        self.next_part = last + 1;
        let (sender, chunks) = mpsc::unbounded_channel();
        let mut reader = RangeReader::new(&self.client, &self.url, start, last, self.policy);
        let connections = self.limits.connections.clone();
        let total = self.total.clone();
        let task = tokio::spawn(async move {
            let Ok(_connection) = connections.acquire_owned().await else { return };
            loop {
                let result = match reader.next().await {
                    Ok(None) => return,
                    Ok(Some(bytes)) => match reader.total() {
                        // All parts must come from the same package.
                        Some(size) if *total.get_or_init(|| size) != size => {
                            Err(TransferError::new("transfer-range", 206))
                        }
                        _ => Ok(bytes),
                    },
                    Err(error) => Err(error),
                };
                let failed = result.is_err();
                if sender.send(result).is_err() || failed {
                    return;
                }
            }
        })
        .abort_handle();
        self.parts.push_back(Part {
            chunks,
            left: last - start + 1,
            task,
            _buffer: buffer,
        });
    }
    /// The next bytes in order. Cancellation does not lose bytes.
    pub async fn next(&mut self) -> Result<Option<Bytes>, TransferError> {
        loop {
            if self.position > self.end {
                return Ok(None);
            }
            if self.parts.is_empty() {
                // The first part waits for its turn, so each file makes progress.
                let Ok(buffer) = self.limits.buffers.clone().acquire_owned().await else {
                    return Err(TransferError::new("transfer-request", 0));
                };
                self.start_part(buffer);
            }
            while self.parts.len() < self.allowed() && self.next_part <= self.end {
                let Ok(buffer) = self.limits.buffers.clone().try_acquire_owned() else { break };
                self.start_part(buffer);
            }
            let head = self.parts.front_mut().expect("a part was started");
            match head.chunks.recv().await {
                Some(Ok(bytes)) => {
                    head.left -= bytes.len() as u64;
                    self.position += bytes.len() as u64;
                    if head.left == 0 {
                        self.parts.pop_front();
                        self.window = (self.window * 2).min(self.max_window);
                    }
                    return Ok(Some(bytes));
                }
                Some(Err(error)) => {
                    self.disconnect();
                    return Err(error);
                }
                None => {
                    self.disconnect();
                    return Err(TransferError::new("transfer-eof", 0));
                }
            }
        }
    }
}

#[cfg(test)]
#[path = "parallel_http_tests.rs"]
pub(crate) mod tests;
