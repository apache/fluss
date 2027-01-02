// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use crate::client::credentials::SecurityTokenManager;
use crate::config::Config;
use crate::error::{Error, Result};
use crate::io::{FileIO, FileIOBuilder, Storage};
use crate::metadata::TableBucket;
use crate::metrics::ScannerMetrics;
use crate::proto::{PbRemoteLogFetchInfo, PbRemoteLogSegment};
use futures::TryStreamExt;
use parking_lot::Mutex;
use std::{
    borrow::Cow,
    cmp::{Ordering, Reverse},
    collections::{BinaryHeap, HashMap},
    future::Future,
    io, mem,
    path::{Path, PathBuf},
    pin::Pin,
    sync::Arc,
    time::Duration,
};

#[cfg(test)]
use std::{
    env,
    time::{SystemTime, UNIX_EPOCH},
};
use tokio::io::AsyncWriteExt;
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore, mpsc, oneshot};
use tokio::task::{AbortHandle, JoinSet};
use uuid::Uuid;

/// Default maximum number of remote log segments to prefetch
/// Matches Java's CLIENT_SCANNER_REMOTE_LOG_PREFETCH_NUM (default: 4)
pub const DEFAULT_SCANNER_REMOTE_LOG_PREFETCH_NUM: usize = 4;

/// Default maximum concurrent remote log downloads
/// Matches Java's REMOTE_FILE_DOWNLOAD_THREAD_NUM (default: 3)
pub const DEFAULT_REMOTE_FILE_DOWNLOAD_THREAD_NUM: usize = 3;

/// Initial retry backoff delay (milliseconds)
/// Prevents hot-spin retry loops on persistent failures
const RETRY_BACKOFF_BASE_MS: u64 = 100;

/// Maximum retry backoff delay (milliseconds)
/// Caps exponential backoff to avoid excessive delays
const RETRY_BACKOFF_MAX_MS: u64 = 5_000;

/// Maximum number of retries before giving up
/// After this many retries, the download will fail permanently
const MAX_RETRY_COUNT: u32 = 10;

/// Normalize OSS-compatible remote log schemes to schemes supported by the storage layer.
///
/// Some Fluss deployments expose OSS-backed remote log locations with the `ossj` scheme. These
/// locations can be accessed through the existing OSS backend after normalizing the scheme alias.
/// This is remote-log compatibility handling, not a general Jindo filesystem implementation.
fn normalize_remote_log_storage_url(url: &str) -> Cow<'_, str> {
    match url.strip_prefix("ossj://") {
        Some(path) => Cow::Owned(format!("oss://{path}")),
        None => Cow::Borrowed(url),
    }
}

fn build_remote_file_io_builder(
    remote_log_tablet_dir: &str,
    remote_fs_props: &HashMap<String, String>,
) -> Result<FileIOBuilder> {
    let normalized_remote_log_tablet_dir = normalize_remote_log_storage_url(remote_log_tablet_dir);

    // Handle both URL (e.g., "s3://bucket/path") and local file paths.
    // If the path doesn't contain "://", treat it as a local file path.
    let remote_log_tablet_dir_url = if normalized_remote_log_tablet_dir.contains("://")
        || normalized_remote_log_tablet_dir.starts_with("file:/")
    {
        normalized_remote_log_tablet_dir
    } else {
        Cow::Owned(format!("file://{normalized_remote_log_tablet_dir}"))
    };

    let file_io_builder = FileIO::from_url(&remote_log_tablet_dir_url)?;

    // Inject credentials for remote object storage.
    if remote_log_tablet_dir_url.starts_with("s3://")
        || remote_log_tablet_dir_url.starts_with("s3a://")
        || remote_log_tablet_dir_url.starts_with("oss://")
    {
        Ok(file_io_builder.with_props(
            remote_fs_props
                .iter()
                .map(|(k, v)| (k.as_str(), v.as_str())),
        ))
    } else {
        Ok(file_io_builder)
    }
}

/// Calculate exponential backoff delay with jitter for retries
fn calculate_backoff_delay(retry_count: u32) -> tokio::time::Duration {
    use rand::Rng;

    // Exponential backoff: base * 2^retry_count
    let exponential_ms = RETRY_BACKOFF_BASE_MS.saturating_mul(1 << retry_count.min(10)); // Cap exponent to prevent overflow

    // Cap at maximum
    let capped_ms = exponential_ms.min(RETRY_BACKOFF_MAX_MS);

    // Add jitter (±25% randomness) to avoid thundering herd
    let mut rng = rand::rng();
    let jitter = rng.random_range(0.75..=1.25);
    let final_ms = ((capped_ms as f64) * jitter) as u64;

    tokio::time::Duration::from_millis(final_ms)
}

/// Result of a fetch operation containing file path and size
#[derive(Debug)]
pub struct FetchResult {
    pub file_path: PathBuf,
    pub file_size: usize,
}

/// Trait for fetching remote log segments (allows dependency injection for testing)
pub(crate) trait RemoteLogFetcher: Send + Sync {
    fn fetch(
        &self,
        request: &RemoteLogDownloadRequest,
    ) -> Pin<Box<dyn Future<Output = std::result::Result<FetchResult, FetchError>> + Send>>;
}

pub(crate) enum FetchError {
    Credentials(Error),
    Download(Error),
}

impl From<Error> for FetchError {
    fn from(error: Error) -> Self {
        Self::Download(error)
    }
}

/// Represents a remote log segment that needs to be downloaded
#[derive(Debug, Clone)]
pub struct RemoteLogSegment {
    pub segment_id: String,
    pub start_offset: i64,
    #[allow(dead_code)]
    pub end_offset: i64,
    #[allow(dead_code)]
    pub size_in_bytes: i32,
    pub table_bucket: TableBucket,
    pub max_timestamp: i64,
}

impl RemoteLogSegment {
    pub fn from_proto(segment: &PbRemoteLogSegment, table_bucket: TableBucket) -> Self {
        Self {
            segment_id: segment.remote_log_segment_id.clone(),
            start_offset: segment.remote_log_start_offset,
            end_offset: segment.remote_log_end_offset,
            size_in_bytes: segment.segment_size_in_bytes,
            table_bucket,
            // Match Java's behavior: use -1 for missing timestamp
            // (Java: CommonRpcMessageUtils.java:171-174)
            max_timestamp: segment.max_timestamp.unwrap_or(-1),
        }
    }

    /// Get the local file name for this remote log segment
    pub fn local_file_name(&self) -> String {
        // Format: ${remote_segment_id}_${offset_prefix}.log
        let offset_prefix = format!("{:020}", self.start_offset);
        format!("{}_{}.log", self.segment_id, offset_prefix)
    }
}

/// Represents remote log fetch information
#[derive(Debug, Clone)]
pub struct RemoteLogFetchInfo {
    pub remote_log_tablet_dir: String,
    #[allow(dead_code)]
    pub partition_name: Option<String>,
    pub remote_log_segments: Vec<RemoteLogSegment>,
    pub first_start_pos: i32,
}

impl RemoteLogFetchInfo {
    pub fn from_proto(info: &PbRemoteLogFetchInfo, table_bucket: TableBucket) -> Self {
        let segments = info
            .remote_log_segments
            .iter()
            .map(|s| RemoteLogSegment::from_proto(s, table_bucket.clone()))
            .collect();

        Self {
            remote_log_tablet_dir: info.remote_log_tablet_dir.clone(),
            partition_name: info.partition_name.clone(),
            remote_log_segments: segments,
            first_start_pos: info.first_start_pos.unwrap_or(0),
        }
    }
}

/// RAII guard for prefetch permit that notifies coordinator on drop
///
/// NOTE: File deletion is now handled by FileSource::drop(), not here.
/// This ensures the file is closed before deletion
#[derive(Debug)]
pub struct PrefetchPermit {
    permit: Option<OwnedSemaphorePermit>,
    recycle_notify: Arc<Notify>,
}

impl PrefetchPermit {
    fn new(permit: OwnedSemaphorePermit, recycle_notify: Arc<Notify>) -> Self {
        Self {
            permit: Some(permit),
            recycle_notify,
        }
    }
}

impl Drop for PrefetchPermit {
    fn drop(&mut self) {
        // Release capacity (critical: permit must be dropped before notify)
        let _ = self.permit.take(); // drops permit here

        // Then wake coordinator so it can acquire the now-available permit
        self.recycle_notify.notify_one();
    }
}

/// Downloaded remote log file with prefetch permit
/// File remains on disk for memory efficiency; file deletion is handled by FileCleanupGuard in FileSource
#[derive(Debug)]
pub struct RemoteLogFile {
    /// Path to the downloaded file on local disk
    pub file_path: PathBuf,
    /// Size of the file in bytes
    /// Currently unused but kept for potential future use (logging, metrics, etc.)
    #[allow(dead_code)]
    pub file_size: usize,
    /// RAII permit that releases prefetch semaphore slot and notifies coordinator when dropped
    pub permit: PrefetchPermit,
}

/// Represents a request to download a remote log segment with priority ordering
#[derive(Debug)]
pub struct RemoteLogDownloadRequest {
    segment: RemoteLogSegment,
    remote_log_tablet_dir: String,
    result_sender: oneshot::Sender<Result<RemoteLogFile>>,
}

impl RemoteLogDownloadRequest {
    /// Get the segment (used by test fetcher implementations)
    #[cfg(test)]
    pub fn segment(&self) -> &RemoteLogSegment {
        &self.segment
    }
}

// Total ordering for priority queue (Rust requirement: cmp==Equal implies Eq)
// Primary: Java semantics (timestamp cross-bucket, offset within-bucket)
// Tie-breakers: table_bucket fields (table_id, partition_id, bucket_id), then segment_id
impl Ord for RemoteLogDownloadRequest {
    fn cmp(&self, other: &Self) -> Ordering {
        if self.segment.table_bucket == other.segment.table_bucket {
            // Same bucket: order by start_offset (ascending - earlier segments first)
            self.segment
                .start_offset
                .cmp(&other.segment.start_offset)
                .then_with(|| self.segment.segment_id.cmp(&other.segment.segment_id))
        } else {
            // Different buckets: order by max_timestamp (ascending - older segments first)
            // Then by table_bucket fields for true total ordering
            self.segment
                .max_timestamp
                .cmp(&other.segment.max_timestamp)
                .then_with(|| {
                    self.segment
                        .table_bucket
                        .table_id()
                        .cmp(&other.segment.table_bucket.table_id())
                })
                .then_with(|| {
                    self.segment
                        .table_bucket
                        .partition_id()
                        .cmp(&other.segment.table_bucket.partition_id())
                })
                .then_with(|| {
                    self.segment
                        .table_bucket
                        .bucket_id()
                        .cmp(&other.segment.table_bucket.bucket_id())
                })
                .then_with(|| self.segment.segment_id.cmp(&other.segment.segment_id))
        }
    }
}

impl PartialOrd for RemoteLogDownloadRequest {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl PartialEq for RemoteLogDownloadRequest {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl Eq for RemoteLogDownloadRequest {}

/// Result of a download task
enum DownloadResult {
    /// Successful download - deliver result to future
    Success {
        result: RemoteLogFile,
        result_sender: oneshot::Sender<Result<RemoteLogFile>>,
    },
    /// Download failed permanently after max retries - fail the future
    FailedPermanently {
        error: Error,
        result_sender: oneshot::Sender<Result<RemoteLogFile>>,
    },
    /// Cancelled - don't deliver
    Cancelled,
}

/// Owns a scanner's download directory without creating it eagerly.
/// In-flight downloads retain ownership until they finish, then remove only this directory.
pub(crate) struct RemoteLogDirectory {
    path: PathBuf,
}

impl RemoteLogDirectory {
    pub(crate) fn new(config: &Config) -> Self {
        let parent = config
            .scanner_io_tmp_dir
            .as_ref()
            .map(PathBuf::from)
            .unwrap_or_else(|| std::env::temp_dir().join("fluss"));
        Self {
            path: parent.join(format!("remote-logs-{}", Uuid::new_v4())),
        }
    }

    fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for RemoteLogDirectory {
    fn drop(&mut self) {
        if let Err(error) = std::fs::remove_dir_all(&self.path) {
            if error.kind() != io::ErrorKind::NotFound {
                log::warn!(
                    "Failed to remove remote log directory {}: {error}",
                    self.path.display()
                );
            }
        }
    }
}

/// Production implementation of RemoteLogFetcher that downloads from actual storage
struct ProductionFetcher {
    security_token_manager: Arc<SecurityTokenManager>,
    local_log_dir: Arc<RemoteLogDirectory>,
    remote_log_read_concurrency: usize,
}

impl RemoteLogFetcher for ProductionFetcher {
    fn fetch(
        &self,
        request: &RemoteLogDownloadRequest,
    ) -> Pin<Box<dyn Future<Output = std::result::Result<FetchResult, FetchError>> + Send>> {
        let security_token_manager = Arc::clone(&self.security_token_manager);
        let local_log_dir = self.local_log_dir.clone();
        let remote_log_read_concurrency = self.remote_log_read_concurrency;

        // Clone data needed for async operation to avoid lifetime issues
        let segment = request.segment.clone();
        let remote_log_tablet_dir = request.remote_log_tablet_dir.to_string();

        Box::pin(async move {
            let local_file_name = segment.local_file_name();
            let local_file_path = local_log_dir.path().join(&local_file_name);

            // Build remote path
            let offset_prefix = format!("{:020}", segment.start_offset);
            let remote_path = format!(
                "{}/{}/{}.log",
                remote_log_tablet_dir, segment.segment_id, offset_prefix
            );

            let remote_fs_props = security_token_manager
                .credentials_for_download()
                .get()
                .await
                .map_err(FetchError::Credentials)?;

            // Download file to disk (streaming, no memory spike)
            let file_path = RemoteLogDownloader::download_file(
                &remote_log_tablet_dir,
                &remote_path,
                &local_file_path,
                &remote_fs_props,
                remote_log_read_concurrency,
            )
            .await?;

            // Get file size
            let metadata = tokio::fs::metadata(&file_path).await.map_err(Error::from)?;
            let file_size = metadata.len() as usize;

            // Return file path - file stays on disk until PrefetchPermit is dropped
            Ok(FetchResult {
                file_path,
                file_size,
            })
        })
    }
}

/// Coordinator that owns all download state and orchestrates downloads
struct DownloadCoordinator {
    download_queue: BinaryHeap<Reverse<RemoteLogDownloadRequest>>,
    active_downloads: JoinSet<DownloadResult>,
    in_flight: usize,
    prefetch_semaphore: Arc<Semaphore>,
    max_concurrent_downloads: usize,
    recycle_notify: Arc<Notify>,
    fetcher: Arc<dyn RemoteLogFetcher>,
    /// Per-table scanner metric handles cloned by every spawned download
    /// task to attribute remote-fetch metrics to the owning scanner's
    /// `(database, table)`.
    metrics: Arc<ScannerMetrics>,
}

impl DownloadCoordinator {
    /// Check if we should wait for recycle notification
    /// Only wait if we have pending work and a free download slot. After `drain()` this means that
    /// no permit was available. Don't check the permits again: one that was released since then
    /// also sends a notification.
    fn should_wait_for_recycle(&self) -> bool {
        !self.download_queue.is_empty() && self.in_flight < self.max_concurrent_downloads
    }

    /// Try to start as many downloads as possible (event-driven drain)
    fn drain(&mut self) {
        while !self.download_queue.is_empty() && self.in_flight < self.max_concurrent_downloads {
            // Try acquire prefetch permit (non-blocking)
            let permit = match self.prefetch_semaphore.clone().try_acquire_owned() {
                Ok(p) => p,
                Err(_) => break, // No permits available
            };

            // Pop highest priority request
            let Some(Reverse(request)) = self.download_queue.pop() else {
                drop(permit);
                break;
            };

            // Cancellation check: skip if sender closed
            if request.result_sender.is_closed() {
                drop(permit);
                continue; // Try next request
            }

            // Clone data for the spawned task
            let fetcher = self.fetcher.clone();
            let recycle_notify = self.recycle_notify.clone();
            let metrics = Arc::clone(&self.metrics);

            // Spawn download task
            self.active_downloads.spawn(async move {
                spawn_download_task(request, permit, fetcher, recycle_notify, metrics).await
            });
            self.in_flight += 1;
        }
    }
}

/// Download a segment, with retries
/// Matches Java's RemoteLogDownloader.java
///
/// The task keeps its prefetch permit during the backoff. Otherwise later segments can take all
/// permits, and they release them only after this segment is read, so neither side makes progress.
async fn spawn_download_task(
    mut request: RemoteLogDownloadRequest,
    permit: tokio::sync::OwnedSemaphorePermit,
    fetcher: Arc<dyn RemoteLogFetcher>,
    recycle_notify: Arc<Notify>,
    metrics: Arc<ScannerMetrics>,
) -> DownloadResult {
    let mut retry_count = 0;
    loop {
        // Check if receiver still alive (early cancellation check)
        if request.result_sender.is_closed() {
            return DownloadResult::Cancelled;
        }

        // Java reference: RemoteLogDownloader.java increments `remoteFetchRequestCount`
        // immediately before initiating the download. Each retry of the same segment
        // counts as a separate request (matches Java behavior).
        metrics.record_remote_fetch_request();

        let error = match fetcher.fetch(&request).await {
            Ok(fetch_result) => {
                // Success - permit will be released on drop (FileSource handles file deletion)
                metrics.record_remote_fetch_bytes(fetch_result.file_size as u64);
                return DownloadResult::Success {
                    result: RemoteLogFile {
                        file_path: fetch_result.file_path,
                        file_size: fetch_result.file_size,
                        permit: PrefetchPermit::new(permit, recycle_notify),
                    },
                    result_sender: request.result_sender,
                };
            }
            Err(_) if request.result_sender.is_closed() => return DownloadResult::Cancelled,
            Err(FetchError::Credentials(error)) => {
                metrics.record_remote_fetch_error();
                return DownloadResult::FailedPermanently {
                    error,
                    result_sender: request.result_sender,
                };
            }
            Err(FetchError::Download(error)) => error,
        };

        // Counted per attempt, so retries each contribute one error.
        metrics.record_remote_fetch_error();
        retry_count += 1;

        if retry_count > MAX_RETRY_COUNT {
            // Too many retries - give up and fail the future
            log::error!(
                "Failed to download remote log segment {} after {} retries: {}. Giving up.",
                request.segment.segment_id,
                retry_count,
                error
            );
            return DownloadResult::FailedPermanently {
                error: Error::UnexpectedError {
                    message: format!(
                        "Failed to download remote log segment after {retry_count} retries: {error}"
                    ),
                    source: Some(Box::new(error)),
                },
                result_sender: request.result_sender,
            };
        }

        // Retry with exponential backoff
        let backoff_delay = calculate_backoff_delay(retry_count);
        log::warn!(
            "Failed to download remote log segment {}: {}. Retry {}/{} after {:?}",
            request.segment.segment_id,
            error,
            retry_count,
            MAX_RETRY_COUNT,
            backoff_delay
        );
        tokio::select! {
            _ = tokio::time::sleep(backoff_delay) => {}
            _ = request.result_sender.closed() => return DownloadResult::Cancelled,
        }
    }
}

/// Coordinator event loop - owns all download state and reacts to events
async fn coordinator_loop(
    mut coordinator: DownloadCoordinator,
    mut request_receiver: mpsc::UnboundedReceiver<RemoteLogDownloadRequest>,
) {
    loop {
        // Drain once at start of iteration to process ready work
        coordinator.drain();

        tokio::select! {
            // Event 1: NewRequest
            Some(request) = request_receiver.recv() => {
                coordinator.download_queue.push(Reverse(request));
                // Immediately try to start this download
                continue;
            }

            // Event 2: DownloadFinished
            Some(result) = coordinator.active_downloads.join_next() => {
                coordinator.in_flight -= 1;

                match result {
                    Ok(DownloadResult::Success { result, result_sender }) => {
                        // Success - deliver result to future
                        if !result_sender.is_closed() {
                            let _ = result_sender.send(Ok(result));
                        }
                        // Permit held in RemoteLogFile until consumed
                    }
                    Ok(DownloadResult::FailedPermanently { error, result_sender }) => {
                        // Permanent failure - deliver error to future
                        if !result_sender.is_closed() {
                            let _ = result_sender.send(Err(error));
                        }
                        // Permit already released
                    }
                    Ok(DownloadResult::Cancelled) => {
                        // Cancelled - permit already released, nothing to do
                    }
                    Err(e) => {
                        log::error!("Download task panicked: {e:?}");
                        // Permit already released via RAII
                    }
                }
                // Immediately try to start another download
                continue;
            }

            // Event 3: Recycled (only wait with pending work and a free download slot)
            _ = coordinator.recycle_notify.notified(),
                if coordinator.should_wait_for_recycle() => {
                // Wake up to try draining
                continue;
            }

            else => break,  // All channels closed AND no work pending
        }
    }
}

type CompletionCallback = Box<dyn Fn() + Send + Sync>;

/// Future for a remote log download request. Dropping it cancels the request:
/// a queued download does not start, and a failed one is not retried.
pub struct RemoteLogDownloadFuture {
    result: Arc<Mutex<Option<Result<RemoteLogFile>>>>,
    completion_callbacks: Arc<Mutex<Vec<CompletionCallback>>>,
    /// The task that owns the receiver. The coordinator sees the cancellation when it is gone.
    receiver_task: AbortHandle,
}

impl Drop for RemoteLogDownloadFuture {
    fn drop(&mut self) {
        self.receiver_task.abort();
    }
}

impl RemoteLogDownloadFuture {
    pub fn new(receiver: oneshot::Receiver<Result<RemoteLogFile>>) -> Self {
        let result = Arc::new(Mutex::new(None));
        let result_clone = Arc::clone(&result);
        let completion_callbacks: Arc<Mutex<Vec<CompletionCallback>>> =
            Arc::new(Mutex::new(Vec::new()));
        let callbacks_clone = Arc::clone(&completion_callbacks);

        // Spawn a task to wait for the download and update result, then call callbacks
        let receiver_task = tokio::spawn(async move {
            let download_result = match receiver.await {
                Ok(Ok(path)) => Ok(path),
                Ok(Err(e)) => Err(e),
                Err(e) => Err(Error::UnexpectedError {
                    message: format!("Download & Read future cancelled: {e:?}"),
                    source: None,
                }),
            };

            *result_clone.lock() = Some(download_result);

            // Call all registered callbacks
            // We need to take the callbacks to avoid holding the lock while calling them
            // This also ensures that any callbacks registered after this point will be called immediately
            let callbacks: Vec<CompletionCallback> = {
                let mut callbacks_guard = callbacks_clone.lock();
                mem::take(&mut *callbacks_guard)
            };
            for callback in callbacks {
                callback();
            }

            // After calling callbacks, any new callbacks registered will see is_done() == true
            // and will be called immediately in on_complete()
        })
        .abort_handle();

        Self {
            result,
            completion_callbacks,
            receiver_task,
        }
    }

    /// Register a callback to be called when download completes (similar to Java's onComplete)
    pub fn on_complete<F>(&self, callback: F)
    where
        F: Fn() + Send + Sync + 'static,
    {
        // Acquire callbacks lock first to ensure atomicity of the check-and-register operation
        let mut callbacks_guard = self.completion_callbacks.lock();

        // Check completion status while holding the callbacks lock.
        // This ensures that:
        // 1. If the task completes between checking is_done() and registering the callback,
        //    we'll see the completion state correctly
        // 2. The background task cannot clear the callbacks list while we're checking/registering
        let is_done = self.result.lock().is_some();

        if is_done {
            // If already completed, call immediately (drop lock first to avoid deadlock)
            drop(callbacks_guard);
            callback();
        } else {
            // Register the callback while holding the callbacks lock.
            // This ensures that even if the background task completes right after we check
            // is_done(), it will wait for us to release the lock before taking callbacks.
            // When it does take callbacks, it will see our callback in the list and execute it.
            callbacks_guard.push(Box::new(callback));
            // Lock is automatically released here
        }
    }

    pub fn is_done(&self) -> bool {
        self.result.lock().is_some()
    }

    /// Take the RemoteLogFile (including the permit) from this future
    /// This should only be called when the download is complete
    /// This is the correct way to consume the download - it transfers permit ownership
    pub fn take_remote_log_file(&self) -> Result<RemoteLogFile> {
        let mut guard = self.result.lock();
        match guard.take() {
            Some(Ok(remote_log_file)) => Ok(remote_log_file),
            Some(Err(e)) => {
                let error_msg = format!("{e}");
                Err(Error::IoUnexpectedError {
                    message: format!("Fail to get remote log file: {error_msg}"),
                    source: io::Error::other(error_msg),
                })
            }
            None => Err(Error::IoUnexpectedError {
                message: "Remote log file already taken or not ready".to_string(),
                source: io::Error::other("Remote log file already taken or not ready"),
            }),
        }
    }
}

/// Downloader for remote log segment files.
///
/// # Shutdown behavior
///
/// When the downloader is dropped, the request channel closes, signaling the coordinator
/// to stop accepting new work. The coordinator will finish any in-flight downloads but
/// won't wait for completion. Pending futures will fail.
pub struct RemoteLogDownloader {
    request_sender: Option<mpsc::UnboundedSender<RemoteLogDownloadRequest>>,
}

impl RemoteLogDownloader {
    pub(crate) fn new(
        local_log_dir: RemoteLogDirectory,
        max_prefetch_segments: usize,
        max_concurrent_downloads: usize,
        remote_log_read_concurrency: usize,
        security_token_manager: Arc<SecurityTokenManager>,
        metrics: Arc<ScannerMetrics>,
    ) -> Result<Self> {
        let fetcher = Arc::new(ProductionFetcher {
            security_token_manager,
            local_log_dir: Arc::new(local_log_dir),
            remote_log_read_concurrency,
        });

        Self::new_with_fetcher(
            fetcher,
            max_prefetch_segments,
            max_concurrent_downloads,
            metrics,
        )
    }

    /// Create a RemoteLogDownloader with a custom fetcher (for testing).
    pub(crate) fn new_with_fetcher(
        fetcher: Arc<dyn RemoteLogFetcher>,
        max_prefetch_segments: usize,
        max_concurrent_downloads: usize,
        metrics: Arc<ScannerMetrics>,
    ) -> Result<Self> {
        let (request_sender, request_receiver) = mpsc::unbounded_channel();

        let coordinator = DownloadCoordinator {
            download_queue: BinaryHeap::new(),
            active_downloads: JoinSet::new(),
            in_flight: 0,
            prefetch_semaphore: Arc::new(Semaphore::new(max_prefetch_segments)),
            max_concurrent_downloads,
            recycle_notify: Arc::new(Notify::new()),
            fetcher,
            metrics,
        };

        // Spawn coordinator task - it will exit when request_sender is dropped
        tokio::spawn(coordinator_loop(coordinator, request_receiver));

        Ok(Self {
            request_sender: Some(request_sender),
        })
    }

    /// Request to fetch a remote log segment to local. This method is non-blocking.
    pub fn request_remote_log(
        &self,
        remote_log_tablet_dir: &str,
        segment: &RemoteLogSegment,
    ) -> RemoteLogDownloadFuture {
        let (result_sender, result_receiver) = oneshot::channel();

        let request = RemoteLogDownloadRequest {
            segment: segment.clone(),
            remote_log_tablet_dir: remote_log_tablet_dir.to_string(),
            result_sender,
        };

        // Send to coordinator (non-blocking)
        if let Some(ref sender) = self.request_sender {
            if sender.send(request).is_err() {
                // Coordinator is gone - immediately fail the future
                let (error_sender, error_receiver) = oneshot::channel();
                let _ = error_sender.send(Err(Error::UnexpectedError {
                    message: "RemoteLogDownloader coordinator has shut down".to_string(),
                    source: None,
                }));
                return RemoteLogDownloadFuture::new(error_receiver);
            }
        }

        RemoteLogDownloadFuture::new(result_receiver)
    }
}

impl Drop for RemoteLogDownloader {
    fn drop(&mut self) {
        // Drop the request sender to signal coordinator shutdown.
        // This causes request_receiver.recv() to return None, allowing the
        // coordinator to exit gracefully after processing pending work.
        // The coordinator task will finish on its own when it sees the channel closed.
        drop(self.request_sender.take());
    }
}

impl RemoteLogDownloader {
    /// Download a file from remote storage to local using streaming read/write.
    pub(super) async fn download_file(
        remote_log_tablet_dir: &str,
        remote_path: &str,
        local_path: &Path,
        remote_fs_props: &HashMap<String, String>,
        remote_log_read_concurrency: usize,
    ) -> Result<PathBuf> {
        // Match Java RemoteFileDownloader: create parents on each download attempt.
        // Directory errors follow the normal asynchronous download error/retry path.
        if let Some(parent) = local_path.parent() {
            tokio::fs::create_dir_all(parent).await?;
        }
        let file_io_builder = build_remote_file_io_builder(remote_log_tablet_dir, remote_fs_props)?;
        // Normalize the full segment path as well as the tablet directory. The directory selects
        // the storage backend, while the full path is parsed into the bucket and object key.
        let normalized_remote_path = normalize_remote_log_storage_url(remote_path);

        // Build storage and create operator directly
        let storage = Storage::build(file_io_builder)?;
        let (op, relative_path) = storage.create(&normalized_remote_path)?;

        // Timeout for remote storage operations (30 seconds)
        const REMOTE_OP_TIMEOUT: Duration = Duration::from_secs(30);
        const CHUNK_SIZE: usize = 8 * 1024 * 1024; // 8MiB

        Self::download_file_streaming(
            &op,
            relative_path,
            remote_path,
            local_path,
            CHUNK_SIZE,
            remote_log_read_concurrency,
            REMOTE_OP_TIMEOUT,
        )
        .await?;

        Ok(local_path.to_path_buf())
    }

    async fn download_file_streaming(
        op: &opendal::Operator,
        relative_path: &str,
        remote_path: &str,
        local_path: &Path,
        chunk_size: usize,
        streaming_read_concurrency: usize,
        remote_op_timeout: Duration,
    ) -> Result<()> {
        let mut local_file = tokio::fs::File::create(local_path).await?;

        let reader_future = op
            .reader_with(relative_path)
            .chunk(chunk_size)
            .concurrent(streaming_read_concurrency);
        let reader = tokio::time::timeout(remote_op_timeout, reader_future)
            .await
            .map_err(|e| Error::IoUnexpectedError {
                message: format!("Timeout creating streaming reader for {remote_path}: {e}."),
                source: io::ErrorKind::TimedOut.into(),
            })??;

        let mut stream = tokio::time::timeout(remote_op_timeout, reader.into_bytes_stream(..))
            .await
            .map_err(|e| Error::IoUnexpectedError {
                message: format!("Timeout creating streaming bytes stream for {remote_path}: {e}."),
                source: io::ErrorKind::TimedOut.into(),
            })??;

        let mut chunk_count = 0u64;
        while let Some(chunk) = tokio::time::timeout(remote_op_timeout, stream.try_next())
            .await
            .map_err(|e| Error::IoUnexpectedError {
                message: format!(
                    "Timeout streaming chunk from remote storage: {remote_path}, exception: {e}."
                ),
                source: io::ErrorKind::TimedOut.into(),
            })??
        {
            chunk_count += 1;
            if chunk_count <= 3 || chunk_count % 10 == 0 {
                log::debug!("Remote log streaming download: chunk #{chunk_count} ({remote_path})");
            }
            local_file.write_all(&chunk).await?;
        }

        local_file.sync_all().await?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::client::FlussConnection;
    use crate::client::metadata::Metadata;
    use crate::metadata::TablePath;
    use crate::test_utils::test_scanner_metrics;
    use crate::{BucketId, TableId};
    use std::sync::atomic::{AtomicUsize, Ordering};

    fn token_manager_with_result(
        result: Result<HashMap<String, String>>,
    ) -> Arc<SecurityTokenManager> {
        let metadata = Arc::new(Metadata::new_for_test(Arc::default()));
        let manager = FlussConnection::new_for_test(metadata).security_token_manager();
        manager.set_credentials_for_test(result);
        manager
    }

    #[test]
    fn remote_log_directory_defaults_and_reserves_paths_without_io() -> Result<()> {
        let default_dir = RemoteLogDirectory::new(&Config::default());
        assert_eq!(
            default_dir.path().parent(),
            Some(std::env::temp_dir().join("fluss").as_path())
        );
        let parent = tempfile::tempdir()?;
        let nested = parent.path().join("new/remote logs");
        let config = Config {
            scanner_io_tmp_dir: Some(nested.to_string_lossy().into_owned()),
            ..Default::default()
        };
        let first = RemoteLogDirectory::new(&config);
        let second = RemoteLogDirectory::new(&config);
        assert_eq!(first.path().parent(), Some(nested.as_path()));
        assert_ne!(first.path(), second.path());
        assert!(
            first
                .path()
                .file_name()
                .unwrap()
                .to_str()
                .unwrap()
                .starts_with("remote-logs-")
        );
        assert!(!nested.exists());
        drop(first);
        drop(second);
        assert!(!nested.exists());
        Ok(())
    }

    #[cfg(feature = "storage-fs")]
    async fn download_test_file(path: &Path) -> Result<()> {
        let remote = tempfile::tempdir()?;
        let source = remote.path().join("source.log");
        tokio::fs::write(&source, b"remote log payload").await?;
        RemoteLogDownloader::download_file(
            remote.path().to_str().unwrap(),
            source.to_str().unwrap(),
            path,
            &HashMap::new(),
            1,
        )
        .await?;
        Ok(())
    }

    #[cfg(feature = "storage-fs")]
    #[tokio::test]
    async fn remote_log_directory_is_created_on_download_and_preserves_other_scanners() -> Result<()>
    {
        let parent = tempfile::tempdir()?;
        let nested = parent.path().join("new/remote logs");
        let config = Config {
            scanner_io_tmp_dir: Some(nested.to_string_lossy().into_owned()),
            ..Default::default()
        };
        let first = Arc::new(RemoteLogDirectory::new(&config));
        let in_flight = Arc::clone(&first);
        let second = RemoteLogDirectory::new(&config);
        let first_path = first.path().to_owned();
        let second_file = second.path().join("segment.log");
        download_test_file(&first.path().join("segment.log")).await?;
        download_test_file(&second_file).await?;
        drop(first);
        assert!(first_path.exists());
        drop(in_flight);
        assert!(!first_path.exists());
        assert_eq!(tokio::fs::read(&second_file).await?, b"remote log payload");
        // Java recreates parents on every attempt if a directory has been removed.
        tokio::fs::remove_dir_all(second.path()).await?;
        download_test_file(&second_file).await?;
        drop(second);
        assert!(nested.exists());
        Ok(())
    }

    #[cfg(feature = "storage-fs")]
    #[tokio::test]
    async fn remote_log_directory_invalid_parent_fails_on_download() -> Result<()> {
        let parent = tempfile::tempdir()?;
        let file = parent.path().join("not-a-directory");
        tokio::fs::write(&file, b"keep").await?;
        let config = Config {
            scanner_io_tmp_dir: Some(file.to_string_lossy().into_owned()),
            ..Default::default()
        };
        let dir = RemoteLogDirectory::new(&config);
        assert!(matches!(
            download_test_file(&dir.path().join("segment.log")).await,
            Err(Error::IoUnexpectedError { .. })
        ));
        drop(dir);
        assert_eq!(tokio::fs::read(file).await?, b"keep");
        Ok(())
    }

    #[cfg(all(unix, feature = "storage-fs"))]
    #[tokio::test]
    async fn remote_log_directory_unwritable_parent_fails_on_download() -> Result<()> {
        use std::os::unix::fs::PermissionsExt;
        let parent = tempfile::tempdir()?;
        let original = std::fs::metadata(parent.path())?.permissions();
        std::fs::set_permissions(parent.path(), std::fs::Permissions::from_mode(0o500))?;
        let can_write = std::fs::create_dir(parent.path().join("permission-probe")).is_ok();
        let config = Config {
            scanner_io_tmp_dir: Some(parent.path().to_string_lossy().into_owned()),
            ..Default::default()
        };
        let dir = RemoteLogDirectory::new(&config);
        let result = download_test_file(&dir.path().join("segment.log")).await;
        std::fs::set_permissions(parent.path(), original)?;
        if !can_write {
            assert!(
                matches!(result, Err(Error::IoUnexpectedError { source, .. }) if source.kind() == io::ErrorKind::PermissionDenied)
            );
        }
        Ok(())
    }

    #[cfg(feature = "storage-fs")]
    #[tokio::test(start_paused = true)]
    async fn remote_log_directory_errors_use_existing_retry_and_terminal_error_path() -> Result<()>
    {
        let parent = tempfile::tempdir()?;
        let file = parent.path().join("not-a-directory");
        std::fs::write(&file, b"keep")?;
        let config = Config {
            scanner_io_tmp_dir: Some(file.to_string_lossy().into_owned()),
            ..Default::default()
        };
        let fetcher: Arc<dyn RemoteLogFetcher> = Arc::new(ProductionFetcher {
            security_token_manager: token_manager_with_result(Ok(HashMap::new())),
            local_log_dir: Arc::new(RemoteLogDirectory::new(&config)),
            remote_log_read_concurrency: 1,
        });
        let segment = create_segment("segment", 0, 0, create_table_bucket(1, 0));
        let (sender, receiver) = oneshot::channel();
        let request = RemoteLogDownloadRequest {
            segment,
            remote_log_tablet_dir: parent.path().to_string_lossy().into_owned(),
            result_sender: sender,
        };
        let semaphore = Arc::new(Semaphore::new(1));
        let start = tokio::time::Instant::now();
        let result = spawn_download_task(
            request,
            semaphore.acquire_owned().await.unwrap(),
            fetcher,
            Arc::new(Notify::new()),
            metrics(),
        )
        .await;
        assert!(start.elapsed() > Duration::from_secs(20), "must be retried");
        let DownloadResult::FailedPermanently {
            error,
            result_sender,
        } = result
        else {
            panic!("Exhausted directory error must fail the result")
        };
        assert!(
            matches!(&error, Error::UnexpectedError { source: Some(source), .. } if matches!(source.downcast_ref::<Error>(), Some(Error::IoUnexpectedError { .. })))
        );
        assert!(result_sender.send(Err(error)).is_ok());
        assert!(receiver.await.unwrap().is_err());
        Ok(())
    }

    #[tokio::test]
    async fn remote_log_credential_failure_releases_the_download_permit() {
        use crate::error::FlussError;

        let error = Error::FlussAPIError {
            api_error: FlussError::SecurityTokenException.to_api_error(None),
        };
        let fetcher = Arc::new(ProductionFetcher {
            security_token_manager: token_manager_with_result(Err(error)),
            local_log_dir: Arc::new(RemoteLogDirectory::new(&Config::default())),
            remote_log_read_concurrency: 1,
        });
        let (result_sender, _result_receiver) = oneshot::channel();
        let request = RemoteLogDownloadRequest {
            segment: create_segment("segment", 0, 0, create_table_bucket(1, 0)),
            remote_log_tablet_dir: String::new(),
            result_sender,
        };
        let permits = Arc::new(Semaphore::new(1));
        let result = spawn_download_task(
            request,
            Arc::clone(&permits).acquire_owned().await.unwrap(),
            fetcher,
            Arc::new(Notify::new()),
            metrics(),
        )
        .await;
        let DownloadResult::FailedPermanently { error, .. } = result else {
            panic!("credential acquisition failure should complete the download request");
        };
        assert_eq!(error.api_error(), Some(FlussError::SecurityTokenException));
        assert_eq!(permits.available_permits(), 1);
    }

    fn create_table_bucket(table_id: TableId, bucket_id: BucketId) -> TableBucket {
        TableBucket::new(table_id, bucket_id)
    }

    /// `ScannerMetrics` instance shared across the local test fixtures. The
    /// labels are arbitrary because none of the tests in this module install
    /// a metrics recorder; the metrics just need to exist for the API
    /// surface.
    fn metrics() -> Arc<ScannerMetrics> {
        test_scanner_metrics(&TablePath::new("db", "tbl"))
    }

    #[test]
    fn test_normalize_ossj_remote_log_storage_url() {
        assert_eq!(
            normalize_remote_log_storage_url("ossj://bucket/path/to/segment"),
            "oss://bucket/path/to/segment"
        );

        for url in [
            "oss://bucket/path",
            "s3://bucket/path",
            "s3a://bucket/path",
            "file:///tmp/path",
            "/tmp/path",
        ] {
            assert_eq!(normalize_remote_log_storage_url(url), url);
        }
    }

    #[test]
    fn test_build_remote_file_io_builder_for_ossj() {
        let remote_fs_props = HashMap::from([
            (
                "endpoint".to_string(),
                "https://oss.example.com".to_string(),
            ),
            ("access_key_id".to_string(), "test-access-key".to_string()),
            (
                "access_key_secret".to_string(),
                "test-access-key-secret".to_string(),
            ),
            (
                "security_token".to_string(),
                "test-security-token".to_string(),
            ),
        ]);

        let file_io_builder =
            build_remote_file_io_builder("ossj://bucket/path", &remote_fs_props).unwrap();
        let (scheme, props) = file_io_builder.into_parts();

        assert_eq!(scheme, "oss");
        assert_eq!(props, remote_fs_props);
    }

    #[cfg(feature = "storage-oss")]
    #[test]
    fn test_build_oss_storage_and_path_for_ossj() {
        let remote_fs_props = HashMap::from([
            (
                "endpoint".to_string(),
                "https://oss.example.com".to_string(),
            ),
            ("access_key_id".to_string(), "test-access-key".to_string()),
            (
                "access_key_secret".to_string(),
                "test-access-key-secret".to_string(),
            ),
        ]);

        let file_io_builder =
            build_remote_file_io_builder("ossj://bucket/path", &remote_fs_props).unwrap();
        let storage = Storage::build(file_io_builder).unwrap();
        let normalized_remote_path =
            normalize_remote_log_storage_url("ossj://bucket/path/to/segment");
        let (_, relative_path) = storage.create(&normalized_remote_path).unwrap();

        assert_eq!(relative_path, "path/to/segment");

        match storage {
            Storage::Oss { props } => assert_eq!(props, remote_fs_props),
            storage => panic!("Expected OSS storage, got {storage:?}"),
        }
    }

    /// Simplified fake fetcher for testing
    struct FakeFetcher {
        completion_gate: Arc<Notify>,
        in_flight: Arc<AtomicUsize>,
        max_seen_in_flight: Arc<AtomicUsize>,
        fail_count: Arc<Mutex<usize>>,
        auto_complete: bool,
    }

    impl FakeFetcher {
        fn new(fail_count: usize, auto_complete: bool) -> Self {
            Self {
                completion_gate: Arc::new(Notify::new()),
                in_flight: Arc::new(AtomicUsize::new(0)),
                max_seen_in_flight: Arc::new(AtomicUsize::new(0)),
                fail_count: Arc::new(Mutex::new(fail_count)),
                auto_complete,
            }
        }

        fn max_seen_in_flight(&self) -> usize {
            self.max_seen_in_flight.load(Ordering::SeqCst)
        }

        fn in_flight(&self) -> usize {
            self.in_flight.load(Ordering::SeqCst)
        }

        fn release_one(&self) {
            self.completion_gate.notify_one();
        }

        fn release_all(&self) {
            self.completion_gate.notify_waiters();
        }
    }

    impl RemoteLogFetcher for FakeFetcher {
        fn fetch(
            &self,
            request: &RemoteLogDownloadRequest,
        ) -> Pin<Box<dyn Future<Output = std::result::Result<FetchResult, FetchError>> + Send>>
        {
            let gate = self.completion_gate.clone();
            let in_flight = self.in_flight.clone();
            let max_seen = self.max_seen_in_flight.clone();
            let fail_count = self.fail_count.clone();
            let segment_id = request.segment().segment_id.clone();
            let auto_complete = self.auto_complete;

            Box::pin(async move {
                // Track in-flight
                let current = in_flight.fetch_add(1, Ordering::SeqCst) + 1;
                max_seen.fetch_max(current, Ordering::SeqCst);

                // Wait for gate (or auto-complete)
                if !auto_complete {
                    gate.notified().await;
                } else {
                    tokio::task::yield_now().await;
                }

                // Check if should fail
                let should_fail = {
                    let mut count = fail_count.lock();
                    if *count > 0 {
                        *count -= 1;
                        true
                    } else {
                        false
                    }
                };

                in_flight.fetch_sub(1, Ordering::SeqCst);

                if should_fail {
                    Err(Error::UnexpectedError {
                        message: format!("Fake fetch failed for {segment_id}"),
                        source: None,
                    }
                    .into())
                } else {
                    let fake_data = vec![1, 2, 3, 4];
                    let temp_dir = env::temp_dir();
                    let timestamp = SystemTime::now()
                        .duration_since(UNIX_EPOCH)
                        .unwrap()
                        .as_nanos();
                    let file_path =
                        temp_dir.join(format!("fake_segment_{segment_id}_{timestamp}.log"));
                    tokio::fs::write(&file_path, &fake_data)
                        .await
                        .map_err(Error::from)?;

                    Ok(FetchResult {
                        file_path,
                        file_size: fake_data.len(),
                    })
                }
            })
        }
    }

    /// Helper function to create a RemoteLogSegment for testing
    fn create_segment(
        segment_id: &str,
        start_offset: i64,
        max_timestamp: i64,
        table_bucket: TableBucket,
    ) -> RemoteLogSegment {
        RemoteLogSegment {
            segment_id: segment_id.to_string(),
            start_offset,
            end_offset: start_offset + 1000,
            size_in_bytes: 1024,
            table_bucket,
            max_timestamp,
        }
    }

    /// Helper function to create a RemoteLogDownloadRequest for testing
    fn create_request(segment: RemoteLogSegment) -> RemoteLogDownloadRequest {
        let (result_sender, _) = oneshot::channel();
        RemoteLogDownloadRequest {
            remote_log_tablet_dir: "test_dir".to_string(),
            segment,
            result_sender,
        }
    }

    #[test]
    fn test_priority_ordering_matching_java_test_case() {
        // Test priority ordering: timestamp across buckets, offset within bucket
        // Does NOT test tie-breakers (segment_id) - those are implementation details

        let bucket1 = create_table_bucket(1, 0);
        let bucket2 = create_table_bucket(1, 1);
        let bucket3 = create_table_bucket(1, 2);
        let bucket4 = create_table_bucket(1, 3);

        // Create segments with distinct timestamps/offsets (no ties)
        let seg_negative = create_segment("seg_neg", 0, -1, bucket1.clone());
        let seg_zero = create_segment("seg_zero", 0, 0, bucket2.clone());
        let seg_1000 = create_segment("seg_1000", 0, 1000, bucket3.clone());
        let seg_2000 = create_segment("seg_2000", 0, 2000, bucket4.clone());
        let seg_same_bucket_100 = create_segment("seg_sb_100", 100, 5000, bucket1.clone());
        let seg_same_bucket_50 = create_segment("seg_sb_50", 50, 5000, bucket1.clone());

        let mut heap = BinaryHeap::new();
        heap.push(Reverse(create_request(seg_2000)));
        heap.push(Reverse(create_request(seg_same_bucket_100)));
        heap.push(Reverse(create_request(seg_1000)));
        heap.push(Reverse(create_request(seg_zero)));
        heap.push(Reverse(create_request(seg_negative)));
        heap.push(Reverse(create_request(seg_same_bucket_50)));

        // Verify ordering by timestamp/offset, not segment_id
        let first = heap.pop().unwrap().0;
        assert_eq!(first.segment.max_timestamp, -1, "Lowest timestamp first");

        let second = heap.pop().unwrap().0;
        assert_eq!(second.segment.max_timestamp, 0);

        let third = heap.pop().unwrap().0;
        assert_eq!(third.segment.max_timestamp, 1000);

        let fourth = heap.pop().unwrap().0;
        assert_eq!(fourth.segment.max_timestamp, 2000);

        // Last two are same bucket (ts=5000), ordered by offset
        let fifth = heap.pop().unwrap().0;
        assert_eq!(fifth.segment.max_timestamp, 5000);
        assert_eq!(
            fifth.segment.start_offset, 50,
            "Lower offset first within bucket"
        );

        let sixth = heap.pop().unwrap().0;
        assert_eq!(sixth.segment.max_timestamp, 5000);
        assert_eq!(sixth.segment.start_offset, 100);
    }

    #[tokio::test]
    async fn test_concurrency_and_priority() {
        // Test concurrency limiting and priority-based scheduling together
        let fake_fetcher = Arc::new(FakeFetcher::new(0, false)); // Manual control

        let downloader = RemoteLogDownloader::new_with_fetcher(
            fake_fetcher.clone(),
            10, // High prefetch limit
            2,  // Max concurrent downloads = 2
            metrics(),
        )
        .unwrap();

        let bucket = create_table_bucket(1, 0);

        // Request 4 segments with same priority (to isolate concurrency limiting from priority)
        let segs: Vec<_> = (0..4)
            .map(|i| create_segment(&format!("seg{i}"), i * 100, 1000, bucket.clone()))
            .collect();

        let _futures: Vec<_> = segs
            .iter()
            .map(|seg| downloader.request_remote_log("dir", seg))
            .collect();

        // Wait for exactly 2 to start
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(
            fake_fetcher.in_flight(),
            2,
            "Concurrency limit: exactly 2 should be in-flight"
        );

        // Release one
        fake_fetcher.release_one();
        tokio::time::sleep(Duration::from_millis(50)).await;

        // Max should never exceed 2
        assert_eq!(
            fake_fetcher.max_seen_in_flight(),
            2,
            "Max concurrent should not exceed 2"
        );

        // Release all
        fake_fetcher.release_all();
    }

    #[tokio::test]
    async fn test_prefetch_limit() {
        // Test that prefetch semaphore limits outstanding downloads
        let fake_fetcher = Arc::new(FakeFetcher::new(0, true)); // Auto-complete

        let downloader = RemoteLogDownloader::new_with_fetcher(
            fake_fetcher,
            2,  // Max prefetch = 2
            10, // High concurrent limit
            metrics(),
        )
        .unwrap();

        let bucket = create_table_bucket(1, 0);

        // Request 4 downloads
        let segs: Vec<_> = (0..4)
            .map(|i| create_segment(&format!("seg{i}"), i * 100, 1000, bucket.clone()))
            .collect();

        let mut futures: Vec<_> = segs
            .iter()
            .map(|seg| downloader.request_remote_log("dir", seg))
            .collect();

        // Wait for first 2 to complete
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        loop {
            if futures.iter().filter(|f| f.is_done()).count() >= 2 {
                break;
            }
            if tokio::time::Instant::now() > deadline {
                panic!("Timeout waiting for first 2 downloads");
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }

        // Verify 3rd and 4th are blocked (prefetch limit)
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(
            futures.iter().filter(|f| f.is_done()).count(),
            2,
            "Prefetch limit: only 2 should complete"
        );

        // Drop first 2 (releases permits)
        let f4 = futures.pop().unwrap();
        let f3 = futures.pop().unwrap();
        drop(futures);

        // 3rd and 4th should now complete
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        loop {
            if f3.is_done() && f4.is_done() {
                break;
            }
            if tokio::time::Instant::now() > deadline {
                panic!("Timeout after permit release");
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    #[tokio::test]
    async fn test_retry_and_cancellation() {
        // Test retry with exponential backoff
        let fake_fetcher = Arc::new(FakeFetcher::new(2, true)); // Fail twice, succeed third time

        let downloader =
            RemoteLogDownloader::new_with_fetcher(fake_fetcher.clone(), 10, 1, metrics()).unwrap();

        let bucket = create_table_bucket(1, 0);
        let seg = create_segment("seg1", 0, 1000, bucket);

        let future = downloader.request_remote_log("dir", &seg);

        // Should succeed after retries
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            if future.is_done() {
                break;
            }
            if tokio::time::Instant::now() > deadline {
                panic!("Timeout waiting for retry to succeed");
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }

        assert!(future.is_done(), "Should succeed after retries");

        // Test cancellation
        let seg2 = create_segment("seg2", 100, 1000, create_table_bucket(1, 0));
        let fake_fetcher2 = Arc::new(FakeFetcher::new(100, true)); // Fail forever
        let downloader2 =
            RemoteLogDownloader::new_with_fetcher(fake_fetcher2.clone(), 10, 1, metrics()).unwrap();

        let future2 = downloader2.request_remote_log("dir", &seg2);
        tokio::time::sleep(Duration::from_millis(50)).await;

        // Drop to cancel
        drop(future2);
        tokio::time::sleep(Duration::from_millis(50)).await;

        assert_eq!(
            fake_fetcher2.in_flight(),
            0,
            "Cancellation should release resources"
        );
    }

    /// Records the start offset of every attempt and fails the first `failures` attempts for the
    /// segment that starts at `failing_offset`.
    struct FailingFetcher {
        failing_offset: i64,
        failures: Mutex<usize>,
        attempts: Mutex<Vec<i64>>,
    }

    impl FailingFetcher {
        fn new(failing_offset: i64, failures: usize) -> Arc<Self> {
            Arc::new(Self {
                failing_offset,
                failures: Mutex::new(failures),
                attempts: Mutex::new(Vec::new()),
            })
        }

        async fn wait_for_first_attempt(&self) {
            while self.attempts.lock().is_empty() {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        }
    }

    impl RemoteLogFetcher for FailingFetcher {
        fn fetch(
            &self,
            request: &RemoteLogDownloadRequest,
        ) -> Pin<Box<dyn Future<Output = std::result::Result<FetchResult, FetchError>> + Send>>
        {
            let offset = request.segment().start_offset;
            self.attempts.lock().push(offset);
            let mut failures = self.failures.lock();
            if offset == self.failing_offset && *failures > 0 {
                *failures -= 1;
                return Box::pin(async {
                    Err(Error::UnexpectedError {
                        message: "Fake fetch failed".to_string(),
                        source: None,
                    }
                    .into())
                });
            }
            Box::pin(async {
                Ok(FetchResult {
                    file_path: PathBuf::new(),
                    file_size: 0,
                })
            })
        }
    }

    /// Waits for a download and drops its file, which releases the prefetch permit.
    async fn read(future: &RemoteLogDownloadFuture) {
        tokio::time::timeout(Duration::from_secs(10), async {
            while !future.is_done() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the segment is never downloaded");
        future.take_remote_log_file().unwrap();
    }

    #[tokio::test]
    async fn a_failed_download_is_retried_while_later_segments_wait_to_be_read() {
        // Two later segments are ready to download during the backoff, enough for both permits.
        let fetcher = FailingFetcher::new(0, 1);
        let downloader =
            RemoteLogDownloader::new_with_fetcher(fetcher.clone(), 2, 2, metrics()).unwrap();
        let bucket = create_table_bucket(1, 0);
        let futures: Vec<_> = (0..4)
            .map(|i| {
                let segment = create_segment(&format!("seg{i}"), i, 1000, bucket.clone());
                downloader.request_remote_log("dir", &segment)
            })
            .collect();

        for future in &futures {
            read(future).await;
        }
        assert_eq!(*fetcher.attempts.lock(), [0, 1, 0, 2, 3]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_cancelled_retry_releases_its_permit() {
        let fetcher = FailingFetcher::new(0, usize::MAX);
        let downloader =
            RemoteLogDownloader::new_with_fetcher(fetcher.clone(), 1, 1, metrics()).unwrap();
        let failing = create_segment("failing", 0, 1000, create_table_bucket(1, 0));
        let failing = downloader.request_remote_log("dir", &failing);
        fetcher.wait_for_first_attempt().await;
        drop(failing);
        let cancelled_at = tokio::time::Instant::now();

        let next = create_segment("next", 100, 1000, create_table_bucket(1, 0));
        read(&downloader.request_remote_log("dir", &next)).await;
        assert_eq!(*fetcher.attempts.lock(), [0, 100]);
        assert!(
            cancelled_at.elapsed() < Duration::from_millis(100),
            "must not wait for the backoff"
        );
    }

    #[tokio::test]
    async fn a_permit_released_after_drain_wakes_the_coordinator() {
        let recycle_notify = Arc::new(Notify::new());
        let prefetch_semaphore = Arc::new(Semaphore::new(1));
        let permit = prefetch_semaphore.clone().try_acquire_owned().unwrap();
        let permit = PrefetchPermit::new(permit, recycle_notify.clone());
        let segment = create_segment("waiting", 0, 1000, create_table_bucket(1, 0));
        let mut coordinator = DownloadCoordinator {
            download_queue: BinaryHeap::from([Reverse(create_request(segment))]),
            active_downloads: JoinSet::new(),
            in_flight: 0,
            prefetch_semaphore,
            max_concurrent_downloads: 1,
            recycle_notify,
            fetcher: FailingFetcher::new(0, 0),
            metrics: metrics(),
        };

        coordinator.drain();
        assert_eq!(coordinator.download_queue.len(), 1);
        drop(permit);
        assert!(coordinator.should_wait_for_recycle());
    }
}
