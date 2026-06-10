//! [`FileLogStorageBackend`] — the `LogStorageBackend` impl.
//!
//! Thin orchestration over the writer/reader/watcher modules: each trait
//! method delegates to the appropriate helper. The backend itself is
//! stateless beyond the cached config.

use std::path::Path;

use animus_log_storage_protocol::{
    BackendError, LogEntry, LogQuery, LogQueryResult, LogStorageBackend, LogStorageSchema,
    LogStream, SupportsFiltering,
};
use animus_plugin_protocol::{HealthCheckResult, HealthStatus};
use async_trait::async_trait;
use futures::StreamExt;

use crate::config::FileLogConfig;
use crate::{reader, watcher, writer};

/// JSONL-file backed implementation of the log storage protocol.
pub struct FileLogStorageBackend {
    config: FileLogConfig,
    write_lock: tokio::sync::Mutex<()>,
}

impl FileLogStorageBackend {
    /// Construct a backend from the supplied configuration. Does not touch
    /// the filesystem — directory creation happens lazily on first write.
    pub fn new(config: FileLogConfig) -> Self {
        Self {
            config,
            write_lock: tokio::sync::Mutex::new(()),
        }
    }

    /// Borrow the active configuration.
    pub fn config(&self) -> &FileLogConfig {
        &self.config
    }
}

#[async_trait]
impl LogStorageBackend for FileLogStorageBackend {
    fn schema(&self) -> LogStorageSchema {
        LogStorageSchema {
            supports_query: true,
            supports_tail: true,
            supports_dedup: false,
            supports_filtering: SupportsFiltering {
                by_level: true,
                by_source: true,
                by_target: true,
                by_time_range: true,
                by_glob: true,
            },
            max_query_window: None,
            retention_hint: None,
        }
    }

    async fn store(&self, entries: Vec<LogEntry>) -> Result<(), BackendError> {
        let _guard = self.write_lock.lock().await;
        writer::append_batch(&self.config, &entries).await
    }

    async fn query(&self, filter: LogQuery) -> Result<LogQueryResult, BackendError> {
        let entries = reader::read_matching(&self.config.file_path, &filter).await?;
        Ok(LogQueryResult {
            entries,
            next_cursor: None,
        })
    }

    async fn tail(&self, filter: LogQuery) -> Result<LogStream, BackendError> {
        if !filter.follow {
            let entries = reader::read_matching(&self.config.file_path, &filter).await?;
            let stream =
                futures::stream::iter(entries.into_iter().map(Ok::<LogEntry, BackendError>))
                    .boxed();
            return Ok(stream);
        }

        let stream = watcher::follow(self.config.file_path.clone(), filter).await?;
        Ok(stream.boxed())
    }

    async fn health(&self) -> Result<HealthCheckResult, BackendError> {
        let status = match probe_path(&self.config.file_path).await {
            Ok(()) => HealthStatus::Healthy,
            Err(_) => HealthStatus::Unhealthy,
        };
        Ok(HealthCheckResult {
            status,
            uptime_ms: None,
            memory_usage_bytes: None,
            last_error: None,
        })
    }
}

/// Verify the configured path is reachable for read + write. Returns Ok when
/// the parent directory can be created (or already exists and is writable)
/// and when the file is openable for append.
async fn probe_path(path: &Path) -> Result<(), BackendError> {
    writer::ensure_parent_dir(path).await?;
    let file = tokio::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .await;
    match file {
        Ok(_) => Ok(()),
        Err(error) => Err(BackendError::Unavailable(format!(
            "open {}: {error}",
            path.display()
        ))),
    }
}
