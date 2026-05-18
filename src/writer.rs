//! Append-only JSONL writer with size-triggered rotation.
//!
//! `append_batch` is the single entrypoint used by
//! [`crate::backend::FileLogStorageBackend::store`]. It serializes each entry
//! to one JSON line, ensures the parent directory exists, performs at most
//! one rotation per call (when the current file size already exceeds the
//! configured cap), appends the whole batch in a single `write_all`, and
//! `fsync`s once at the end of the call.
//!
//! Crash safety: writes are line-oriented and append-only, so a partial line
//! left behind by a kill -9 just gets ignored by the JSONL reader.

use std::path::{Path, PathBuf};

use animus_log_storage_protocol::{BackendError, LogEntry};
use tokio::fs::{self, OpenOptions};
use tokio::io::AsyncWriteExt;

use crate::config::{FileLogConfig, RETAINED_ROTATIONS};

/// Append `entries` to `config.file_path` and fsync once at the end. Performs
/// an opportunistic rotation if the existing file is already above
/// `config.max_size_bytes`.
pub async fn append_batch(
    config: &FileLogConfig,
    entries: &[LogEntry],
) -> Result<(), BackendError> {
    if entries.is_empty() {
        return Ok(());
    }

    ensure_parent_dir(&config.file_path).await?;
    maybe_rotate(config).await?;

    let mut payload = Vec::with_capacity(entries.len() * 256);
    for entry in entries {
        let line = serde_json::to_string(entry)
            .map_err(|error| BackendError::InvalidRequest(format!("serialize entry: {error}")))?;
        payload.extend_from_slice(line.as_bytes());
        payload.push(b'\n');
    }

    let mut file = OpenOptions::new()
        .create(true)
        .append(true)
        .open(&config.file_path)
        .await
        .map_err(|error| {
            BackendError::Unavailable(format!("open {}: {error}", config.file_path.display()))
        })?;

    file.write_all(&payload).await.map_err(|error| {
        BackendError::Unavailable(format!("write {}: {error}", config.file_path.display()))
    })?;
    file.sync_data().await.map_err(|error| {
        BackendError::Unavailable(format!("sync {}: {error}", config.file_path.display()))
    })?;
    Ok(())
}

/// Ensure the directory containing `path` exists; creates intermediate
/// directories as needed.
pub async fn ensure_parent_dir(path: &Path) -> Result<(), BackendError> {
    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() {
            fs::create_dir_all(parent).await.map_err(|error| {
                BackendError::Unavailable(format!("create dir {}: {error}", parent.display()))
            })?;
        }
    }
    Ok(())
}

async fn maybe_rotate(config: &FileLogConfig) -> Result<(), BackendError> {
    let metadata = match fs::metadata(&config.file_path).await {
        Ok(meta) => meta,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(error) => {
            return Err(BackendError::Unavailable(format!(
                "stat {}: {error}",
                config.file_path.display()
            )));
        }
    };

    if metadata.len() < config.max_size_bytes {
        return Ok(());
    }

    rotate(&config.file_path).await
}

/// Rotate `events.jsonl` -> `events.jsonl.1`, shifting prior rotations and
/// dropping any beyond [`RETAINED_ROTATIONS`].
pub async fn rotate(path: &Path) -> Result<(), BackendError> {
    // Drop the oldest retained slot first to free the filename for the shift.
    let oldest = rotated_path(path, RETAINED_ROTATIONS);
    if fs::metadata(&oldest).await.is_ok() {
        if let Err(error) = fs::remove_file(&oldest).await {
            if error.kind() != std::io::ErrorKind::NotFound {
                return Err(BackendError::Unavailable(format!(
                    "remove {}: {error}",
                    oldest.display()
                )));
            }
        }
    }

    // Shift events.jsonl.{N-1} -> events.jsonl.{N} for N = RETAINED..2.
    for n in (2..=RETAINED_ROTATIONS).rev() {
        let from = rotated_path(path, n - 1);
        let to = rotated_path(path, n);
        if fs::metadata(&from).await.is_ok() {
            fs::rename(&from, &to).await.map_err(|error| {
                BackendError::Unavailable(format!(
                    "rotate {} -> {}: {error}",
                    from.display(),
                    to.display()
                ))
            })?;
        }
    }

    // Finally events.jsonl -> events.jsonl.1.
    let one = rotated_path(path, 1);
    fs::rename(path, &one).await.map_err(|error| {
        BackendError::Unavailable(format!(
            "rotate {} -> {}: {error}",
            path.display(),
            one.display()
        ))
    })?;
    Ok(())
}

fn rotated_path(path: &Path, n: usize) -> PathBuf {
    let mut s = path.as_os_str().to_owned();
    s.push(format!(".{n}"));
    PathBuf::from(s)
}
