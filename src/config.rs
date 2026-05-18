//! Environment-driven configuration for the file-backed log storage plugin.

use std::path::PathBuf;

use anyhow::{Context, Result};

/// Default rotation threshold: 100 MiB.
pub const DEFAULT_MAX_SIZE_BYTES: u64 = 104_857_600;

/// Default in-memory line buffer for batch writes.
pub const DEFAULT_BUFFER_LINES: usize = 64;

/// Number of rotated files we keep (`events.jsonl.1` ... `events.jsonl.5`).
pub const RETAINED_ROTATIONS: usize = 5;

/// Runtime configuration for [`crate::backend::FileLogStorageBackend`].
#[derive(Debug, Clone)]
pub struct FileLogConfig {
    /// Absolute path of the JSONL log file.
    pub file_path: PathBuf,

    /// Soft cap. When `store()` would push the file past this size, the
    /// backend rotates `events.jsonl` -> `events.jsonl.1` (and shifts older
    /// rotations up to [`RETAINED_ROTATIONS`]).
    pub max_size_bytes: u64,

    /// Batch buffer hint. The backend currently writes each `store()` call
    /// in a single append; this knob exists so future buffering work has a
    /// configuration knob without breaking compatibility.
    pub buffer_lines: usize,
}

impl FileLogConfig {
    /// Load configuration from environment variables, falling back to a
    /// project-relative default path of `<cwd>/.animus/logs/events.jsonl`.
    pub fn from_env() -> Result<Self> {
        let file_path = match std::env::var("ANIMUS_LOG_FILE_PATH") {
            Ok(raw) if !raw.is_empty() => PathBuf::from(raw),
            _ => default_file_path()?,
        };

        let max_size_bytes = match std::env::var("ANIMUS_LOG_FILE_MAX_SIZE_BYTES") {
            Ok(raw) => raw
                .parse::<u64>()
                .with_context(|| format!("invalid ANIMUS_LOG_FILE_MAX_SIZE_BYTES: {raw:?}"))?
                .max(1024),
            Err(_) => DEFAULT_MAX_SIZE_BYTES,
        };

        let buffer_lines = match std::env::var("ANIMUS_LOG_FILE_BUFFER_LINES") {
            Ok(raw) => raw
                .parse::<usize>()
                .with_context(|| format!("invalid ANIMUS_LOG_FILE_BUFFER_LINES: {raw:?}"))?
                .max(1),
            Err(_) => DEFAULT_BUFFER_LINES,
        };

        Ok(Self {
            file_path,
            max_size_bytes,
            buffer_lines,
        })
    }

    /// Construct a config pinned to a custom path. Useful for tests and
    /// in-process embedders.
    pub fn for_path(file_path: PathBuf) -> Self {
        Self {
            file_path,
            max_size_bytes: DEFAULT_MAX_SIZE_BYTES,
            buffer_lines: DEFAULT_BUFFER_LINES,
        }
    }

    /// Variant of [`Self::for_path`] with a custom rotation threshold.
    pub fn for_path_with_max_size(file_path: PathBuf, max_size_bytes: u64) -> Self {
        Self {
            file_path,
            max_size_bytes,
            buffer_lines: DEFAULT_BUFFER_LINES,
        }
    }
}

fn default_file_path() -> Result<PathBuf> {
    let cwd = std::env::current_dir().context("resolving current directory")?;
    Ok(cwd.join(".animus").join("logs").join("events.jsonl"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_when_env_unset() {
        std::env::remove_var("ANIMUS_LOG_FILE_PATH");
        std::env::remove_var("ANIMUS_LOG_FILE_MAX_SIZE_BYTES");
        std::env::remove_var("ANIMUS_LOG_FILE_BUFFER_LINES");
        let config = FileLogConfig::from_env().expect("default config");
        assert!(config.file_path.ends_with(".animus/logs/events.jsonl"));
        assert_eq!(config.max_size_bytes, DEFAULT_MAX_SIZE_BYTES);
        assert_eq!(config.buffer_lines, DEFAULT_BUFFER_LINES);
    }
}
