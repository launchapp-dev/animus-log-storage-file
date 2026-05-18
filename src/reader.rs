//! JSONL stream parser + filter logic shared by `query` and `tail`.
//!
//! `read_matching` scans the file from start to EOF and returns every entry
//! that passes the supplied filter, capped by `filter.limit`. Partial /
//! malformed lines are skipped — the file is append-only so the only way to
//! get a partial line is a `kill -9` mid-write, which the JSONL contract
//! treats as "ignore the half-written tail".
//!
//! `CompiledFilter::matches` is the in-memory match helper used both by the
//! on-disk scan and by the live tail watcher.

use std::path::Path;

use animus_log_storage_protocol::{BackendError, LogEntry, LogQuery};
use tokio::fs::File;
use tokio::io::{AsyncBufReadExt, BufReader};

/// Read every line of the file at `path`, apply `filter`, return matches in
/// order. Returns an empty vec when the file does not exist (the JSONL log
/// is created lazily on first write).
pub async fn read_matching(path: &Path, filter: &LogQuery) -> Result<Vec<LogEntry>, BackendError> {
    let file = match File::open(path).await {
        Ok(file) => file,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => {
            return Err(BackendError::Unavailable(format!(
                "open {}: {error}",
                path.display()
            )));
        }
    };

    let mut reader = BufReader::new(file);
    let mut line = String::new();
    let limit = filter.limit.unwrap_or(usize::MAX);
    let mut matches: Vec<LogEntry> = Vec::new();
    let compiled = CompiledFilter::compile(filter)?;

    loop {
        line.clear();
        let bytes = reader.read_line(&mut line).await.map_err(|error| {
            BackendError::Unavailable(format!("read {}: {error}", path.display()))
        })?;
        if bytes == 0 {
            break;
        }
        let trimmed = line.trim_end_matches(['\r', '\n']);
        if trimmed.is_empty() {
            continue;
        }
        let entry: LogEntry = match serde_json::from_str(trimmed) {
            Ok(entry) => entry,
            Err(_) => continue,
        };
        if compiled.matches(&entry) {
            matches.push(entry);
            if matches.len() >= limit {
                break;
            }
        }
    }

    Ok(matches)
}

/// Pre-compiled filter primitives. Compiling once and reusing avoids
/// recompiling the glob (and reparsing the filter struct) on every line.
pub struct CompiledFilter {
    inner: LogQuery,
    glob: Option<glob::Pattern>,
}

impl CompiledFilter {
    /// Compile the filter. Returns an error if `target_glob` is set to an
    /// unparseable glob pattern.
    pub fn compile(filter: &LogQuery) -> Result<Self, BackendError> {
        let glob = match filter.target_glob.as_deref() {
            Some(pattern) => Some(glob::Pattern::new(pattern).map_err(|error| {
                BackendError::InvalidRequest(format!("invalid target_glob {pattern:?}: {error}"))
            })?),
            None => None,
        };
        Ok(Self {
            inner: filter.clone(),
            glob,
        })
    }

    /// Whether `entry` satisfies every active predicate in this filter.
    pub fn matches(&self, entry: &LogEntry) -> bool {
        if let Some(min) = self.inner.min_level {
            if entry.level < min {
                return false;
            }
        }
        if let Some(source) = self.inner.source {
            if entry.source != source {
                return false;
            }
        }
        if let Some(name) = self.inner.source_name.as_deref() {
            match entry.source_name.as_deref() {
                Some(actual) if actual == name => {}
                _ => return false,
            }
        }
        if let Some(pat) = self.glob.as_ref() {
            if !pat.matches(&entry.target) {
                return false;
            }
        }
        if let Some(since) = self.inner.since {
            if entry.ts < since {
                return false;
            }
        }
        if let Some(until) = self.inner.until {
            if entry.ts >= until {
                // `until` is exclusive per the upstream `LogQuery` contract.
                return false;
            }
        }
        true
    }
}
