//! File-watch helper that powers `tail(follow=true)`.
//!
//! The watcher seeds the stream with whatever matches `query(filter)` finds
//! on disk at subscribe time, then registers a `notify` watcher on the parent
//! directory (so we keep getting events across rotation) and re-reads newly
//! appended lines on every modify event.
//!
//! Rotation handling: when the live file disappears and reappears (rename
//! during rotation) we reset the cursor and start reading from offset 0.

use std::path::{Path, PathBuf};

use animus_log_storage_protocol::{BackendError, LogEntry, LogQuery};
use futures::stream::{self, Stream, StreamExt};
use notify::{Event, EventKind, RecommendedWatcher, RecursiveMode, Watcher};
use tokio::fs::File;
use tokio::io::{AsyncBufReadExt, AsyncSeekExt, BufReader};
use tokio::sync::mpsc;

use crate::reader::{read_matching, CompiledFilter};

/// Inactivity poll between watch events. Keeps the stream responsive even
/// when the file system event arrives without an immediate flush.
const POLL_INTERVAL: std::time::Duration = std::time::Duration::from_millis(150);

/// Build a `Stream` that emits every existing-then-future matching entry.
///
/// The returned stream is `'static + Send` so it can be boxed into the
/// `LogStream` alias and handed to the plugin runtime.
pub async fn follow(
    path: PathBuf,
    filter: LogQuery,
) -> Result<impl Stream<Item = Result<LogEntry, BackendError>> + Send, BackendError> {
    // Snapshot the live-tail cursor BEFORE the initial scan: lines appended
    // while the scan runs are then re-read by the live stream (worst case a
    // duplicate emit) instead of being skipped entirely.
    let initial_offset = file_size(&path).await.unwrap_or(0);
    let initial = read_matching(&path, &filter).await?;
    let compiled = CompiledFilter::compile(&filter)?;

    let (tx, rx) = mpsc::channel::<notify::Result<Event>>(128);
    let watch_dir = match path.parent() {
        Some(dir) if !dir.as_os_str().is_empty() => dir.to_path_buf(),
        _ => PathBuf::from("."),
    };

    let tx_for_watcher = tx.clone();
    let mut watcher: RecommendedWatcher =
        notify::recommended_watcher(move |event: notify::Result<Event>| {
            // Lossy send — if the consumer is slow we just drop notifications.
            // The next read picks up the trailing bytes regardless.
            let _ = tx_for_watcher.blocking_send(event);
        })
        .map_err(|error| BackendError::Unavailable(format!("notify watcher: {error}")))?;

    watcher
        .watch(&watch_dir, RecursiveMode::NonRecursive)
        .map_err(|error| {
            BackendError::Unavailable(format!("watch {}: {error}", watch_dir.display()))
        })?;

    let state = TailState {
        path: path.clone(),
        offset: initial_offset,
        compiled,
        rx,
        _watcher: watcher,
    };

    let initial_stream = stream::iter(initial.into_iter().map(Ok::<LogEntry, BackendError>));
    let live_stream = stream::unfold(state, |mut state| async move {
        loop {
            // Wait briefly for a fs event. A timeout is treated as "still
            // pending"; we just loop back and wait again.
            let recv = tokio::time::timeout(POLL_INTERVAL, state.rx.recv()).await;
            let triggered = match recv {
                Ok(Some(Ok(event))) => Some(event.kind),
                Ok(Some(Err(_))) => Some(EventKind::Any),
                Ok(None) => return None,
                Err(_) => None,
            };

            if let Some(kind) = triggered {
                if matches!(kind, EventKind::Remove(_)) {
                    state.offset = 0;
                }
            }

            match read_new_lines(&mut state).await {
                Ok(entries) if !entries.is_empty() => {
                    let items: Vec<Result<LogEntry, BackendError>> =
                        entries.into_iter().map(Ok).collect();
                    return Some((stream::iter(items), state));
                }
                Ok(_) => {
                    if triggered.is_none() {
                        continue;
                    }
                }
                Err(error) => {
                    return Some((stream::iter(vec![Err(error)]), state));
                }
            }
        }
    })
    .flatten();

    Ok(initial_stream.chain(live_stream))
}

struct TailState {
    path: PathBuf,
    offset: u64,
    compiled: CompiledFilter,
    rx: mpsc::Receiver<notify::Result<Event>>,
    _watcher: RecommendedWatcher,
}

async fn read_new_lines(state: &mut TailState) -> Result<Vec<LogEntry>, BackendError> {
    let mut file = match File::open(&state.path).await {
        Ok(file) => file,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => {
            return Err(BackendError::Unavailable(format!(
                "open {}: {error}",
                state.path.display()
            )));
        }
    };

    let len = file
        .metadata()
        .await
        .map_err(|error| {
            BackendError::Unavailable(format!("metadata {}: {error}", state.path.display()))
        })?
        .len();

    if len < state.offset {
        state.offset = 0;
    }

    if len == state.offset {
        return Ok(Vec::new());
    }

    file.seek(std::io::SeekFrom::Start(state.offset))
        .await
        .map_err(|error| {
            BackendError::Unavailable(format!("seek {}: {error}", state.path.display()))
        })?;

    let mut reader = BufReader::new(file);
    let mut line = String::new();
    let mut matches = Vec::new();
    loop {
        line.clear();
        let bytes = reader.read_line(&mut line).await.map_err(|error| {
            BackendError::Unavailable(format!("read {}: {error}", state.path.display()))
        })?;
        if bytes == 0 {
            break;
        }
        if !line.ends_with('\n') {
            // Partial line — leave the cursor before it so the next pass
            // picks it up once the writer flushes the terminator.
            break;
        }
        state.offset += bytes as u64;
        let trimmed = line.trim_end_matches(['\r', '\n']);
        if trimmed.is_empty() {
            continue;
        }
        let entry: LogEntry = match serde_json::from_str(trimmed) {
            Ok(entry) => entry,
            Err(_) => continue,
        };
        if state.compiled.matches(&entry) {
            matches.push(entry);
        }
    }
    Ok(matches)
}

async fn file_size(path: &Path) -> Result<u64, BackendError> {
    match tokio::fs::metadata(path).await {
        Ok(meta) => Ok(meta.len()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(0),
        Err(error) => Err(BackendError::Unavailable(format!(
            "metadata {}: {error}",
            path.display()
        ))),
    }
}
