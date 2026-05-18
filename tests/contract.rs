//! Contract tests for the file-backed `LogStorageBackend` implementation.
//!
//! Each test builds a fresh tempdir, points a `FileLogStorageBackend` at a
//! JSONL file inside it, and exercises one trait method at a time. Tests
//! that need to observe live tailing drive `tail` with `follow=true` and
//! assert on the resulting stream with a short timeout to keep CI snappy.

use std::path::PathBuf;
use std::time::Duration;

use animus_log_storage_file::backend::FileLogStorageBackend;
use animus_log_storage_file::config::FileLogConfig;
use animus_log_storage_protocol::{LogEntry, LogLevel, LogQuery, LogSource, LogStorageBackend};
use animus_plugin_protocol::HealthStatus;
use chrono::{TimeZone, Utc};
use futures::StreamExt;
use serde_json::Value;
use tempfile::TempDir;

const TAIL_TIMEOUT: Duration = Duration::from_secs(3);

fn sample(id: &str, level: LogLevel, source: LogSource, target: &str) -> LogEntry {
    LogEntry {
        id: id.into(),
        ts: Utc.with_ymd_and_hms(2026, 5, 17, 12, 0, 0).unwrap(),
        level,
        source,
        source_name: Some(format!("{}-name", target)),
        target: target.into(),
        message: format!("entry {id}"),
        fields: Value::Null,
    }
}

fn at(id: &str, level: LogLevel, target: &str, secs: i64) -> LogEntry {
    LogEntry {
        id: id.into(),
        ts: Utc.timestamp_opt(secs, 0).unwrap(),
        level,
        source: LogSource::Plugin,
        source_name: Some("test".into()),
        target: target.into(),
        message: format!("entry {id}"),
        fields: Value::Null,
    }
}

fn temp_log() -> (TempDir, PathBuf) {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("events.jsonl");
    (dir, path)
}

#[tokio::test]
async fn store_appends_entries_to_file() {
    let (_dir, path) = temp_log();
    let backend = FileLogStorageBackend::new(FileLogConfig::for_path(path.clone()));
    backend
        .store(vec![
            sample("a", LogLevel::Info, LogSource::Plugin, "plugin.x"),
            sample("b", LogLevel::Info, LogSource::Plugin, "plugin.y"),
        ])
        .await
        .expect("store");
    let contents = std::fs::read_to_string(&path).expect("read");
    let lines: Vec<&str> = contents.lines().collect();
    assert_eq!(lines.len(), 2);
    assert!(lines[0].contains("\"a\""));
    assert!(lines[1].contains("\"b\""));
}

#[tokio::test]
async fn store_creates_file_if_missing() {
    let (_dir, path) = temp_log();
    assert!(!path.exists());
    let backend = FileLogStorageBackend::new(FileLogConfig::for_path(path.clone()));
    backend
        .store(vec![sample(
            "a",
            LogLevel::Info,
            LogSource::Plugin,
            "plugin.x",
        )])
        .await
        .expect("store");
    assert!(path.exists());
}

#[tokio::test]
async fn store_creates_parent_dir_if_missing() {
    let dir = tempfile::tempdir().expect("tempdir");
    let nested = dir
        .path()
        .join("nested")
        .join("deeper")
        .join("events.jsonl");
    assert!(!nested.parent().unwrap().exists());
    let backend = FileLogStorageBackend::new(FileLogConfig::for_path(nested.clone()));
    backend
        .store(vec![sample(
            "a",
            LogLevel::Info,
            LogSource::Plugin,
            "plugin.x",
        )])
        .await
        .expect("store");
    assert!(nested.exists());
}

#[tokio::test]
async fn query_returns_all_when_no_filter() {
    let (_dir, path) = temp_log();
    let backend = FileLogStorageBackend::new(FileLogConfig::for_path(path));
    backend
        .store(vec![
            sample("a", LogLevel::Info, LogSource::Plugin, "plugin.x"),
            sample("b", LogLevel::Warn, LogSource::Plugin, "plugin.y"),
            sample("c", LogLevel::Error, LogSource::Plugin, "plugin.z"),
        ])
        .await
        .expect("store");
    let result = backend.query(LogQuery::default()).await.expect("query");
    assert_eq!(result.entries.len(), 3);
    assert!(result.next_cursor.is_none());
    assert_eq!(result.entries[0].id, "a");
    assert_eq!(result.entries[2].id, "c");
}

#[tokio::test]
async fn query_filters_by_min_level() {
    let (_dir, path) = temp_log();
    let backend = FileLogStorageBackend::new(FileLogConfig::for_path(path));
    backend
        .store(vec![
            sample("a", LogLevel::Debug, LogSource::Plugin, "plugin.x"),
            sample("b", LogLevel::Info, LogSource::Plugin, "plugin.y"),
            sample("c", LogLevel::Warn, LogSource::Plugin, "plugin.z"),
            sample("d", LogLevel::Error, LogSource::Plugin, "plugin.q"),
        ])
        .await
        .expect("store");
    let result = backend
        .query(LogQuery {
            min_level: Some(LogLevel::Warn),
            ..LogQuery::default()
        })
        .await
        .expect("query");
    assert_eq!(result.entries.len(), 2);
    assert!(result.entries.iter().all(|e| e.level >= LogLevel::Warn));
}

#[tokio::test]
async fn query_filters_by_source() {
    let (_dir, path) = temp_log();
    let backend = FileLogStorageBackend::new(FileLogConfig::for_path(path));
    backend
        .store(vec![
            sample("a", LogLevel::Info, LogSource::Daemon, "plugin.x"),
            sample("b", LogLevel::Info, LogSource::Plugin, "plugin.y"),
            sample("c", LogLevel::Info, LogSource::Daemon, "plugin.z"),
        ])
        .await
        .expect("store");
    let result = backend
        .query(LogQuery {
            source: Some(LogSource::Plugin),
            ..LogQuery::default()
        })
        .await
        .expect("query");
    assert_eq!(result.entries.len(), 1);
    assert_eq!(result.entries[0].id, "b");
}

#[tokio::test]
async fn query_filters_by_target_glob() {
    let (_dir, path) = temp_log();
    let backend = FileLogStorageBackend::new(FileLogConfig::for_path(path));
    backend
        .store(vec![
            sample(
                "a",
                LogLevel::Info,
                LogSource::Plugin,
                "plugin.animus-subject-linear",
            ),
            sample(
                "b",
                LogLevel::Info,
                LogSource::Plugin,
                "plugin.animus-subject-jira",
            ),
            sample(
                "c",
                LogLevel::Info,
                LogSource::Plugin,
                "plugin.animus-trigger-webhook",
            ),
            sample("d", LogLevel::Info, LogSource::Daemon, "daemon.scheduler"),
        ])
        .await
        .expect("store");
    let result = backend
        .query(LogQuery {
            target_glob: Some("plugin.animus-subject-*".into()),
            ..LogQuery::default()
        })
        .await
        .expect("query");
    assert_eq!(result.entries.len(), 2);
    assert!(result.entries.iter().any(|e| e.id == "a"));
    assert!(result.entries.iter().any(|e| e.id == "b"));
}

#[tokio::test]
async fn query_filters_by_time_range() {
    let (_dir, path) = temp_log();
    let backend = FileLogStorageBackend::new(FileLogConfig::for_path(path));
    backend
        .store(vec![
            at("a", LogLevel::Info, "plugin.x", 1_000_000_000),
            at("b", LogLevel::Info, "plugin.y", 1_000_000_100),
            at("c", LogLevel::Info, "plugin.z", 1_000_000_200),
        ])
        .await
        .expect("store");
    let result = backend
        .query(LogQuery {
            since: Some(Utc.timestamp_opt(1_000_000_050, 0).unwrap()),
            until: Some(Utc.timestamp_opt(1_000_000_150, 0).unwrap()),
            ..LogQuery::default()
        })
        .await
        .expect("query");
    assert_eq!(result.entries.len(), 1);
    assert_eq!(result.entries[0].id, "b");
}

#[tokio::test]
async fn query_respects_limit() {
    let (_dir, path) = temp_log();
    let backend = FileLogStorageBackend::new(FileLogConfig::for_path(path));
    let entries: Vec<LogEntry> = (0..10)
        .map(|i| {
            sample(
                &format!("e{i}"),
                LogLevel::Info,
                LogSource::Plugin,
                "plugin.x",
            )
        })
        .collect();
    backend.store(entries).await.expect("store");
    let result = backend
        .query(LogQuery {
            limit: Some(3),
            ..LogQuery::default()
        })
        .await
        .expect("query");
    assert_eq!(result.entries.len(), 3);
    assert_eq!(result.entries[0].id, "e0");
    assert_eq!(result.entries[2].id, "e2");
}

#[tokio::test]
async fn tail_emits_new_entries_after_subscribe() {
    let (_dir, path) = temp_log();
    let backend = FileLogStorageBackend::new(FileLogConfig::for_path(path.clone()));
    // Seed one entry so the initial snapshot is non-empty.
    backend
        .store(vec![sample(
            "seed",
            LogLevel::Info,
            LogSource::Plugin,
            "plugin.x",
        )])
        .await
        .expect("seed store");
    let mut stream = backend
        .tail(LogQuery {
            follow: true,
            ..LogQuery::default()
        })
        .await
        .expect("tail");

    // First we should see the seed entry from the initial snapshot.
    let first = tokio::time::timeout(TAIL_TIMEOUT, stream.next())
        .await
        .expect("first event")
        .expect("first some")
        .expect("first ok");
    assert_eq!(first.id, "seed");

    // Now write a new entry while the tail is subscribed.
    let backend_clone = backend;
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(100)).await;
        backend_clone
            .store(vec![sample(
                "after",
                LogLevel::Info,
                LogSource::Plugin,
                "plugin.x",
            )])
            .await
            .expect("post-subscribe store");
    });

    let next = tokio::time::timeout(TAIL_TIMEOUT, stream.next())
        .await
        .expect("post-subscribe event")
        .expect("post-subscribe some")
        .expect("post-subscribe ok");
    assert_eq!(next.id, "after");
}

#[tokio::test]
async fn rotation_triggers_after_max_size() {
    let (_dir, path) = temp_log();
    // Tiny cap so the next store after the first batch rotates.
    let config = FileLogConfig::for_path_with_max_size(path.clone(), 256);
    let backend = FileLogStorageBackend::new(config);
    let bulk: Vec<LogEntry> = (0..10)
        .map(|i| {
            sample(
                &format!("a{i}"),
                LogLevel::Info,
                LogSource::Plugin,
                "plugin.x",
            )
        })
        .collect();
    backend.store(bulk).await.expect("first store");

    let size = std::fs::metadata(&path).expect("metadata").len();
    assert!(size > 256, "first batch must overflow the cap");

    backend
        .store(vec![sample(
            "post",
            LogLevel::Info,
            LogSource::Plugin,
            "plugin.x",
        )])
        .await
        .expect("post-rotation store");

    let mut rotated = path.as_os_str().to_owned();
    rotated.push(".1");
    let rotated = PathBuf::from(rotated);
    assert!(rotated.exists(), "rotated file should exist");

    let live = std::fs::read_to_string(&path).expect("read live");
    let lines: Vec<&str> = live.lines().collect();
    assert_eq!(lines.len(), 1);
    assert!(lines[0].contains("\"post\""));
}

#[tokio::test]
async fn health_unhealthy_when_directory_not_writable() {
    let bogus = PathBuf::from("/dev/null/animus-log-storage-file-bogus/events.jsonl");
    let backend = FileLogStorageBackend::new(FileLogConfig::for_path(bogus));
    let health = backend.health().await.expect("health");
    assert_eq!(health.status, HealthStatus::Unhealthy);
}

#[tokio::test]
async fn schema_advertises_expected_capabilities() {
    let (_dir, path) = temp_log();
    let backend = FileLogStorageBackend::new(FileLogConfig::for_path(path));
    let schema = backend.schema();
    assert!(schema.supports_query);
    assert!(schema.supports_tail);
    assert!(!schema.supports_dedup);
    assert!(schema.supports_filtering.by_level);
    assert!(schema.supports_filtering.by_source);
    assert!(schema.supports_filtering.by_target);
    assert!(schema.supports_filtering.by_time_range);
    assert!(schema.supports_filtering.by_glob);
}
