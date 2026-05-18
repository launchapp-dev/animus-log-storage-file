//! Library surface for the `animus-log-storage-file` plugin.
//!
//! The binary entrypoint lives in `src/main.rs`. The modules below are
//! exposed so integration tests (and downstream embedders that want to wire
//! the backend without spawning a subprocess) can reach the
//! [`LogStorageBackend`](animus_log_storage_protocol::LogStorageBackend)
//! implementation directly.

pub mod backend;
pub mod config;
pub mod reader;
pub mod watcher;
pub mod writer;
