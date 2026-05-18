# animus-log-storage-file

JSONL-file `LogStorageBackend` plugin for [Animus](https://github.com/launchapp-dev/animus-cli). Default reference implementation — preserves the existing `events.jsonl` behavior.

## What this is

`animus-log-storage-file` reads and writes log entries as newline-delimited JSON in a single file (default `<project_root>/.animus/logs/events.jsonl`). The Animus daemon emits log entries to this plugin; CLI commands like `animus output tail` read them back.

It is the lowest-common-denominator log backend — no external service, no schema migration, crash-safe by virtue of append-only line-oriented writes. Swap it out for a hosted backend (Loki, ClickHouse, Splunk) once you outgrow a single file.

## Operations

| Method | Behavior |
|---|---|
| `log_storage/store` | Append every entry as one JSON line. The whole batch is `fsync`'d once at end of call. |
| `log_storage/query` | Scan the file, deserialize each line, filter, return matches. |
| `log_storage/tail` | Like `query`, plus optional `follow=true` to keep the stream open and emit new entries as they are appended. |
| `log_storage/schema` | Capability declaration (see below). |
| `health/check` | Verifies the configured path is reachable for read + write. |

### Schema

```json
{
  "supports_query": true,
  "supports_tail": true,
  "supports_dedup": false,
  "supports_filtering": {
    "by_level": true,
    "by_source": true,
    "by_target": true,
    "by_time_range": true,
    "by_glob": true
  },
  "max_query_window": null,
  "retention_hint": null
}
```

### Filtering

`query` and `tail` accept the standard `LogFilter`:

| Field | Effect |
|---|---|
| `min_level` | Drop entries below this severity. |
| `source` | Exact match on the `source` field. |
| `source_name` | Exact match on the `source_name` field. |
| `target_glob` | Glob match on `target` (e.g. `plugin.animus-subject-*`). |
| `since` / `until` | RFC3339 time bounds (inclusive). |
| `limit` | Cap on the number of matches returned. |

## Configuration

| Env var | Default | Purpose |
|---|---|---|
| `ANIMUS_LOG_FILE_PATH` | `<cwd>/.animus/logs/events.jsonl` | Absolute path of the JSONL file. |
| `ANIMUS_LOG_FILE_MAX_SIZE_BYTES` | `104857600` (100 MiB) | Soft cap; the live file is rotated to `events.jsonl.1` once it crosses this threshold. Up to 5 rotations are retained. |
| `ANIMUS_LOG_FILE_BUFFER_LINES` | `64` | Write buffer hint for batched `store` calls. |
| `RUST_LOG` | _unset_ | Standard `tracing-subscriber` env filter. |

## Rotation

`events.jsonl` rotates to `events.jsonl.1` (shifting older rotations up to `events.jsonl.5`, dropping `.6+`) when the live file already exceeds `ANIMUS_LOG_FILE_MAX_SIZE_BYTES` at the start of a `store` call. Rotation is opportunistic: a single oversized batch can push the file past the cap, but the next `store` rotates before writing. Tail watchers handle rotation by seeing the underlying file shrink (the cursor resets to byte 0 automatically).

## Install (planned)

```bash
animus plugin install animus-log-storage-file
```

## Smoke test

```bash
cargo build --release
./target/release/animus-log-storage-file --manifest
```

The manifest output is a single line of JSON describing the plugin (name, version, kind, capabilities, protocol version).

To exercise the wire protocol end-to-end, pipe a JSON-RPC frame for `log_storage/store` into the binary; responses arrive on stdout. The contract tests in `tests/contract.rs` cover the in-process path.

## Design

- **Protocol:** [`animus-log-storage-protocol`](https://github.com/launchapp-dev/animus-protocol/tree/main/animus-log-storage-protocol)
- **Wire layer:** in-crate `stdio::log_storage_backend_main` (mirrors the trigger / subject runtime patterns)
- **Naming:** repo, crate, and binary all named `animus-log-storage-file`
- **Crash safety:** append-only, line-oriented writes. A partial line left behind by `kill -9` is skipped by the reader.
- **Watching:** the `tail(follow=true)` path uses the `notify` crate (inotify on Linux, FSEvents on macOS, ReadDirectoryChangesW on Windows).

## License

MIT — see [LICENSE](LICENSE).
