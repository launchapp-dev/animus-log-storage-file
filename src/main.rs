use animus_log_storage_file::backend::FileLogStorageBackend;
use animus_log_storage_file::config::FileLogConfig;
use animus_log_storage_protocol::PLUGIN_KIND_LOG_STORAGE_BACKEND;
use animus_plugin_protocol::PluginInfo;
use animus_plugin_runtime::log_storage_backend_main;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    emit_manifest_if_requested();

    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .with_writer(std::io::stderr)
        .init();

    let config = FileLogConfig::from_env()?;
    let backend = FileLogStorageBackend::new(config);

    let info = PluginInfo {
        name: env!("CARGO_PKG_NAME").into(),
        version: env!("CARGO_PKG_VERSION").into(),
        plugin_kind: PLUGIN_KIND_LOG_STORAGE_BACKEND.into(),
        description: Some(env!("CARGO_PKG_DESCRIPTION").into()),
    };

    log_storage_backend_main(info, backend).await
}

fn emit_manifest_if_requested() {
    if !std::env::args()
        .skip(1)
        .any(|arg| arg == "--manifest" || arg == "-m")
    {
        return;
    }

    let manifest = serde_json::json!({
        "name": env!("CARGO_PKG_NAME"),
        "version": env!("CARGO_PKG_VERSION"),
        "plugin_kind": "log_storage_backend",
        "description": env!("CARGO_PKG_DESCRIPTION"),
        "protocol_version": animus_plugin_protocol::PROTOCOL_VERSION,
        "capabilities": [
            "log_storage/store",
            "log_storage/schema",
            "log_storage/query",
            "log_storage/tail",
            "health/check"
        ],
        "env_required": [
            {
                "name": "ANIMUS_LOG_FILE_PATH",
                "description": "Override the JSONL log file path.",
                "required": false
            },
            {
                "name": "ANIMUS_LOG_FILE_MAX_SIZE_BYTES",
                "description": "Rotation threshold in bytes.",
                "required": false
            },
            {
                "name": "ANIMUS_LOG_FILE_BUFFER_LINES",
                "description": "Write buffer size for batches.",
                "required": false
            }
        ]
    });
    println!(
        "{}",
        serde_json::to_string(&manifest).expect("serialize manifest")
    );
    std::process::exit(0);
}
