use bullproxy::{api, db::Db, random_hex};
use std::io::Write;
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use tokio::signal::unix::{signal, SignalKind};

/// `bullproxy health`: exit 0 if the local server answers. For container health checks,
/// where no shell or curl exists.
async fn health(port: u16) -> Result<(), Box<dyn std::error::Error>> {
    let client = reqwest::Client::builder().no_proxy().timeout(Duration::from_secs(3)).build()?;
    client.get(format!("http://127.0.0.1:{port}/health")).send().await?.error_for_status()?;
    Ok(())
}

/// `~/.bullproxy`. An install from before the rename keeps its keys and data.
fn default_dir(home: &Path) -> PathBuf {
    let (new, old) = (home.join(".bullproxy"), home.join(".9proxy-rs"));
    if new.exists() || !old.exists() {
        return new;
    }
    match std::fs::rename(&old, &new) {
        Ok(()) => new,
        Err(_) => old,
    }
}

/// Ctrl+C, or SIGTERM from `docker stop` and service managers.
async fn shutdown() {
    let mut term = signal(SignalKind::terminate()).expect("SIGTERM handler");
    tokio::select! {
        _ = tokio::signal::ctrl_c() => {}
        _ = term.recv() => {}
    }
}

/// Read a key file, creating it with owner-only permissions on first run.
fn key(path: &Path, prefix: &str) -> std::io::Result<String> {
    if let Ok(existing) = std::fs::read_to_string(path) {
        if !existing.trim().is_empty() {
            return Ok(existing.trim().to_string());
        }
    }
    let value = format!("{prefix}{}", random_hex(24));
    let mut f = std::fs::OpenOptions::new().write(true).create(true).truncate(true).mode(0o600).open(path)?;
    writeln!(f, "{value}")?;
    Ok(value)
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let port: u16 = std::env::var("PORT").ok().and_then(|p| p.parse().ok()).unwrap_or(20128);
    let command = std::env::args().nth(1);
    if command.as_deref() == Some("health") {
        return health(port).await;
    }
    let dir: PathBuf = match std::env::var_os("BULLPROXY_DATA") {
        Some(d) => d.into(),
        None => default_dir(Path::new(&std::env::var_os("HOME").unwrap_or_else(|| ".".into()))),
    };
    std::fs::DirBuilder::new().recursive(true).mode(0o700).create(&dir)?;
    let api_key = key(&dir.join("api.key"), "sk-bull-")?;
    let admin_key = key(&dir.join("admin.key"), "adm-bull-")?;
    // `bullproxy keys`: print both keys, for containers where the files are hard to reach.
    if command.as_deref() == Some("keys") {
        println!("admin key: {admin_key}\ngateway key: {api_key}");
        return Ok(());
    }
    if let Some(other) = command {
        return Err(format!("unknown command {other}; use health, keys, or nothing to run the server").into());
    }
    let db_path = dir.join("data.sqlite");
    // Create the database file private before SQLite opens it; WAL files copy its mode.
    std::fs::OpenOptions::new().append(true).create(true).mode(0o600).open(&db_path)?;
    std::fs::set_permissions(&db_path, std::fs::Permissions::from_mode(0o600))?;
    let db = Db::open(db_path.to_str().ok_or("data path is not UTF-8")?)?;

    // Local only unless told otherwise (containers need HOST=0.0.0.0).
    let host = std::env::var("HOST").unwrap_or_else(|_| "127.0.0.1".into());
    let listener = tokio::net::TcpListener::bind((host.as_str(), port)).await?;
    println!("Bull Proxy dashboard and API on http://{}\nkeys: {}/api.key and admin.key", listener.local_addr()?, dir.display());
    let app = Arc::new(api::App::new(db, api_key, admin_key));
    axum::serve(listener, api::router(app.clone())).with_graceful_shutdown(shutdown()).await?;
    app.mcp.close();
    Ok(())
}
