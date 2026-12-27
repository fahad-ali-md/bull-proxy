//! SQLite persistence: connections, custom providers, combos, sessions, usage.
use crate::providers::{Format, Provider};
use rusqlite::{params, Connection, OptionalExtension};
use serde_json::{json, Value};
use std::sync::Mutex;

pub struct Db(Mutex<Connection>);

/// `(provider, name, key, priority, enabled)`.
pub type SavedKey = (String, String, String, i64, bool);

#[derive(Clone)]
/// What the request log keeps beyond token counts.
#[derive(Default)]
pub struct Extra {
    pub latency_ms: u64,
    pub error: Option<String>,
    /// Not the first choice of the route.
    pub fallback: bool,
    /// USD, when the provider publishes a price.
    pub cost: Option<f64>,
}

pub struct Account {
    pub id: i64,
    pub api_key: String,
}

const SCHEMA: &str = "
PRAGMA journal_mode=WAL;
CREATE TABLE IF NOT EXISTS connections(id INTEGER PRIMARY KEY, provider TEXT NOT NULL, name TEXT NOT NULL DEFAULT '', api_key TEXT NOT NULL, priority INTEGER NOT NULL DEFAULT 100, enabled INTEGER NOT NULL DEFAULT 1);
CREATE TABLE IF NOT EXISTS providers(id TEXT PRIMARY KEY, format TEXT NOT NULL, url TEXT NOT NULL, no_auth INTEGER NOT NULL DEFAULT 0);
CREATE TABLE IF NOT EXISTS settings(id INTEGER PRIMARY KEY CHECK(id=1), json TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS combos(name TEXT PRIMARY KEY, models TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS sessions(id TEXT PRIMARY KEY, messages TEXT NOT NULL, updated INTEGER NOT NULL DEFAULT (unixepoch()));
CREATE TABLE IF NOT EXISTS mcp(name TEXT PRIMARY KEY, config TEXT NOT NULL, enabled INTEGER NOT NULL DEFAULT 1);
CREATE TABLE IF NOT EXISTS usage(id INTEGER PRIMARY KEY, ts INTEGER NOT NULL DEFAULT (unixepoch()), provider TEXT, model TEXT, connection_id INTEGER, input_tokens INTEGER, output_tokens INTEGER, status TEXT);
";

type R<T> = rusqlite::Result<T>;

/// Columns added after the first release; `CREATE TABLE IF NOT EXISTS` leaves old tables as they are.
fn migrate(c: &Connection) -> R<()> {
    let have: Vec<String> = c.prepare("SELECT name FROM pragma_table_info('usage')")?.query_map([], |r| r.get(0))?.collect::<R<_>>()?;
    for (name, kind) in [("latency_ms", "INTEGER"), ("error", "TEXT"), ("fallback", "INTEGER"), ("cost", "REAL")] {
        if !have.iter().any(|h| h == name) {
            c.execute(&format!("ALTER TABLE usage ADD COLUMN {name} {kind}"), [])?;
        }
    }
    Ok(())
}

impl Db {
    pub fn open(path: &str) -> R<Self> {
        let c = Connection::open(path)?;
        c.execute_batch(SCHEMA)?;
        migrate(&c)?;
        Ok(Db(Mutex::new(c)))
    }

    fn c(&self) -> std::sync::MutexGuard<'_, Connection> {
        self.0.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// `(name, config, enabled)` for every MCP server.
    pub fn mcp_servers(&self) -> R<Vec<(String, crate::mcp::Config, bool)>> {
        let c = self.c();
        let mut s = c.prepare("SELECT name,config,enabled FROM mcp ORDER BY name")?;
        let rows = s.query_map([], |r| Ok((r.get(0)?, serde_json::from_str(&r.get::<_, String>(1)?).unwrap_or_default(), r.get(2)?)))?;
        rows.collect()
    }

    pub fn put_mcp(&self, name: &str, config: &crate::mcp::Config) -> R<()> {
        let json = serde_json::to_string(config).unwrap_or_default();
        self.c().execute("INSERT INTO mcp(name,config) VALUES(?1,?2) ON CONFLICT(name) DO UPDATE SET config=?2, enabled=1", [name, &json])?;
        Ok(())
    }

    pub fn enable_mcp(&self, name: &str, enabled: bool) -> R<bool> {
        Ok(self.c().execute("UPDATE mcp SET enabled=?2 WHERE name=?1", params![name, enabled])? > 0)
    }

    pub fn delete_mcp(&self, name: &str) -> R<bool> {
        Ok(self.c().execute("DELETE FROM mcp WHERE name=?1", [name])? > 0)
    }

    pub fn settings(&self) -> crate::savers::Settings {
        self.c()
            .query_row("SELECT json FROM settings WHERE id=1", [], |r| r.get::<_, String>(0))
            .ok()
            .and_then(|s| serde_json::from_str(&s).ok())
            .unwrap_or_default()
    }

    pub fn put_settings(&self, s: &crate::savers::Settings) -> R<()> {
        let json = serde_json::to_string(s).unwrap_or_default();
        self.c().execute("INSERT INTO settings(id,json) VALUES(1,?1) ON CONFLICT(id) DO UPDATE SET json=?1", [json])?;
        Ok(())
    }

    /// `(provider, key)` of one saved connection.
    pub fn connection(&self, id: i64) -> R<Option<(String, String)>> {
        self.c().query_row("SELECT provider,api_key FROM connections WHERE id=?1", [id], |r| Ok((r.get(0)?, r.get(1)?))).optional()
    }

    /// `(provider, name, key, priority, enabled)` for every connection, for export.
    pub fn all_connections(&self) -> R<Vec<SavedKey>> {
        let c = self.c();
        let mut s = c.prepare("SELECT provider,name,api_key,priority,enabled FROM connections ORDER BY id")?;
        let rows = s.query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)))?;
        rows.collect()
    }

    pub fn accounts(&self, provider: &str) -> R<Vec<Account>> {
        let c = self.c();
        let mut s = c.prepare("SELECT id, api_key FROM connections WHERE provider=?1 AND enabled=1 ORDER BY priority, id")?;
        let rows = s.query_map([provider], |r| Ok(Account { id: r.get(0)?, api_key: r.get(1)? }))?;
        rows.collect()
    }

    pub fn add_connection(&self, provider: &str, name: &str, key: &str, priority: i64) -> R<i64> {
        let c = self.c();
        c.execute("INSERT INTO connections(provider,name,api_key,priority) VALUES(?1,?2,?3,?4)", params![provider, name, key, priority])?;
        Ok(c.last_insert_rowid())
    }

    /// Keys are masked; the full value never leaves the database through the API.
    pub fn list_connections(&self) -> R<Value> {
        let c = self.c();
        let mut s = c.prepare("SELECT id,provider,name,api_key,priority,enabled FROM connections ORDER BY provider,priority,id")?;
        let rows = s.query_map([], |r| {
            let key: String = r.get(3)?;
            let tail: String = key.chars().rev().take(4).collect::<Vec<_>>().into_iter().rev().collect();
            let masked = if key.chars().count() > 8 { format!("…{tail}") } else { "…".into() };
            Ok(json!({"id": r.get::<_, i64>(0)?, "provider": r.get::<_, String>(1)?, "name": r.get::<_, String>(2)?,
                "key": masked, "priority": r.get::<_, i64>(4)?, "enabled": r.get::<_, bool>(5)?}))
        })?;
        Ok(Value::Array(rows.collect::<R<_>>()?))
    }

    pub fn set_enabled(&self, id: i64, enabled: bool) -> R<bool> {
        Ok(self.c().execute("UPDATE connections SET enabled=?2 WHERE id=?1", params![id, enabled])? > 0)
    }

    pub fn delete_connection(&self, id: i64) -> R<bool> {
        Ok(self.c().execute("DELETE FROM connections WHERE id=?1", [id])? > 0)
    }

    pub fn put_provider(&self, id: &str, format: Format, url: &str, no_auth: bool) -> R<()> {
        let f = serde_json::to_value(format).ok().and_then(|v| v.as_str().map(String::from)).unwrap_or_default();
        self.c().execute("INSERT OR REPLACE INTO providers(id,format,url,no_auth) VALUES(?1,?2,?3,?4)", params![id, f, url, no_auth])?;
        Ok(())
    }

    pub fn custom_providers(&self) -> R<Vec<Provider>> {
        let c = self.c();
        let mut s = c.prepare("SELECT id,format,url,no_auth FROM providers")?;
        let rows = s.query_map([], |r| {
            let f: String = r.get(1)?;
            Ok(Provider {
                id: r.get(0)?,
                format: serde_json::from_value(Value::String(f)).unwrap_or(Format::Openai),
                url: r.get(2)?,
                no_auth: r.get(3)?,
                stream_usage: false,
                models: vec![],
            })
        })?;
        rows.collect()
    }

    pub fn delete_provider(&self, id: &str) -> R<bool> {
        Ok(self.c().execute("DELETE FROM providers WHERE id=?1", [id])? > 0)
    }

    pub fn put_combo(&self, name: &str, models: &[String]) -> R<()> {
        self.c().execute("INSERT OR REPLACE INTO combos(name,models) VALUES(?1,?2)", params![name, json!(models).to_string()])?;
        Ok(())
    }

    pub fn combo(&self, name: &str) -> R<Option<Vec<String>>> {
        let s: Option<String> = self.c().query_row("SELECT models FROM combos WHERE name=?1", [name], |r| r.get(0)).optional()?;
        Ok(s.and_then(|s| serde_json::from_str(&s).ok()))
    }

    pub fn combos(&self) -> R<Vec<(String, Vec<String>)>> {
        let c = self.c();
        let mut s = c.prepare("SELECT name,models FROM combos ORDER BY name")?;
        let rows = s.query_map([], |r| Ok((r.get::<_, String>(0)?, serde_json::from_str(&r.get::<_, String>(1)?).unwrap_or_default())))?;
        rows.collect()
    }

    pub fn delete_combo(&self, name: &str) -> R<bool> {
        Ok(self.c().execute("DELETE FROM combos WHERE name=?1", [name])? > 0)
    }

    pub fn session(&self, id: &str) -> R<Vec<Value>> {
        let s: Option<String> = self.c().query_row("SELECT messages FROM sessions WHERE id=?1", [id], |r| r.get(0)).optional()?;
        Ok(s.and_then(|s| serde_json::from_str(&s).ok()).unwrap_or_default())
    }

    pub fn sessions(&self) -> R<Value> {
        let c = self.c();
        let mut s = c.prepare("SELECT id,updated,json_array_length(messages) FROM sessions ORDER BY updated DESC LIMIT 200")?;
        let rows = s.query_map([], |r| Ok(json!({"id": r.get::<_, String>(0)?, "updated": r.get::<_, i64>(1)?, "messages": r.get::<_, i64>(2)?})))?;
        Ok(Value::Array(rows.collect::<R<_>>()?))
    }

    pub fn save_session(&self, id: &str, messages: &[Value]) -> R<()> {
        self.c().execute(
            "INSERT OR REPLACE INTO sessions(id,messages,updated) VALUES(?1,?2,unixepoch())",
            params![id, Value::Array(messages.to_vec()).to_string()],
        )?;
        Ok(())
    }

    pub fn delete_session(&self, id: &str) -> R<bool> {
        Ok(self.c().execute("DELETE FROM sessions WHERE id=?1", [id])? > 0)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn record(&self, provider: &str, model: &str, conn: i64, input: u64, output: u64, status: &str, extra: Extra) {
        let r = self.c().execute(
            "INSERT INTO usage(provider,model,connection_id,input_tokens,output_tokens,status,latency_ms,error,fallback,cost) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10)",
            params![provider, model, conn, input as i64, output as i64, status, extra.latency_ms as i64, extra.error, extra.fallback, extra.cost],
        );
        if let Err(e) = r {
            eprintln!("usage write failed: {e}");
        }
    }

    /// USD spent since midnight UTC, and how many successful calls had no price.
    pub fn spend_today(&self) -> (f64, u64) {
        self.c()
            .query_row(
                "SELECT COALESCE(SUM(cost),0), COALESCE(SUM(cost IS NULL),0) FROM usage WHERE status='ok' AND ts >= unixepoch()/86400*86400",
                [],
                |r| Ok((r.get::<_, f64>(0)?, r.get::<_, i64>(1)? as u64)),
            )
            .unwrap_or_default()
    }

    /// Upstream requests and tokens used since midnight UTC.
    pub fn usage_today(&self) -> R<(u64, u64)> {
        self.c().query_row(
            "SELECT COUNT(*), COALESCE(SUM(input_tokens+output_tokens),0) FROM usage WHERE ts >= unixepoch()/86400*86400 AND status != 'cached'",
            [],
            |r| Ok((r.get::<_, i64>(0)? as u64, r.get::<_, i64>(1)? as u64)),
        )
    }

    /// Average latency by `provider/model` over the latest successful calls.
    pub fn latencies(&self) -> R<std::collections::HashMap<String, u64>> {
        let c = self.c();
        let mut s = c.prepare("SELECT provider || '/' || model, CAST(AVG(latency_ms) AS INTEGER) FROM (SELECT provider,model,latency_ms FROM usage WHERE status='ok' AND latency_ms IS NOT NULL ORDER BY id DESC LIMIT 500) GROUP BY 1")?;
        let rows = s.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)? as u64)))?;
        rows.collect()
    }
    pub fn usage_recent(&self) -> R<Value> {
        let c = self.c();
        let mut s = c.prepare("SELECT ts,provider,model,status,input_tokens,output_tokens,latency_ms,error,fallback FROM usage ORDER BY id DESC LIMIT 500")?;
        let rows = s.query_map([], |r| {
            Ok(json!({"ts": r.get::<_, i64>(0)?, "provider": r.get::<_, String>(1)?, "model": r.get::<_, String>(2)?,
                "status": r.get::<_, String>(3)?, "input_tokens": r.get::<_, i64>(4)?, "output_tokens": r.get::<_, i64>(5)?,
                "latency_ms": r.get::<_, Option<i64>>(6)?, "error": r.get::<_, Option<String>>(7)?, "fallback": r.get::<_, Option<bool>>(8)?}))
        })?;
        Ok(Value::Array(rows.collect::<R<_>>()?))
    }

    /// Requests per UTC day for the last 14 days that had any.
    pub fn usage_daily(&self) -> R<Value> {
        let c = self.c();
        let mut s = c.prepare("SELECT ts/86400*86400,COUNT(*),SUM(status='failed') FROM usage WHERE ts > unixepoch()-14*86400 GROUP BY 1 ORDER BY 1")?;
        let rows = s.query_map([], |r| Ok(json!({"day": r.get::<_, i64>(0)?, "requests": r.get::<_, i64>(1)?, "failed": r.get::<_, i64>(2)?})))?;
        Ok(Value::Array(rows.collect::<R<_>>()?))
    }

    pub fn usage_summary(&self) -> R<Value> {
        let c = self.c();
        let mut s = c.prepare("SELECT provider,model,status,COUNT(*),SUM(input_tokens),SUM(output_tokens) FROM usage GROUP BY 1,2,3 ORDER BY 1,2,3")?;
        let rows = s.query_map([], |r| {
            Ok(json!({"provider": r.get::<_, String>(0)?, "model": r.get::<_, String>(1)?, "status": r.get::<_, String>(2)?,
                "requests": r.get::<_, i64>(3)?, "input_tokens": r.get::<_, i64>(4)?, "output_tokens": r.get::<_, i64>(5)?}))
        })?;
        Ok(Value::Array(rows.collect::<R<_>>()?))
    }
}
