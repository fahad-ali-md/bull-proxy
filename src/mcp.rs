//! MCP gateway: one `/mcp` endpoint that merges the tools of several MCP servers,
//! named `server__tool`. Upstream servers speak Streamable HTTP or stdio, in either the
//! `initialize` era (up to 2025-11-25) or the stateless one (2026-07-28).
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{BTreeMap, HashMap};
use std::process::Stdio;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, ChildStdin, ChildStdout};

pub const MODERN: &str = "2026-07-28";
const LEGACY: &str = "2025-11-25";
pub const VERSIONS: [&str; 4] = [MODERN, LEGACY, "2025-06-18", "2025-03-26"];
const LIMIT: u64 = 8 * 1024 * 1024;
const LIST_TIMEOUT: Duration = Duration::from_secs(20);
const CALL_TIMEOUT: Duration = Duration::from_secs(120);

/// One upstream server: either `url` (HTTP) or `command` (a local process).
#[derive(Clone, Default, Serialize, Deserialize, PartialEq)]
#[serde(default, deny_unknown_fields)]
pub struct Config {
    pub url: String,
    pub headers: BTreeMap<String, String>,
    pub command: String,
    pub args: Vec<String>,
    pub env: BTreeMap<String, String>,
}

impl Config {
    pub fn check(&self) -> Result<(), &'static str> {
        let web = self.url.starts_with("http://") || self.url.starts_with("https://");
        match (self.url.is_empty(), self.command.trim().is_empty()) {
            (false, true) if web => Ok(()),
            (true, false) => Ok(()),
            _ => Err("give either an http(s) url or a command"),
        }
    }
}

/// `__` separates server from tool, so a server name must not contain or end with it.
pub fn valid_name(name: &str) -> bool {
    !name.is_empty() && name.len() <= 32 && !name.contains("__") && !name.ends_with('_')
        && name.chars().all(|c| c.is_ascii_alphanumeric() || "-_".contains(c))
}

/// A JSON-RPC error to hand back to the client.
pub struct Fail {
    pub code: i64,
    pub message: String,
}

fn fail(message: impl Into<String>) -> Fail {
    Fail { code: -32603, message: message.into() }
}

#[derive(Clone)]
struct Session {
    version: String,
    id: Option<String>,
}

struct Process {
    child: Child,
    stdin: ChildStdin,
    stdout: BufReader<ChildStdout>,
}

impl Drop for Process {
    fn drop(&mut self) {
        // Launchers such as `npx` start the real server as a grandchild: signal the group.
        if let Some(pid) = self.child.id() {
            let _ = std::process::Command::new("kill").args(["-TERM", &format!("-{pid}")]).stderr(Stdio::null()).status();
        }
    }
}

struct Link {
    config: Config,
    session: tokio::sync::Mutex<Option<Session>>,
    process: tokio::sync::Mutex<Option<(Session, Process)>>,
}

#[derive(Default)]
pub struct Gateway {
    links: Mutex<HashMap<String, Arc<Link>>>,
    next: AtomicU64,
}

fn modern_params(mut params: Value) -> Value {
    params["_meta"] = json!({
        "io.modelcontextprotocol/protocolVersion": MODERN,
        "io.modelcontextprotocol/clientInfo": {"name": "bullproxy", "version": env!("CARGO_PKG_VERSION")},
        "io.modelcontextprotocol/clientCapabilities": {},
    });
    params
}

fn hello() -> Value {
    json!({"protocolVersion": LEGACY, "capabilities": {}, "clientInfo": {"name": "bullproxy", "version": env!("CARGO_PKG_VERSION")}})
}

fn unwrap_reply(reply: Value) -> Result<Value, Fail> {
    if let Some(e) = reply.get("error") {
        return Err(Fail { code: e["code"].as_i64().unwrap_or(-32603), message: e["message"].as_str().unwrap_or("server error").to_string() });
    }
    reply.get("result").cloned().ok_or_else(|| fail("reply without a result"))
}

impl Gateway {
    fn link(&self, name: &str, config: &Config) -> Arc<Link> {
        let mut links = self.links.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(link) = links.get(name).filter(|l| l.config == *config) {
            return link.clone();
        }
        let link = Arc::new(Link { config: config.clone(), session: Default::default(), process: Default::default() });
        links.insert(name.to_string(), link.clone());
        link
    }

    /// Drop a server, ending its process.
    pub fn forget(&self, name: &str) {
        self.links.lock().unwrap_or_else(|e| e.into_inner()).remove(name);
    }

    /// End every child process. Called on shutdown.
    pub fn close(&self) {
        self.links.lock().unwrap_or_else(|e| e.into_inner()).clear();
    }

    /// One request to an upstream server, connecting first if needed.
    pub async fn request(&self, http: &reqwest::Client, name: &str, config: &Config, method: &str, params: Value) -> Result<Value, Fail> {
        let link = self.link(name, config);
        let limit = if method == "tools/call" { CALL_TIMEOUT } else { LIST_TIMEOUT };
        let work = async {
            if config.url.is_empty() {
                self.stdio(&link, method, params).await
            } else {
                self.http(http, &link, method, params).await
            }
        };
        tokio::time::timeout(limit, work).await.unwrap_or_else(|_| Err(fail("timed out")))
    }

    /// Every tool of one server, following pagination.
    pub async fn tools(&self, http: &reqwest::Client, name: &str, config: &Config) -> Result<Vec<Value>, Fail> {
        let (mut all, mut cursor) = (Vec::new(), None::<Value>);
        for _ in 0..20 {
            let params = cursor.take().map_or(json!({}), |c| json!({"cursor": c}));
            let result = self.request(http, name, config, "tools/list", params).await?;
            all.extend(result["tools"].as_array().cloned().unwrap_or_default());
            match result.get("nextCursor").filter(|c| c.is_string()) {
                Some(c) => cursor = Some(c.clone()),
                None => break,
            }
        }
        Ok(all)
    }

    fn id(&self) -> u64 {
        self.next.fetch_add(1, Ordering::Relaxed) + 1
    }

    // ----- Streamable HTTP -----

    /// POST one message. `Ok(None)` for notifications, which get no reply.
    async fn post(&self, http: &reqwest::Client, config: &Config, session: Option<&Session>, method: &str, params: Value, id: Option<u64>)
        -> Result<(u16, Option<String>, Option<Value>), Fail> {
        let mut message = json!({"jsonrpc": "2.0", "method": method, "params": params});
        if let Some(id) = id {
            message["id"] = id.into();
        }
        let mut req = http.post(&config.url).header("accept", "application/json, text/event-stream").json(&message);
        for (k, v) in &config.headers {
            req = req.header(k, v);
        }
        if let Some(s) = session {
            req = req.header("mcp-protocol-version", &s.version);
            if let Some(sid) = &s.id {
                req = req.header("mcp-session-id", sid);
            }
            if s.version == MODERN {
                req = req.header("mcp-method", method);
                if let Some(tool) = message["params"]["name"].as_str() {
                    req = req.header("mcp-name", tool);
                }
            }
        }
        // The URL can carry a token, so it stays out of error messages.
        let mut resp = req.send().await.map_err(|e| fail(format!("cannot reach the server: {}", e.without_url())))?;
        let status = resp.status().as_u16();
        let session_id = resp.headers().get("mcp-session-id").and_then(|v| v.to_str().ok()).map(String::from);
        let Some(id) = id else { return Ok((status, session_id, None)) };
        let stream = resp.headers().get("content-type").and_then(|v| v.to_str().ok()).is_some_and(|v| v.starts_with("text/event-stream"));
        let mut buf: Vec<u8> = Vec::new();
        loop {
            let chunk = resp.chunk().await.map_err(|e| fail(format!("reply cut off: {}", e.without_url())))?;
            let end = chunk.is_none();
            buf.extend_from_slice(&chunk.unwrap_or_default());
            if buf.len() as u64 > LIMIT {
                return Err(fail("reply too large"));
            }
            if stream {
                // A server may keep the stream open, so look at each line as it completes.
                while let Some(at) = buf.iter().position(|b| *b == b'\n') {
                    let line: Vec<u8> = buf.drain(..=at).collect();
                    let Some(data) = line.strip_prefix(b"data:") else { continue };
                    if let Ok(v) = serde_json::from_slice::<Value>(data.trim_ascii()) {
                        if v["id"] == id && v.get("method").is_none() {
                            return Ok((status, session_id, Some(v)));
                        }
                    }
                }
            }
            if end {
                let reply = if stream { None } else { serde_json::from_slice(&buf).ok() };
                return Ok((status, session_id, reply));
            }
        }
    }

    async fn handshake(&self, http: &reqwest::Client, config: &Config) -> Result<Session, Fail> {
        let (status, session_id, reply) = self.post(http, config, None, "initialize", hello(), Some(self.id())).await?;
        if status == 401 || status == 403 {
            return Err(fail(format!("server refused the request (HTTP {status}); check its headers")));
        }
        match reply.and_then(|r| r["result"]["protocolVersion"].as_str().map(String::from)) {
            Some(version) if (200..300).contains(&status) => {
                let session = Session { version, id: session_id };
                self.post(http, config, Some(&session), "notifications/initialized", json!({}), None).await?;
                Ok(session)
            }
            // No handshake: a stateless (2026-07-28) server.
            _ => Ok(Session { version: MODERN.into(), id: None }),
        }
    }

    async fn http(&self, http: &reqwest::Client, link: &Link, method: &str, params: Value) -> Result<Value, Fail> {
        for attempt in 0..2 {
            let session = {
                let mut held = link.session.lock().await;
                match held.as_ref() {
                    Some(s) => s.clone(),
                    None => held.insert(self.handshake(http, &link.config).await?).clone(),
                }
            };
            let params = if session.version == MODERN { modern_params(params.clone()) } else { params.clone() };
            let (status, _, reply) = self.post(http, &link.config, Some(&session), method, params, Some(self.id())).await?;
            // 404 with a session id means the server forgot the session: start a new one.
            if status == 404 && session.id.is_some() && attempt == 0 {
                *link.session.lock().await = None;
                continue;
            }
            return match reply {
                Some(r) => unwrap_reply(r),
                None => {
                    *link.session.lock().await = None;
                    Err(fail(format!("server answered HTTP {status} without a JSON-RPC reply")))
                }
            };
        }
        Err(fail("session expired"))
    }

    // ----- stdio -----

    fn spawn(config: &Config) -> Result<Process, Fail> {
        let mut command = tokio::process::Command::new(&config.command);
        // Only what a program needs to run: nothing else from the gateway's environment.
        command.args(&config.args).env_clear();
        for name in ["PATH", "HOME", "LANG", "TMPDIR", "USER"] {
            if let Some(value) = std::env::var_os(name) {
                command.env(name, value);
            }
        }
        command.envs(&config.env).stdin(Stdio::piped()).stdout(Stdio::piped()).stderr(Stdio::null()).kill_on_drop(true).process_group(0);
        let mut child = command.spawn().map_err(|e| fail(format!("cannot start {}: {e}", config.command)))?;
        let (stdin, stdout) = (child.stdin.take().ok_or_else(|| fail("no stdin"))?, child.stdout.take().ok_or_else(|| fail("no stdout"))?);
        Ok(Process { child, stdin, stdout: BufReader::new(stdout) })
    }

    async fn write(p: &mut Process, message: &Value) -> Result<(), Fail> {
        let line = format!("{message}\n");
        p.stdin.write_all(line.as_bytes()).await.map_err(|_| fail("the server process stopped"))
    }

    async fn exchange(&self, p: &mut Process, method: &str, params: Value) -> Result<Value, Fail> {
        let id = self.id();
        Self::write(p, &json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params})).await?;
        loop {
            let mut line = Vec::new();
            let read = (&mut p.stdout).take(LIMIT).read_until(b'\n', &mut line).await.map_err(|_| fail("cannot read from the server process"))?;
            if read == 0 || !line.ends_with(b"\n") {
                return Err(fail("the server process stopped or sent an oversized line"));
            }
            let Ok(v) = serde_json::from_slice::<Value>(&line) else { continue };
            match v.get("method").and_then(Value::as_str) {
                // The server asking us something. We offer no client features beyond ping.
                Some(asked) => {
                    if let Some(theirs) = v.get("id") {
                        let mut answer = json!({"jsonrpc": "2.0", "id": theirs});
                        if asked == "ping" {
                            answer["result"] = json!({});
                        } else {
                            answer["error"] = json!({"code": -32601, "message": "not supported"});
                        }
                        Self::write(p, &answer).await?;
                    }
                }
                None if v["id"] == id => return Ok(v),
                None => {}
            }
        }
    }

    async fn start(&self, config: &Config) -> Result<(Session, Process), Fail> {
        let mut p = Self::spawn(config)?;
        let reply = self.exchange(&mut p, "initialize", hello()).await?;
        let version = match reply["result"]["protocolVersion"].as_str() {
            Some(v) => {
                Self::write(&mut p, &json!({"jsonrpc": "2.0", "method": "notifications/initialized"})).await?;
                v.to_string()
            }
            None => MODERN.into(),
        };
        Ok((Session { version, id: None }, p))
    }

    async fn stdio(&self, link: &Link, method: &str, params: Value) -> Result<Value, Fail> {
        let mut held = link.process.lock().await;
        // Taken out while in use: if this call is abandoned or fails, the process is
        // dropped, so a late reply can never be mistaken for the next one.
        let (session, mut process) = match held.take() {
            Some(running) => running,
            None => self.start(&link.config).await?,
        };
        let params = if session.version == MODERN { modern_params(params) } else { params };
        let reply = self.exchange(&mut process, method, params).await?;
        *held = Some((session, process));
        unwrap_reply(reply)
    }
}

/// Shape a result the way 2026-07-28 wants it; older clients ignore the extra fields.
pub fn complete(mut result: Value) -> Value {
    if !result.is_object() {
        result = json!({});
    }
    result["resultType"] = result.get("resultType").cloned().unwrap_or_else(|| "complete".into());
    result["_meta"]["io.modelcontextprotocol/serverInfo"] = json!({"name": "bullproxy", "version": env!("CARGO_PKG_VERSION")});
    result
}
