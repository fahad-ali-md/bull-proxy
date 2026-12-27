//! HTTP surface: OpenAI/Claude compatible endpoints plus the admin API.
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use tokio::task::JoinSet;
use crate::{auto, catalog, guard, memory, responses, savers, mcp};
use std::hash::{Hash, Hasher};
use crate::db::{Account, Db, Extra};
use crate::providers::{Format, Provider};
use crate::route::{classify, Cooldowns, Verdict};
use crate::translate::{self, Assembler, ClaudeStream, Upstream};
use axum::body::{Body, Bytes};
use axum::extract::{DefaultBodyLimit, Path, Query, State};
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, patch, post};
use axum::{Json, Router};
use futures_util::StreamExt;
use serde_json::{json, Value};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

const MAX_STORED_MESSAGES: usize = 200;
const CACHE_ENTRIES: usize = 200;
const CACHE_ITEM_BYTES: usize = 256 * 1024;

pub struct App {
    /// Upstream calls in flight, by `provider/model`. Feeds the dashboard's live map.
    live: Mutex<HashMap<String, u32>>,
    /// Requests routed so far; drives round-robin.
    turn: AtomicU64,
    pub db: Db,
    pub http: reqwest::Client,
    pub cooldowns: Cooldowns,
    pub mcp: mcp::Gateway,
    /// Silence before a backup call is sent to the next key or model.
    pub hedge: Duration,
    /// Longest wait for the first event of a streaming reply.
    pub first_event: Duration,
    /// Bytes removed from requests by the token savers since start.
    pub saved: AtomicU64,
    /// Exact-match replies, used only when the cache setting is on.
    pub cache: Mutex<HashMap<String, (Instant, Bytes)>>,
    /// Summaries of old turns, by hash of the turns they replace.
    summaries: Mutex<HashMap<u64, String>>,
    semantic: Mutex<Vec<memory::Entry<Bytes>>>,
    pub builtin: Vec<Provider>,
    pub api_key: String,
    pub admin_key: String,
}

impl App {
    pub fn new(db: Db, api_key: String, admin_key: String) -> Self {
        let http = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(15))
            .read_timeout(Duration::from_secs(300)) // idle limit, not a total limit
            .redirect(reqwest::redirect::Policy::none()) // never replay keys to another host
            .build()
            .expect("http client");
        App { db, http, cooldowns: Cooldowns::default(), mcp: Default::default(), hedge: Duration::from_secs(5), first_event: Duration::from_secs(20), saved: AtomicU64::new(0), cache: Mutex::default(), summaries: Mutex::default(), semantic: Mutex::default(),
            live: Mutex::default(), turn: AtomicU64::new(0), builtin: crate::providers::builtin(), api_key, admin_key }
    }

    pub fn providers(&self) -> Vec<Provider> {
        let mut all = self.db.custom_providers().unwrap_or_default();
        let taken: Vec<String> = all.iter().map(|p| p.id.clone()).collect();
        all.extend(self.builtin.iter().filter(|p| !taken.contains(&p.id)).cloned());
        all
    }
}

type St = State<Arc<App>>;

#[derive(Clone, Copy, PartialEq)]
enum Client {
    Openai,
    Claude,
    Responses,
}

fn error(client: Client, status: StatusCode, message: &str) -> Response {
    let kind = match status.as_u16() {
        401 => "authentication_error",
        404 => "not_found_error",
        429 => "rate_limit_error",
        400..=499 => "invalid_request_error",
        _ => "api_error",
    };
    let body = match client {
        Client::Openai | Client::Responses => json!({"error": {"message": message, "type": kind}}),
        Client::Claude => json!({"type": "error", "error": {"type": kind, "message": message}}),
    };
    (status, Json(body)).into_response()
}

fn same_secret(a: &str, b: &str) -> bool {
    a.len() == b.len() && a.bytes().zip(b.bytes()).fold(0, |acc, (x, y)| acc | (x ^ y)) == 0
}

fn authorized(headers: &HeaderMap, key: &str) -> bool {
    let bearer = headers.get(header::AUTHORIZATION).and_then(|v| v.to_str().ok()).and_then(|v| v.strip_prefix("Bearer "));
    let x = headers.get("x-api-key").and_then(|v| v.to_str().ok());
    bearer.or(x).is_some_and(|given| same_secret(given, key))
}

// ---------- upstream call ----------

/// Send, retrying a failed connect: nothing reached the provider, so repeating is safe,
/// and one refused connection should not put the key on cooldown.
async fn send(req: reqwest::RequestBuilder) -> reqwest::Result<reqwest::Response> {
    for wait in [50, 200] {
        let Some(again) = req.try_clone() else { break };
        match again.send().await {
            Err(e) if e.is_connect() => tokio::time::sleep(Duration::from_millis(wait)).await,
            other => return other,
        }
    }
    req.send().await
}

fn upstream_request(app: &App, p: &Provider, account: &Account, model: &str, mut body: Value, stream: bool, inbound: &HeaderMap) -> reqwest::RequestBuilder {
    let (url, body) = match p.format {
        Format::Openai => {
            body["model"] = json!(model);
            if stream && p.stream_usage {
                body["stream_options"] = json!({"include_usage": true});
            }
            // OpenAI's newer models reject `max_tokens`.
            if p.id == "openai" {
                if let Some(o) = body.as_object_mut() {
                    if let Some(n) = o.remove("max_tokens") {
                        o.entry("max_completion_tokens").or_insert(n);
                    }
                }
            }
            (p.url.clone(), body)
        }
        Format::Claude => {
            body["model"] = json!(model);
            (p.url.clone(), body)
        }
        Format::Gemini => {
            let method = if stream { "streamGenerateContent?alt=sse" } else { "generateContent" };
            (format!("{}/{model}:{method}", p.url.trim_end_matches('/')), body)
        }
    };
    let mut req = app.http.post(url).json(&body);
    if !account.api_key.is_empty() {
        req = match p.format {
            Format::Openai => req.bearer_auth(&account.api_key),
            Format::Claude => req.header("x-api-key", &account.api_key),
            Format::Gemini => req.header("x-goog-api-key", &account.api_key),
        };
    }
    if p.format == Format::Claude {
        req = req.header("anthropic-version", "2023-06-01");
        if let Some(beta) = inbound.get("anthropic-beta") {
            req = req.header("anthropic-beta", beta.as_bytes());
        }
    }
    req
}

/// Splits a byte stream into SSE events; bytes are only decoded once an event is complete.
#[derive(Default)]
struct SseBuffer(Vec<u8>);

impl SseBuffer {
    fn push(&mut self, bytes: &[u8]) -> Vec<(String, Option<String>)> {
        self.0.extend(bytes.iter().filter(|b| **b != b'\r'));
        let mut events = Vec::new();
        while let Some(end) = self.0.windows(2).position(|w| w == b"\n\n") {
            let raw: Vec<u8> = self.0.drain(..end + 2).collect();
            let text = String::from_utf8_lossy(&raw).into_owned();
            let data: Vec<&str> = text.lines().filter_map(|l| l.strip_prefix("data:")).map(|d| d.strip_prefix(' ').unwrap_or(d)).collect();
            let data = (!data.is_empty()).then(|| data.join("\n"));
            events.push((text, data));
        }
        events
    }
}

/// Writes usage and session on drop, so client disconnects are recorded too.
/// Counts one upstream call as in flight until dropped.
struct Flight(Arc<App>, String);
impl Flight {
    fn new(app: &Arc<App>, name: String) -> Self {
        *app.live.lock().unwrap_or_else(|e| e.into_inner()).entry(name.clone()).or_default() += 1;
        Flight(app.clone(), name)
    }
}
impl Drop for Flight {
    fn drop(&mut self) {
        let mut live = self.0.live.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(n) = live.get_mut(&self.1) {
            *n -= 1;
            if *n == 0 {
                live.remove(&self.1);
            }
        }
    }
}

struct Record {
    _flight: Flight,
    app: Arc<App>,
    provider: String,
    model: String,
    conn: i64,
    acc: Assembler,
    session: Option<(String, Vec<Value>)>,
    status: &'static str,
    started: Instant,
    fallback: bool,
    error: Option<String>,
    /// $/token [input, output], when a budget is set and the model's price is known.
    price: Option<[f64; 2]>,
}

impl Drop for Record {
    fn drop(&mut self) {
        // "skip": the caller logs this failure itself, with the upstream message.
        if self.status == "skip" {
            return;
        }
        let cost = self.price.map(|p| p[0] * self.acc.input as f64 + p[1] * self.acc.output as f64);
        let extra = Extra { latency_ms: self.started.elapsed().as_millis() as u64, error: self.error.take(), fallback: self.fallback, cost };
        self.app.db.record(&self.provider, &self.model, self.conn, self.acc.input, self.acc.output, self.status, extra);
        if self.status != "ok" {
            return;
        }
        if let Some((id, mut history)) = self.session.take() {
            history.push(self.acc.message());
            trim_history(&mut history);
            if let Err(e) = self.app.db.save_session(&id, &history) {
                eprintln!("session write failed: {e}");
            }
        }
    }
}

/// Drop the oldest turns, cutting only at a user message so tool pairs stay together.
fn trim_history(history: &mut Vec<Value>) {
    if history.len() > MAX_STORED_MESSAGES {
        let from = history.len() - MAX_STORED_MESSAGES;
        if let Some(cut) = (from..history.len()).find(|i| history[*i]["role"] == "user") {
            history.drain(..cut);
        }
    }
}

/// A client that sends assistant turns already holds the history; otherwise prepend ours.
fn merge_session(app: &App, id: &str, body: &mut Value) -> Result<Vec<Value>, String> {
    let incoming: Vec<Value> = body["messages"].as_array().cloned().unwrap_or_default();
    let is_system = |m: &Value| matches!(m["role"].as_str(), Some("system" | "developer"));
    let (system, turns): (Vec<Value>, Vec<Value>) = incoming.into_iter().partition(is_system);
    let history = if turns.iter().any(|m| m["role"] == "assistant") {
        turns
    } else {
        let mut h = app.db.session(id).map_err(|e| e.to_string())?;
        h.extend(turns);
        h
    };
    body["messages"] = Value::Array(system.into_iter().chain(history.iter().cloned()).collect());
    Ok(history)
}

struct Failure {
    status: StatusCode,
    message: String,
    retry_after: Option<u64>,
}

struct Request {
    client: Client,
    /// Original body, used untouched (except model) when client and provider share a format.
    raw: Value,
    pivot: Value,
    stream: bool,
    session: Option<(String, Vec<Value>)>,
    headers: HeaderMap,
    /// Set by the first successful attempt; a slower hedged one is thrown away.
    claimed: AtomicBool,
    /// The pivot was changed, so the client's own body may not be sent as is.
    rewritten: bool,
}

struct Candidate {
    /// Position in the combo.
    target: usize,
    provider: Provider,
    model: String,
    account: Account,
    /// `provider/model`, the cooldown key.
    key: String,
    /// Not the first choice of the route.
    fallback: bool,
}

/// Frees the single-probe slot, also when the attempt is cancelled.
struct Probe {
    app: Arc<App>,
    conn: i64,
    key: String,
}

impl Drop for Probe {
    fn drop(&mut self) {
        self.app.cooldowns.release(self.conn, &self.key);
    }
}

/// One attempt with its bookkeeping. It runs as its own task, so a call that loses
/// the hedge still finishes and updates the cooldowns. `Ok(None)` means it lost.
async fn run(app: Arc<App>, c: Arc<Candidate>, r: Arc<Request>, probe: Option<Probe>) -> (Arc<Candidate>, Result<Option<Response>, (Verdict, Failure)>) {
    let _probe = probe;
    let started = Instant::now();
    let call = attempt(&app, &c, &r);
    let outcome = if r.stream {
        tokio::time::timeout(app.first_event, call).await.unwrap_or_else(|_| {
            let message = format!("{}: no reply within {}s", c.provider.id, app.first_event.as_secs());
            Err((Verdict::Cooldown(30), Failure { status: StatusCode::GATEWAY_TIMEOUT, message, retry_after: None }))
        })
    } else {
        call.await
    };
    match &outcome {
        Ok(_) => app.cooldowns.ok(c.account.id, &c.key),
        Err((verdict, failure)) => {
            eprintln!("{} connection {} failed with {}", c.key, c.account.id, failure.status);
            app.cooldowns.fail(c.account.id, &c.key, verdict, failure.retry_after);
            let extra = Extra { latency_ms: started.elapsed().as_millis() as u64, error: Some(failure.message.chars().take(300).collect()), fallback: c.fallback, cost: None };
            app.db.record(&c.provider.id, &c.model, c.account.id, 0, 0, "failed", extra);
        }
    }
    (c, outcome)
}

type Outcome = (Arc<Candidate>, Result<Option<Response>, (Verdict, Failure)>);

/// Start the next usable candidate in priority order. With `last_resort`, a key that
/// is cooling after a 5xx is tried rather than failing the request.
#[allow(clippy::too_many_arguments)]
fn launch(app: &Arc<App>, candidates: &[Arc<Candidate>], tried: &mut [bool], dead: &HashSet<usize>, request: &Arc<Request>,
          running: &mut JoinSet<Outcome>, soonest: &mut Option<Duration>) {
    let last_resort = running.is_empty();
    let mut pick = None;
    for (i, c) in candidates.iter().enumerate() {
        if tried[i] || dead.contains(&c.target) {
            continue;
        }
        match app.cooldowns.begin(c.account.id, &c.key) {
            Ok(probe) => {
                pick = Some((i, probe));
                break;
            }
            Err(left) => *soonest = Some(soonest.map_or(left, |s| s.min(left))),
        }
    }
    if pick.is_none() && last_resort {
        pick = candidates.iter().enumerate()
            .find(|(i, c)| !tried[*i] && !dead.contains(&c.target) && app.cooldowns.retryable(c.account.id, &c.key))
            .map(|(i, _)| (i, false));
    }
    let Some((i, probe)) = pick else { return };
    tried[i] = true;
    let c = candidates[i].clone();
    let probe = probe.then(|| Probe { app: app.clone(), conn: c.account.id, key: c.key.clone() });
    running.spawn(run(app.clone(), c, request.clone(), probe));
}

/// Try one key once. `Err((verdict, failure))` means nothing has been sent to the client yet.
#[allow(unused_assignments)] // `record.status` is read by `Drop`
async fn attempt(app: &Arc<App>, c: &Candidate, r: &Request) -> Result<Option<Response>, (Verdict, Failure)> {
    let started = Instant::now();
    let (p, account, model) = (&c.provider, &c.account, c.model.as_str());
    let flight = Flight::new(app, format!("{}/{}", p.id, model));
    let same_format = matches!((r.client, p.format), (Client::Openai, Format::Openai) | (Client::Claude, Format::Claude));
    // With a session the merged history must be sent, so Claude-to-Claude goes through the pivot.
    let passthrough = same_format && (r.session.is_none() || r.client == Client::Openai);
    let body = if passthrough && r.session.is_none() && !r.rewritten {
        r.raw.clone()
    } else {
        match p.format {
            Format::Openai => r.pivot.clone(),
            Format::Claude => translate::openai_to_claude_request(&r.pivot),
            Format::Gemini => translate::openai_to_gemini_request(&r.pivot),
        }
    };
    let fail = |verdict, status, message: String, retry_after| (verdict, Failure { status, message, retry_after });
    let transient = |m: String| fail(Verdict::Cooldown(30), StatusCode::BAD_GATEWAY, m, None);

    let res = send(upstream_request(app, p, account, model, body, r.stream, &r.headers)).await
        // reqwest errors include the URL but never headers; strip the URL anyway.
        .map_err(|e| transient(format!("{} unreachable: {}", p.id, e.without_url())))?;
    let status = res.status();
    if !status.is_success() {
        let retry_after = res.headers().get(header::RETRY_AFTER).and_then(|v| v.to_str().ok()).and_then(|v| v.parse().ok());
        let mut text = res.text().await.unwrap_or_default();
        if !account.api_key.is_empty() {
            text = text.replace(&account.api_key, "***");
        }
        let text: String = text.chars().take(2000).collect();
        let verdict = classify(status.as_u16(), &text);
        let status = if status.is_redirection() { StatusCode::BAD_GATEWAY } else { StatusCode::from_u16(status.as_u16()).unwrap_or(StatusCode::BAD_GATEWAY) };
        return Err(fail(verdict, status, format!("{}: {text}", p.id), retry_after));
    }

    let mut record = Record {
        _flight: flight,
        app: app.clone(), provider: p.id.clone(), model: model.into(), conn: account.id,
        acc: Assembler::default(), session: r.session.clone(), status: "aborted",
        started, fallback: c.fallback, error: None,
        price: budget_price(app, p, model, &account.api_key).await,
    };
    let label = format!("{}/{model}", p.id);
    let client = r.client;

    if !r.stream {
        let value: Value = res.json().await.map_err(|e| {
            record.status = "skip";
            transient(format!("{}: invalid response: {}", p.id, e.without_url()))
        })?;
        let pivot = Upstream::new(p.format, &label).full(value.clone());
        record.acc.add(&pivot);
        record.status = "ok";
        if r.claimed.swap(true, Ordering::SeqCst) {
            // Tokens were spent, so keep the usage row, but not the conversation.
            record.session = None;
            record.status = "hedged";
            return Ok(None);
        }
        let out = match (passthrough, client) {
            (true, Client::Claude) => {
                record.acc.input = value["usage"]["input_tokens"].as_u64().unwrap_or(0);
                record.acc.output = value["usage"]["output_tokens"].as_u64().unwrap_or(0);
                value
            }
            (_, Client::Openai) => pivot,
            (_, Client::Responses) => responses::from_completion(&pivot, &label, &responses::custom_tools(&r.raw)),
            (false, Client::Claude) => translate::openai_to_claude_response(&pivot, &label),
        };
        return Ok(Some(Json(out).into_response()));
    }

    // Hold the response until the first event, so an empty or broken stream can still fall back.
    let mut source = res.bytes_stream();
    let mut buffer = SseBuffer::default();
    let mut pending = Vec::new();
    while pending.iter().all(|(_, d): &(String, Option<String>)| d.is_none()) {
        match source.next().await {
            Some(Ok(bytes)) => pending.extend(buffer.push(&bytes)),
            _ => {
                record.status = "skip";
                return Err(transient(format!("{}: stream ended before any event", p.id)));
            }
        }
    }
    let first_error = pending.iter().filter_map(|(_, d)| serde_json::from_str::<Value>(d.as_deref()?).ok()).find(|v| !v["error"].is_null());
    if let Some(v) = first_error {
        record.status = "skip";
        let message = v["error"].to_string();
        return Err(fail(classify(502, &message), StatusCode::BAD_GATEWAY, format!("{}: {message}", p.id), None));
    }

    if r.claimed.swap(true, Ordering::SeqCst) {
        record.status = "hedged";
        return Ok(None);
    }

    let wants_usage = r.raw["stream_options"]["include_usage"] == true;
    let format = p.format;
    let mut responses = responses::ResponsesStream::new(label.clone(), responses::custom_tools(&r.raw));
    let stream = async_stream::stream! {
        let mut upstream = Upstream::new(format, &label);
        let mut claude = ClaudeStream::default();
        let mut broken: Option<String> = None;
        let mut finished = false;
        loop {
            for (text, data) in pending.drain(..) {
                let Some(data) = data else {
                    continue;
                };
                if data == "[DONE]" {
                    finished = true;
                    continue;
                }
                let Ok(value) = serde_json::from_str::<Value>(&data) else { continue };
                if !value["error"].is_null() {
                    broken = Some(value["error"].to_string());
                    continue;
                }
                let chunks = upstream.event(&value);
                chunks.iter().for_each(|c| record.acc.add(c));
                let out: String = match (passthrough, client) {
                    // Usage-only chunks we asked for ourselves are hidden from the client.
                    (true, Client::Openai) if !wants_usage && value["choices"].as_array().is_some_and(Vec::is_empty) => String::new(),
                    (true, _) => text,
                    (false, Client::Openai) => chunks.iter()
                        .filter(|c| wants_usage || !c["choices"].as_array().is_some_and(Vec::is_empty))
                        .map(|c| format!("data: {c}\n\n")).collect(),
                    (false, Client::Claude) => chunks.iter().map(|c| claude.chunk(c, &label)).collect(),
                    (_, Client::Responses) => chunks.iter().map(|c| responses.chunk(c)).collect(),
                };
                if !out.is_empty() {
                    yield Ok::<_, std::io::Error>(Bytes::from(out));
                }
            }
            if broken.is_some() {
                break;
            }
            match source.next().await {
                Some(Ok(bytes)) => pending = buffer.push(&bytes),
                Some(Err(e)) => { broken = Some(e.without_url().to_string()); break; }
                None => break,
            }
        }
        if broken.is_none() && (upstream.done || finished) {
            record.status = "ok";
            let tail = match (passthrough, client) {
                (_, Client::Openai) => "data: [DONE]\n\n".to_string(),
                (false, Client::Claude) => claude.end(&label),
                (true, Client::Claude) => String::new(),
                (_, Client::Responses) => responses.end(&record.acc.completion(&label)),
            };
            if !tail.is_empty() {
                yield Ok(Bytes::from(tail));
            }
        } else {
            // Bytes already reached the client: report the failure, never switch provider.
            record.status = "error";
            let message = broken.unwrap_or_else(|| "upstream stream ended early".into());
            record.error = Some(message.chars().take(300).collect());
            let event = match client {
                Client::Openai => format!("data: {}\n\n", json!({"error": {"message": message, "type": "api_error"}})),
                Client::Claude => format!("event: error\ndata: {}\n\n", json!({"type": "error", "error": {"type": "api_error", "message": message}})),
                Client::Responses => responses.failed(&message),
            };
            yield Ok(Bytes::from(event));
        }
    };
    Ok(Some(([(header::CONTENT_TYPE, "text/event-stream"), (header::CACHE_CONTROL, "no-cache")], Body::from_stream(stream)).into_response()))
}

fn split_model<'a>(providers: &'a [Provider], model: &str) -> Option<(&'a Provider, String)> {
    let (id, rest) = model.split_once('/')?;
    providers.iter().find(|p| p.id == id).map(|p| (p, rest.to_string()))
}

/// Marks a call the gateway makes to itself, so it is not summarised or cached again.
const INTERNAL: &str = "x-bullproxy-internal";

async fn budget_price(app: &App, p: &Provider, model: &str, key: &str) -> Option<[f64; 2]> {
    if app.db.settings().daily_usd_limit <= 0.0 || !matches!(p.id.as_str(), "openrouter" | "kilo-gateway" | "vercel-ai-gateway") {
        return None;
    }
    let entry = catalog::list(&app.http, p, key).await.into_iter().find(|e| e.id == model)?;
    if entry.free { Some([0.0, 0.0]) } else { entry.price }
}

/// Swaps old turns for a summary. Any failure leaves the full history in place.
async fn summarise(app: &Arc<App>, settings: &savers::Settings, pivot: &mut Value) -> bool {
    let Some(messages) = pivot["messages"].as_array().cloned() else { return false };
    if memory::tokens(&messages) < settings.summary_after_tokens {
        return false;
    }
    let Some((start, end)) = memory::split(&messages) else { return false };
    let old = &messages[start..end];
    let key = memory::key(&serde_json::to_string(old).unwrap_or_default());
    let known = app.summaries.lock().unwrap_or_else(|e| e.into_inner()).get(&key).cloned();
    let summary = match known {
        Some(text) => text,
        None => {
            let model = if settings.summary_model.is_empty() { "auto" } else { &settings.summary_model };
            let ask = json!({"model": model, "stream": false, "messages": [{"role": "user", "content": memory::prompt(old)}]});
            let Some(text) = internal_chat(app.clone(), ask).await else { return false };
            let mut all = app.summaries.lock().unwrap_or_else(|e| e.into_inner());
            if all.len() >= 200 {
                all.clear();
            }
            all.insert(key, text.clone());
            text
        }
    };
    let mut kept = messages[..start].to_vec();
    kept.push(json!({"role": "system", "content": format!("Summary of the earlier conversation:\n{summary}")}));
    kept.extend_from_slice(&messages[end..]);
    pivot["messages"] = Value::Array(kept);
    true
}

/// Boxed because `chat` calls this, which calls `chat`.
fn internal_chat(app: Arc<App>, body: Value) -> std::pin::Pin<Box<dyn std::future::Future<Output = Option<String>> + Send>> {
    Box::pin(async move {
        let mut headers = internal_headers(&app)?;
        headers.insert("x-token-saver", header::HeaderValue::from_static("off"));
        let response = chat(app, Client::Openai, headers, Bytes::from(body.to_string())).await;
        if !response.status().is_success() {
            return None;
        }
        let bytes = axum::body::to_bytes(response.into_body(), 1 << 20).await.ok()?;
        let reply: Value = serde_json::from_slice(&bytes).ok()?;
        reply["choices"][0]["message"]["content"].as_str().filter(|t| !t.trim().is_empty()).map(str::to_string)
    })
}

fn internal_headers(app: &App) -> Option<HeaderMap> {
    let mut headers = HeaderMap::new();
    headers.insert(header::AUTHORIZATION, header::HeaderValue::from_str(&format!("Bearer {}", app.api_key)).ok()?);
    headers.insert(INTERNAL, header::HeaderValue::from_static("1"));
    Some(headers)
}

async fn embed(app: &Arc<App>, model: &str, text: &str) -> Option<Vec<f32>> {
    let response = embeddings(State(app.clone()), internal_headers(app)?, Json(json!({"model": model, "input": text}))).await;
    if !response.status().is_success() {
        return None;
    }
    let bytes = axum::body::to_bytes(response.into_body(), 1 << 22).await.ok()?;
    let reply: Value = serde_json::from_slice(&bytes).ok()?;
    let vector: Vec<f32> = reply["data"][0]["embedding"].as_array()?.iter().filter_map(|v| v.as_f64().map(|f| f as f32)).collect();
    (!vector.is_empty()).then_some(vector)
}

fn semantic_get(app: &App, scope: u64, vector: &[f32], settings: &savers::Settings) -> Option<Bytes> {
    let ttl = Duration::from_secs(settings.cache_ttl_secs);
    let mut all = app.semantic.lock().unwrap_or_else(|e| e.into_inner());
    all.retain(|e| e.at.elapsed() < ttl);
    all.iter()
        .filter(|e| e.scope == scope)
        .map(|e| (memory::similarity(&e.vector, vector), e))
        .filter(|(score, _)| *score >= settings.semantic_threshold as f32)
        .max_by(|a, b| a.0.total_cmp(&b.0))
        .map(|(_, e)| e.body.clone())
}

/// Puts a successful reply into the caches that are on.
async fn remember(app: &App, settings: &savers::Settings, key: Option<String>, semantic: Option<(u64, Vec<f32>)>, response: Response) -> Response {
    if !response.status().is_success() {
        return response;
    }
    let (parts, body) = response.into_parts();
    let Ok(bytes) = axum::body::to_bytes(body, 1 << 24).await else {
        return error(Client::Openai, StatusCode::BAD_GATEWAY, "could not read the reply");
    };
    if let Some((scope, vector)) = semantic {
        if bytes.len() <= CACHE_ITEM_BYTES {
            let mut all = app.semantic.lock().unwrap_or_else(|e| e.into_inner());
            memory::put(&mut all, memory::Entry { scope, vector, at: Instant::now(), body: bytes.clone() });
        }
    }
    let response = Response::from_parts(parts, axum::body::Body::from(bytes));
    match key {
        Some(key) => cache_put(app, key, response, settings.cache_ttl_secs).await,
        None => response,
    }
}

async fn chat(app: Arc<App>, client: Client, headers: HeaderMap, body: Bytes) -> Response {
    if !authorized(&headers, &app.api_key) {
        return error(client, StatusCode::UNAUTHORIZED, "invalid gateway key");
    }
    let Ok(raw) = serde_json::from_slice::<Value>(&body) else {
        return error(client, StatusCode::BAD_REQUEST, "body is not valid JSON");
    };
    let Some(model) = raw["model"].as_str().map(String::from) else {
        return error(client, StatusCode::BAD_REQUEST, "`model` is required");
    };
    if client != Client::Responses && !raw["messages"].is_array() {
        return error(client, StatusCode::BAD_REQUEST, "`messages` is required");
    }
    let stream = raw["stream"] == true;
    let settings = app.db.settings();
    let internal = headers.contains_key(INTERNAL);
    let mut raw = raw;
    let found = guard::apply(&settings, &mut raw);
    if settings.guard == "block" && !found.is_empty() {
        return error(client, StatusCode::BAD_REQUEST, &format!("blocked by guardrails: {}", found.join(", ")));
    }
    let mut pivot = match client {
        Client::Openai => raw.clone(),
        Client::Claude => translate::claude_request_to_openai(&raw),
        Client::Responses => match responses::request_to_openai(&raw) {
            Ok(body) => body,
            Err(e) => return error(client, StatusCode::BAD_REQUEST, &e),
        },
    };
    let session = match headers.get("x-session-id").and_then(|v| v.to_str().ok()).filter(|v| !v.is_empty() && v.len() <= 128) {
        Some(id) => match merge_session(&app, id, &mut pivot) {
            Ok(history) => Some((id.to_string(), history)),
            Err(e) => return error(client, StatusCode::INTERNAL_SERVER_ERROR, &e),
        },
        None => None,
    };
    // A stored session can hold text from before guardrails were on.
    if session.is_some() {
        guard::apply(&settings, &mut pivot);
    }
    let mut rewritten = false;
    if settings.summary && !internal {
        rewritten = summarise(&app, &settings, &mut pivot).await;
    }
    // Savers run once, after the session copy is taken, so stored history stays original
    // and every fallback or hedged call sends the same body.
    let off = ["x-token-saver", "x-9router-token-saver"].iter()
        .any(|h| headers.get(*h).and_then(|v| v.to_str().ok()).is_some_and(|v| v.eq_ignore_ascii_case("off")));
    if !off {
        // Responses requests are always sent from the pivot, so only the pivot is compressed.
        let (shape, saved) = match client {
            Client::Openai => (savers::Shape::Openai, savers::compress(&settings, &app.http, savers::Shape::Openai, &mut raw, &mut pivot).await),
            Client::Claude => (savers::Shape::Claude, savers::compress(&settings, &app.http, savers::Shape::Claude, &mut raw, &mut pivot).await),
            Client::Responses => {
                let mut copy = pivot.clone();
                (savers::Shape::Openai, savers::compress(&settings, &app.http, savers::Shape::Openai, &mut copy, &mut pivot).await)
            }
        };
        app.saved.fetch_add(saved, Ordering::Relaxed);
        if client != Client::Responses {
            savers::inject(&settings, shape, &mut raw);
        }
        savers::inject(&settings, savers::Shape::Openai, &mut pivot);
    }
    let request = Arc::new(Request { client, raw, pivot, stream, session, headers, claimed: AtomicBool::new(false), rewritten });

    let targets = match app.db.combo(&model) {
        Ok(Some(models)) => models,
        Ok(None) if auto::NAMES.contains(&model.as_str()) => auto::targets(&app, &model, &settings).await,
        Ok(None) => vec![model.clone()],
        Err(e) => return error(client, StatusCode::INTERNAL_SERVER_ERROR, &e.to_string()),
    };
    // Replies are only reused for stand-alone, non-streaming requests.
    let cache_key = (settings.cache && !request.stream && request.session.is_none()).then(|| {
        let beta = ["anthropic-version", "anthropic-beta"].map(|h| request.headers.get(h).and_then(|v| v.to_str().ok()));
        serde_json::to_string(&(client as u8, &targets, beta, &request.raw, &request.pivot)).unwrap_or_default()
    }).filter(|k| k.len() <= CACHE_ITEM_BYTES);
    if let Some(body) = cache_key.as_deref().and_then(|k| cache_get(&app, k, settings.cache_ttl_secs)) {
        app.db.record("cache", &model, 0, 0, 0, "cached", Extra::default());
        return ([(header::CONTENT_TYPE, "application/json"), (header::HeaderName::from_static("x-cache"), "hit")], body).into_response();
    }
    if let Some(res) = over_limit(&app, &settings, client) {
        return res;
    }

    let mut semantic = None;
    if settings.semantic_cache && !internal && !request.stream && request.session.is_none() {
        let name = match client { Client::Openai => "openai", Client::Claude => "claude", Client::Responses => "responses" };
        if let Some((scope, text)) = memory::question(name, &request.raw) {
            if let Some(vector) = embed(&app, &settings.semantic_model, &text).await {
                if let Some(body) = semantic_get(&app, scope, &vector, &settings) {
                    app.db.record("cache", &model, 0, 0, 0, "cached", Extra::default());
                    return ([(header::CONTENT_TYPE, "application/json"), (header::HeaderName::from_static("x-cache"), "semantic")], body).into_response();
                }
                semantic = Some((scope, vector));
            }
        }
    }

    let providers = app.providers();
    let mut last: Option<Failure> = None;
    let mut candidates = Vec::new();
    for (index, target) in targets.iter().enumerate() {
        let Some((p, name)) = split_model(&providers, target) else {
            last.get_or_insert(Failure { status: StatusCode::NOT_FOUND, message: format!("unknown model `{target}`; use provider/model or a combo name"), retry_after: None });
            continue;
        };
        let mut accounts = match app.db.accounts(&p.id) {
            Ok(a) => a,
            Err(e) => return error(client, StatusCode::INTERNAL_SERVER_ERROR, &e.to_string()),
        };
        if accounts.is_empty() && p.no_auth {
            accounts.push(Account { id: 0, api_key: String::new() });
        }
        if accounts.is_empty() {
            last.get_or_insert(Failure { status: StatusCode::NOT_FOUND, message: format!("no connection for provider `{}`", p.id), retry_after: None });
            continue;
        }
        let key = format!("{}/{name}", p.id);
        for account in accounts {
            candidates.push(Candidate { target: index, provider: p.clone(), model: name.clone(), account, key: key.clone(), fallback: false });
        }
    }
    // These two variants already have their own order.
    let strategy = if matches!(model.as_str(), "auto/fast" | "auto/cheap") { "priority" } else { settings.strategy.as_str() };
    let candidates = arrange(&app, strategy, &settings.weights, candidates, &request).await;

    // Priority order, plus one backup call if the first is slow. Dropping `running`
    // (the client went away) cancels the calls.
    let mut tried = vec![false; candidates.len()];
    let mut dead = HashSet::new();
    let mut soonest = None;
    let mut running = JoinSet::new();
    let mut hedged = false;
    launch(&app, &candidates, &mut tried, &dead, &request, &mut running, &mut soonest);
    let timer = tokio::time::sleep(app.hedge);
    tokio::pin!(timer);
    while !running.is_empty() {
        tokio::select! {
            _ = &mut timer, if !hedged && (settings.hedge == "always" || (settings.hedge == "stream" && request.stream)) => {
                hedged = true;
                launch(&app, &candidates, &mut tried, &dead, &request, &mut running, &mut soonest);
            }
            Some(done) = running.join_next() => {
                match done {
                    Ok((_, Ok(Some(response)))) => {
                        running.detach_all();
                        if cache_key.is_none() && semantic.is_none() {
                            return response;
                        }
                        return remember(&app, &settings, cache_key, semantic.take(), response).await;
                    }
                    Ok((_, Ok(None))) => continue,
                    Ok((c, Err((verdict, failure)))) => {
                        if verdict == Verdict::Request {
                            dead.insert(c.target); // another key would fail the same way
                        }
                        last = Some(failure);
                    }
                    Err(e) => eprintln!("attempt task failed: {e}"),
                }
                launch(&app, &candidates, &mut tried, &dead, &request, &mut running, &mut soonest);
            }
        }
    }
    match (last, soonest) {
        (Some(f), _) => {
            let mut res = error(client, f.status, &f.message);
            if let Some(secs) = f.retry_after {
                res.headers_mut().insert(header::RETRY_AFTER, secs.into());
            }
            res
        }
        (None, Some(left)) => {
            let mut res = error(client, StatusCode::TOO_MANY_REQUESTS, "all connections are cooling down");
            res.headers_mut().insert(header::RETRY_AFTER, (left.as_secs() + 1).into());
            res
        }
        (None, None) => error(client, StatusCode::NOT_FOUND, "no route for this model"),
    }
}

/// Puts the candidates in the order the routing strategy wants.
async fn arrange(app: &App, strategy: &str, weights: &str, candidates: Vec<Candidate>, request: &Request) -> Vec<Arc<Candidate>> {
    let latencies = if strategy == "latency" { app.db.latencies().unwrap_or_default() } else { HashMap::new() };
    let mut seen = Vec::with_capacity(candidates.len());
    for c in &candidates {
        let price = if strategy == "cheapest" {
            catalog::list(&app.http, &c.provider, &c.account.api_key).await.iter().find(|m| m.id == c.model).and_then(auto::price_of)
        } else {
            None
        };
        let busy = app.live.lock().unwrap_or_else(|e| e.into_inner()).get(&c.key).copied().unwrap_or(0);
        seen.push(auto::Seen { provider: c.provider.id.clone(), busy, latency_ms: latencies.get(&c.key).copied().unwrap_or(0), price });
    }
    let turn = app.turn.fetch_add(1, Ordering::Relaxed);
    // A conversation is known by its session id, or else by how it starts.
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    match &request.session {
        Some((id, _)) => id.hash(&mut hasher),
        None => request.pivot["messages"].as_array().and_then(|m| m.iter().find(|m| m["role"] == "user")).map(|m| m["content"].to_string()).hash(&mut hasher),
    }
    let mut slots: Vec<Option<Candidate>> = candidates.into_iter().map(Some).collect();
    auto::order(strategy, &seen, turn, hasher.finish(), weights)
        .into_iter()
        .filter_map(|i| slots[i].take())
        .enumerate()
        .map(|(n, mut c)| {
            c.fallback = n > 0;
            Arc::new(c)
        })
        .collect()
}

/// A 429 that says to come back after midnight UTC.
fn limited(client: Client, message: &str) -> Response {
    let mut res = error(client, StatusCode::TOO_MANY_REQUESTS, message);
    let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map_or(0, |d| d.as_secs());
    res.headers_mut().insert(header::RETRY_AFTER, (86_400 - now % 86_400).into());
    res
}

fn over_limit(app: &App, settings: &savers::Settings, client: Client) -> Option<Response> {
    let (requests, tokens) = (settings.daily_request_limit, settings.daily_token_limit);
    let budget = settings.daily_usd_limit;
    if budget > 0.0 && app.db.spend_today().0 >= budget {
        return Some(limited(client, "daily budget spent (set on the Settings page)"));
    }
    if requests == 0 && tokens == 0 {
        return None;
    }
    let (used_requests, used_tokens) = app.db.usage_today().ok()?;
    if (requests == 0 || used_requests < requests) && (tokens == 0 || used_tokens < tokens) {
        return None;
    }
    Some(limited(client, "daily limit reached (set on the Settings page)"))
}

fn cache_get(app: &App, key: &str, ttl: u64) -> Option<Bytes> {
    let cache = app.cache.lock().unwrap_or_else(|e| e.into_inner());
    cache.get(key).filter(|(at, _)| at.elapsed().as_secs() < ttl).map(|(_, b)| b.clone())
}

async fn cache_put(app: &App, key: String, response: Response, ttl: u64) -> Response {
    let (parts, body) = response.into_parts();
    let Ok(bytes) = axum::body::to_bytes(body, 32 * 1024 * 1024).await else {
        return error(Client::Openai, StatusCode::BAD_GATEWAY, "could not read the reply");
    };
    if parts.status.is_success() && bytes.len() <= CACHE_ITEM_BYTES {
        let mut cache = app.cache.lock().unwrap_or_else(|e| e.into_inner());
        cache.retain(|_, (at, _)| at.elapsed().as_secs() < ttl);
        if cache.len() >= CACHE_ENTRIES {
            if let Some(oldest) = cache.iter().min_by_key(|(_, (at, _))| *at).map(|(k, _)| k.clone()) {
                cache.remove(&oldest);
            }
        }
        cache.insert(key, (Instant::now(), bytes.clone()));
    }
    Response::from_parts(parts, Body::from(bytes))
}

async fn responses_api(State(app): St, headers: HeaderMap, body: Bytes) -> Response {
    chat(app, Client::Responses, headers, body).await
}

/// Rough size estimate (4 characters per token); providers count differently.
async fn count_tokens(State(app): St, headers: HeaderMap, Json(body): Json<Value>) -> Response {
    if !authorized(&headers, &app.api_key) {
        return error(Client::Claude, StatusCode::UNAUTHORIZED, "invalid gateway key");
    }
    let chars: usize = ["system", "messages", "tools"].iter().filter(|k| !body[**k].is_null()).map(|k| body[*k].to_string().chars().count()).sum();
    Json(json!({"input_tokens": chars.div_ceil(4)})).into_response()
}

/// Send a tiny chat with one saved key. A public model list would not prove the key works.
async fn test_connection(State(app): St, Path(id): Path<i64>) -> Response {
    let Ok(Some((provider, api_key))) = app.db.connection(id) else {
        return error(Client::Openai, StatusCode::NOT_FOUND, "not found");
    };
    let Some(p) = app.providers().into_iter().find(|p| p.id == provider) else {
        return bad("unknown provider");
    };
    let models = crate::catalog::list(&app.http, &p, &api_key).await;
    let Some(model) = models.iter().find(|m| m.free).or_else(|| models.first()).map(|m| m.id.clone()) else {
        return bad("this provider lists no models to test with");
    };
    let pivot = json!({"model": model, "messages": [{"role": "user", "content": "Say ok."}], "max_tokens": 16});
    let body = match p.format {
        Format::Openai => pivot,
        Format::Claude => translate::openai_to_claude_request(&pivot),
        Format::Gemini => translate::openai_to_gemini_request(&pivot),
    };
    let account = Account { id, api_key };
    let started = Instant::now();
    let call = send(upstream_request(&app, &p, &account, &model, body, false, &HeaderMap::new()));
    let (status, message) = match tokio::time::timeout(Duration::from_secs(30), call).await {
        Ok(Ok(res)) => {
            let status = res.status().as_u16();
            let mut text = res.text().await.unwrap_or_default();
            if !account.api_key.is_empty() {
                text = text.replace(&account.api_key, "***");
            }
            (status, if status < 300 { "key works".to_string() } else { text.chars().take(300).collect() })
        }
        Ok(Err(e)) => (502, e.without_url().to_string()),
        Err(_) => (504, "no reply within 30s".to_string()),
    };
    Json(json!({"ok": status < 300, "status": status, "message": message, "model": model, "latency_ms": started.elapsed().as_millis() as u64})).into_response()
}

async fn export_config(State(app): St, Query(q): Query<HashMap<String, String>>) -> Response {
    let keys = q.get("keys").is_some_and(|v| v == "1");
    let providers: Vec<Value> = app.db.custom_providers().unwrap_or_default().into_iter()
        .map(|p| json!({"id": p.id, "format": p.format, "url": p.url, "no_auth": p.no_auth}))
        .collect();
    let combos: Vec<Value> = app.db.combos().unwrap_or_default().into_iter().map(|(n, m)| json!({"name": n, "models": m})).collect();
    let connections: Vec<Value> = app.db.all_connections().unwrap_or_default().into_iter()
        .map(|(provider, name, api_key, priority, enabled)| {
            let mut c = json!({"provider": provider, "name": name, "priority": priority, "enabled": enabled});
            if keys {
                c["api_key"] = json!(api_key);
            }
            c
        })
        .collect();
    Json(json!({"version": 1, "settings": app.db.settings(), "providers": providers, "combos": combos, "connections": connections})).into_response()
}

/// Adds or replaces what the file names; nothing is deleted.
async fn import_config(State(app): St, Json(b): Json<Value>) -> Response {
    if b["version"] != 1 {
        return bad("not a Bull Proxy export (version 1)");
    }
    let mut counts = [0u64; 3];
    let mut skipped = Vec::new();
    for p in b["providers"].as_array().into_iter().flatten() {
        if put_provider(State(app.clone()), Json(p.clone())).await.status().is_success() {
            counts[0] += 1;
        } else {
            skipped.push(format!("provider {}", p["id"].as_str().unwrap_or("?")));
        }
    }
    for c in b["combos"].as_array().into_iter().flatten() {
        if put_combo(State(app.clone()), Json(c.clone())).await.status().is_success() {
            counts[1] += 1;
        } else {
            skipped.push(format!("route {}", c["name"].as_str().unwrap_or("?")));
        }
    }
    let have = app.db.all_connections().unwrap_or_default();
    let providers = app.providers();
    for c in b["connections"].as_array().into_iter().flatten() {
        let provider = c["provider"].as_str().unwrap_or("");
        let key = c["api_key"].as_str().unwrap_or("");
        let known = providers.iter().find(|p| p.id == provider);
        if known.is_none() || (key.is_empty() && !known.is_some_and(|p| p.no_auth)) {
            skipped.push(format!("key for {provider} (no key in file or unknown provider)"));
            continue;
        }
        if have.iter().any(|(p, _, k, ..)| p == provider && k == key) {
            continue;
        }
        if let Ok(id) = app.db.add_connection(provider, c["name"].as_str().unwrap_or(""), key, c["priority"].as_i64().unwrap_or(100)) {
            if c["enabled"] == false {
                let _ = app.db.set_enabled(id, false);
            }
            counts[2] += 1;
        }
    }
    if let Ok(settings) = serde_json::from_value::<savers::Settings>(b["settings"].clone()) {
        if settings.check().is_ok() {
            let _ = app.db.put_settings(&settings);
        } else {
            skipped.push("settings".into());
        }
    }
    Json(json!({"providers": counts[0], "routes": counts[1], "keys": counts[2], "skipped": skipped})).into_response()
}

async fn openai_chat(State(app): St, headers: HeaderMap, body: Bytes) -> Response {
    chat(app, Client::Openai, headers, body).await
}

async fn claude_messages(State(app): St, headers: HeaderMap, body: Bytes) -> Response {
    chat(app, Client::Claude, headers, body).await
}

async fn embeddings(State(app): St, headers: HeaderMap, Json(mut body): Json<Value>) -> Response {
    let settings = app.db.settings();
    let found = guard::apply(&settings, &mut body);
    if settings.guard == "block" && !found.is_empty() {
        return error(Client::Openai, StatusCode::BAD_REQUEST, &format!("blocked by guardrails: {}", found.join(", ")));
    }
    let c = Client::Openai;
    if !authorized(&headers, &app.api_key) {
        return error(c, StatusCode::UNAUTHORIZED, "invalid gateway key");
    }
    if let Some(res) = over_limit(&app, &app.db.settings(), c) {
        return res;
    }
    let providers = app.providers();
    let Some((p, name)) = body["model"].as_str().and_then(|m| split_model(&providers, m)) else {
        return error(c, StatusCode::NOT_FOUND, "use provider/model");
    };
    let Some(url) = p.embeddings_url() else {
        return error(c, StatusCode::BAD_REQUEST, "this provider has no OpenAI-compatible embeddings endpoint");
    };
    body["model"] = json!(name);
    let mut accounts = app.db.accounts(&p.id).unwrap_or_default();
    if accounts.is_empty() && p.no_auth {
        accounts.push(Account { id: 0, api_key: String::new() });
    }
    let key = format!("{}/{name}", p.id);
    let mut last = (StatusCode::NOT_FOUND, "no usable connection".to_string());
    for account in accounts {
        if app.cooldowns.remaining(account.id, &key).is_some() {
            continue;
        }
        let mut req = app.http.post(&url).json(&body);
        if !account.api_key.is_empty() {
            req = req.bearer_auth(&account.api_key);
        }
        let (verdict, status, text) = match send(req).await {
            Ok(res) => {
                let status = res.status().as_u16();
                let success = res.status().is_success();
                match res.bytes().await {
                    Ok(b) if success => {
                        app.db.record(&p.id, &name, account.id, 0, 0, "ok", Extra::default());
                        return ([(header::CONTENT_TYPE, "application/json")], b).into_response();
                    }
                    Ok(b) => {
                        let mut text = String::from_utf8_lossy(&b).into_owned();
                        if !account.api_key.is_empty() {
                            text = text.replace(&account.api_key, "***");
                        }
                        (classify(status, &text), status, text)
                    }
                    Err(e) => (Verdict::Cooldown(30), 502, e.without_url().to_string()),
                }
            }
            Err(e) => (Verdict::Cooldown(30), 502, e.without_url().to_string()),
        };
        app.cooldowns.fail(account.id, &key, &verdict, None);
        app.db.record(&p.id, &name, account.id, 0, 0, "failed", Extra { error: Some(text.chars().take(300).collect()), ..Extra::default() });
        last = (StatusCode::from_u16(status).unwrap_or(StatusCode::BAD_GATEWAY), text);
        if verdict == Verdict::Request {
            break;
        }
    }
    error(c, last.0, &last.1)
}

async fn models(State(app): St, headers: HeaderMap) -> Response {
    if !authorized(&headers, &app.api_key) {
        return error(Client::Openai, StatusCode::UNAUTHORIZED, "invalid gateway key");
    }
    let mut data: Vec<Value> = app.db.combos().unwrap_or_default().into_iter()
        .map(|(name, _)| json!({"id": name, "object": "model", "owned_by": "combo"}))
        .collect();
    data.extend(auto::NAMES.iter().map(|id| json!({"id": id, "object": "model", "owned_by": "combo"})));
    for m in catalog(&app).await.into_iter().filter(|m| m.ready) {
        data.push(json!({"id": m.id, "object": "model", "owned_by": m.provider}));
    }
    Json(json!({"object": "list", "data": data})).into_response()
}

#[derive(serde::Serialize)]
struct Model {
    id: String,
    provider: String,
    /// A key is saved, or none is needed.
    ready: bool,
    free: bool,
    /// Dollars per token [input, output]; absent when the provider does not publish it.
    price: Option<[f64; 2]>,
}

async fn catalog(app: &App) -> Vec<Model> {
    let providers = app.providers();
    let lists = providers.iter().map(|p| async move {
        let key = app.db.accounts(&p.id).ok().and_then(|a| a.into_iter().next()).map(|a| a.api_key);
        let models = crate::catalog::list(&app.http, p, key.as_deref().unwrap_or("")).await;
        // A keyless provider with both kinds (Kilo) only serves its free ones without a key.
        let open = |free: bool| key.is_some() || (p.no_auth && (free || p.id != "kilo-gateway"));
        models.into_iter().map(|m| Model { id: format!("{}/{}", p.id, m.id), provider: p.id.clone(), ready: open(m.free), free: m.free, price: m.price }).collect::<Vec<_>>()
    });
    futures_util::future::join_all(lists).await.into_iter().flatten().collect()
}

async fn admin_catalog(State(app): St) -> Response {
    Json(catalog(&app).await).into_response()
}

// ---------- admin ----------

async fn admin_guard(State(app): St, req: axum::extract::Request, next: axum::middleware::Next) -> Response {
    if !authorized(req.headers(), &app.admin_key) {
        return error(Client::Openai, StatusCode::UNAUTHORIZED, "invalid admin key");
    }
    next.run(req).await
}

fn done<T: serde::Serialize>(r: rusqlite::Result<T>) -> Response {
    match r {
        Ok(v) => Json(v).into_response(),
        Err(e) => error(Client::Openai, StatusCode::INTERNAL_SERVER_ERROR, &e.to_string()),
    }
}

fn found(r: rusqlite::Result<bool>) -> Response {
    match r {
        Ok(true) => StatusCode::NO_CONTENT.into_response(),
        Ok(false) => error(Client::Openai, StatusCode::NOT_FOUND, "not found"),
        Err(e) => error(Client::Openai, StatusCode::INTERNAL_SERVER_ERROR, &e.to_string()),
    }
}

fn bad(m: &str) -> Response {
    error(Client::Openai, StatusCode::BAD_REQUEST, m)
}

fn valid_id(id: &str) -> bool {
    !id.is_empty() && id.len() <= 64 && id.chars().all(|c| c.is_ascii_alphanumeric() || "-_.".contains(c))
}

async fn add_connection(State(app): St, Json(b): Json<Value>) -> Response {
    let provider = b["provider"].as_str().unwrap_or("");
    let key = b["api_key"].as_str().unwrap_or("").trim();
    let Some(p) = app.providers().into_iter().find(|p| p.id == provider) else {
        return bad("unknown provider");
    };
    if key.is_empty() && !p.no_auth {
        return bad("api_key is required");
    }
    done(app.db.add_connection(provider, b["name"].as_str().unwrap_or(""), key, b["priority"].as_i64().unwrap_or(100)).map(|id| json!({"id": id})))
}

async fn put_provider(State(app): St, Json(b): Json<Value>) -> Response {
    let id = b["id"].as_str().unwrap_or("");
    let url = b["url"].as_str().unwrap_or("");
    let Ok(format) = serde_json::from_value::<Format>(b.get("format").cloned().unwrap_or(json!("openai"))) else {
        return bad("format must be openai, claude or gemini");
    };
    if !valid_id(id) || !(url.starts_with("https://") || url.starts_with("http://")) {
        return bad("id and an http(s) url are required");
    }
    if app.builtin.iter().any(|p| p.id == id) {
        return bad("that id belongs to a built-in provider"); // stops stored keys being redirected
    }
    done(app.db.put_provider(id, format, url, b["no_auth"] == true).map(|_| json!({"id": id})))
}

async fn put_combo(State(app): St, Json(b): Json<Value>) -> Response {
    let name = b["name"].as_str().unwrap_or("");
    let models: Vec<String> = b["models"].as_array().map(|a| a.iter().filter_map(|m| m.as_str().map(String::from)).collect()).unwrap_or_default();
    if !valid_id(name) || models.is_empty() || models.iter().any(|m| !m.contains('/')) {
        return bad("name and a non-empty list of provider/model are required");
    }
    done(app.db.put_combo(name, &models).map(|_| json!({"name": name})))
}

// ---------- MCP ----------

/// Header and environment values are secrets: only their names are shown.
async fn list_mcp(State(app): St) -> Response {
    let servers = match app.db.mcp_servers() {
        Ok(s) => s,
        Err(e) => return error(Client::Openai, StatusCode::INTERNAL_SERVER_ERROR, &e.to_string()),
    };
    let rows = servers.iter().map(|(name, c, enabled)| {
        let app = &app;
        async move {
            let mut row = json!({"name": name, "enabled": enabled, "url": c.url.split('?').next(), "command": c.command, "args": c.args,
                "header_names": c.headers.keys().collect::<Vec<_>>(), "env_names": c.env.keys().collect::<Vec<_>>()});
            if *enabled {
                match app.mcp.tools(&app.http, name, c).await {
                    Ok(t) => row["tools"] = t.iter().filter_map(|t| t["name"].as_str()).collect::<Vec<_>>().into(),
                    Err(e) => row["error"] = e.message.into(),
                }
            }
            row
        }
    });
    Json(futures_util::future::join_all(rows).await).into_response()
}

/// Admin key only: a `command` runs a program on this machine.
async fn put_mcp(State(app): St, Json(mut b): Json<Value>) -> Response {
    let name = b.as_object_mut().and_then(|o| o.remove("name")).and_then(|n| n.as_str().map(String::from)).unwrap_or_default();
    let Ok(config) = serde_json::from_value::<mcp::Config>(b) else {
        return bad("expected name and url, headers, or command, args, env");
    };
    if !mcp::valid_name(&name) {
        return bad("name: letters, digits, - and single _ (no __)");
    }
    if let Err(e) = config.check() {
        return bad(e);
    }
    app.mcp.forget(&name);
    done(app.db.put_mcp(&name, &config).map(|_| json!({"name": name})))
}

/// A browser page from another site must not reach the tools through this machine.
fn local_origin(headers: &HeaderMap) -> bool {
    let Some(origin) = headers.get(header::ORIGIN) else { return true };
    let host = origin.to_str().ok().and_then(|o| o.split_once("://")).map(|(_, h)| h).unwrap_or_default();
    let host = match host.strip_prefix('[') {
        Some(v6) => v6.split(']').next().unwrap_or_default(),
        None => host.split(':').next().unwrap_or_default(),
    };
    matches!(host, "localhost" | "127.0.0.1" | "::1")
}

async fn mcp_endpoint(State(app): St, headers: HeaderMap, body: Bytes) -> Response {
    fn reply(status: StatusCode, id: &Value, code: i64, message: &str) -> Response {
        (status, Json(json!({"jsonrpc": "2.0", "id": id, "error": {"code": code, "message": message}}))).into_response()
    }
    if !local_origin(&headers) {
        return reply(StatusCode::FORBIDDEN, &Value::Null, -32600, "origin not allowed");
    }
    if !authorized(&headers, &app.api_key) {
        return reply(StatusCode::UNAUTHORIZED, &Value::Null, -32600, "invalid gateway key");
    }
    let Ok(message) = serde_json::from_slice::<Value>(&body) else {
        return reply(StatusCode::BAD_REQUEST, &Value::Null, -32700, "not JSON");
    };
    let Some(method) = message["method"].as_str() else {
        return reply(StatusCode::BAD_REQUEST, &message["id"], -32600, "expected one request or notification");
    };
    let Some(id) = message.get("id") else { return StatusCode::ACCEPTED.into_response() };
    let params = &message["params"];
    let header_text = |name: &str| headers.get(name).and_then(|v| v.to_str().ok());
    // 2026-07-28 names the version in `_meta`, and repeats it and the method in headers.
    let stated = params["_meta"]["io.modelcontextprotocol/protocolVersion"].as_str();
    let modern = stated.is_some() || header_text("mcp-protocol-version") == Some(mcp::MODERN);
    if modern {
        if stated.is_some_and(|v| v != mcp::MODERN) {
            return (StatusCode::BAD_REQUEST, Json(json!({"jsonrpc": "2.0", "id": id, "error": {"code": -32022, "message": "unsupported protocol version",
                "data": {"supported": mcp::VERSIONS, "requested": stated}}}))).into_response();
        }
        let name_ok = method != "tools/call" || header_text("mcp-name") == params["name"].as_str();
        if header_text("mcp-protocol-version") != stated || header_text("mcp-method") != Some(method) || !name_ok {
            return reply(StatusCode::BAD_REQUEST, id, -32020, "headers do not match the request body");
        }
    }
    let servers = || app.db.mcp_servers().unwrap_or_default().into_iter().filter(|s| s.2);
    let result = match method {
        "initialize" => {
            let asked = params["protocolVersion"].as_str().unwrap_or_default();
            let version = mcp::VERSIONS[1..].iter().find(|v| **v == asked).unwrap_or(&mcp::VERSIONS[1]);
            json!({"protocolVersion": version, "capabilities": {"tools": {}}, "serverInfo": {"name": "bullproxy", "version": env!("CARGO_PKG_VERSION")}})
        }
        "ping" => json!({}),
        "server/discover" => json!({"supportedVersions": mcp::VERSIONS, "capabilities": {"tools": {}}, "ttlMs": 0, "cacheScope": "private"}),
        "tools/list" => {
            let all: Vec<_> = servers().collect();
            // A server that fails is left out; the dashboard shows why.
            let lists = futures_util::future::join_all(all.iter().map(|(name, config, _)| app.mcp.tools(&app.http, name, config))).await;
            let tools: Vec<Value> = all.iter().zip(lists).flat_map(|((server, _, _), list)| {
                list.unwrap_or_default().into_iter().filter_map(move |mut tool| {
                    let name = format!("{server}__{}", tool["name"].as_str()?);
                    tool["name"] = name.into();
                    Some(tool)
                })
            }).collect();
            json!({"tools": tools, "ttlMs": 0, "cacheScope": "private"})
        }
        "tools/call" => {
            let full = params["name"].as_str().unwrap_or_default();
            let Some((server, tool)) = full.split_once("__") else { return reply(StatusCode::OK, id, -32602, "unknown tool") };
            let Some((name, config, _)) = servers().find(|s| s.0 == server) else { return reply(StatusCode::OK, id, -32602, "unknown tool") };
            let call = json!({"name": tool, "arguments": params.get("arguments").cloned().unwrap_or_else(|| json!({}))});
            match app.mcp.request(&app.http, &name, &config, "tools/call", call).await {
                Ok(result) => result,
                Err(e) => return reply(StatusCode::OK, id, e.code, &format!("{server}: {}", e.message)),
            }
        }
        _ => return reply(if modern { StatusCode::NOT_FOUND } else { StatusCode::OK }, id, -32601, "method not found"),
    };
    Json(json!({"jsonrpc": "2.0", "id": id, "result": mcp::complete(result)})).into_response()
}

/// Dashboard files are compiled into the binary.
fn asset(kind: &'static str, body: &'static str) -> Response {
    let csp = "default-src 'self'; style-src 'self' 'unsafe-inline'; frame-ancestors 'none'";
    ([(header::CONTENT_TYPE, kind), (header::CONTENT_SECURITY_POLICY, csp), (header::CACHE_CONTROL, "no-cache")], body).into_response()
}

pub fn router(app: Arc<App>) -> Router {
    let admin = Router::new()
        .route("/connections", get(|State(a): St| async move { done(a.db.list_connections()) }).post(add_connection))
        .route("/connections/{id}/test", post(test_connection))
        .route("/export", get(export_config))
        .route("/import", post(import_config))
        .route("/connections/{id}", patch(|State(a): St, Path(id): Path<i64>, Json(b): Json<Value>| async move {
            match b["enabled"].as_bool() {
                Some(e) => found(a.db.set_enabled(id, e)),
                None => bad("`enabled` is required"),
            }
        }).delete(|State(a): St, Path(id): Path<i64>| async move { found(a.db.delete_connection(id)) }))
        .route("/providers", get(|State(a): St| async move { Json(a.providers()) }).post(put_provider))
        .route("/providers/{id}", delete(|State(a): St, Path(id): Path<String>| async move { found(a.db.delete_provider(&id)) }))
        .route("/combos", get(|State(a): St| async move { done(a.db.combos().map(|c| c.into_iter().map(|(name, models)| json!({"name": name, "models": models})).collect::<Vec<_>>())) }).post(put_combo))
        .route("/combos/{name}", delete(|State(a): St, Path(n): Path<String>| async move { found(a.db.delete_combo(&n)) }))
        .route("/sessions", get(|State(a): St| async move { done(a.db.sessions()) }))
        .route("/gateway-key", get(|State(a): St| async move { Json(json!({"api_key": a.api_key})) }))
        .route("/sessions/{id}", get(|State(a): St, Path(id): Path<String>| async move { done(a.db.session(&id)) })
            .delete(|State(a): St, Path(id): Path<String>| async move { found(a.db.delete_session(&id)) }))
        .route("/settings", get(|State(a): St| async move {
            Json({
            let (spent, unpriced) = a.db.spend_today();
            json!({"settings": a.db.settings(), "bytes_saved": a.saved.load(Ordering::Relaxed), "spent_today": spent, "unpriced_today": unpriced})
        })
        }).put(|State(a): St, Json(s): Json<savers::Settings>| async move {
            match s.check() {
                Ok(()) => done(a.db.put_settings(&s).map(|_| s)),
                Err(e) => bad(e),
            }
        }))
        .route("/mcp", get(list_mcp).post(put_mcp))
        .route("/mcp/{name}", patch(|State(a): St, Path(n): Path<String>, Json(b): Json<Value>| async move {
            let Some(enabled) = b["enabled"].as_bool() else { return bad("`enabled` is required") };
            if !enabled {
                a.mcp.forget(&n);
            }
            found(a.db.enable_mcp(&n, enabled))
        }).delete(|State(a): St, Path(n): Path<String>| async move {
            a.mcp.forget(&n);
            found(a.db.delete_mcp(&n))
        }))
        .route("/catalog", get(admin_catalog))
        .route("/usage", get(|State(a): St| async move { done(a.db.usage_summary()) }))
        .route("/usage/recent", get(|State(a): St| async move { done(a.db.usage_recent()) }))
        .route("/live", get(|State(a): St| async move {
            let active = a.live.lock().unwrap_or_else(|e| e.into_inner()).clone();
            done(a.db.usage_recent().map(|r| json!({"active": active, "recent": r.as_array().map(|l| l.iter().take(12).collect::<Vec<_>>())})))
        }))
        .route("/usage/daily", get(|State(a): St| async move { done(a.db.usage_daily()) }))
        .route_layer(axum::middleware::from_fn_with_state(app.clone(), admin_guard));
    Router::new()
        .route("/", get(|| async { asset("text/html; charset=utf-8", include_str!("../web/index.html")) }))
        .route("/app.js", get(|| async { asset("text/javascript; charset=utf-8", include_str!("../web/dist/app.js")) }))
        .route("/app.css", get(|| async { asset("text/css; charset=utf-8", include_str!("../web/dist/app.css")) }))
        .route("/logos/{name}", get(|Path(n): Path<String>| async move {
            match crate::logos::get(&n) {
                Some(bytes) => ([(header::CONTENT_TYPE, "image/png"), (header::CACHE_CONTROL, "max-age=86400")], bytes).into_response(),
                None => StatusCode::NOT_FOUND.into_response(),
            }
        }))
        .route("/logo.svg", get(|| async { asset("image/svg+xml", include_str!("../web/logo.svg")) }))
        .route("/health", get(|| async { Json(json!({"ok": true})) }))
        .route("/mcp", post(mcp_endpoint))
        .route("/v1/models", get(models))
        .route("/v1/chat/completions", post(openai_chat))
        .route("/v1/messages", post(claude_messages))
        .route("/v1/messages/count_tokens", post(count_tokens))
        .route("/v1/responses", post(responses_api))
        .route("/v1/embeddings", post(embeddings))
        .nest("/admin", admin)
        .layer(DefaultBodyLimit::max(32 * 1024 * 1024))
        .with_state(app)
}
