//! Token savers, ported from 9router `open-sse/rtk` (MIT, see THIRD_PARTY.md).
//! RTK compresses tool results. Caveman, ponytail and the custom prompt add
//! instructions. Headroom is an optional external compressor. All of them fail open.

use regex_lite::Regex;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{BTreeMap, HashMap};
use std::sync::LazyLock;
use std::time::Duration;

#[derive(Serialize, Deserialize, Clone, Debug, Default)]
pub struct Pair {
    pub user: String,
    pub assistant: String,
}

#[derive(Serialize, Deserialize, Clone, Debug)]
#[serde(default)]
pub struct Settings {
    pub rtk: bool,
    pub caveman: bool,
    pub caveman_level: String,
    pub ponytail: bool,
    pub ponytail_level: String,
    pub custom_prompt: bool,
    pub custom_prompt_text: String,
    pub custom_prompt_pairs: Vec<Pair>,
    pub headroom: bool,
    pub headroom_url: String,
    pub headroom_timeout_ms: u64,
    pub headroom_user_messages: bool,
    /// Backup calls for slow replies: "always", "stream" (streaming only) or "off".
    pub hedge: String,
    /// Upstream requests allowed per UTC day; 0 means no limit.
    pub daily_request_limit: u64,
    /// Input plus output tokens allowed per UTC day; 0 means no limit.
    pub daily_token_limit: u64,
    /// Reuse the reply of an identical non-streaming request.
    pub cache: bool,
    pub cache_ttl_secs: u64,
    /// Order in which a route's candidates are tried. See `auto::STRATEGIES`.
    pub strategy: String,
    pub weights: String,
    /// Lets the `auto` routes use paid models.
    pub auto_paid: bool,
    /// USD per UTC day; 0 is off. Calls with no known price are not counted.
    pub daily_usd_limit: f64,
    /// off | mask | block. Applies to requests, not replies.
    pub guard: String,
    pub guard_secrets: bool,
    pub guard_emails: bool,
    pub guard_cards: bool,
    /// One word or phrase per line.
    pub guard_words: String,
    /// Summarise old turns of long chats. Costs one extra call.
    pub summary: bool,
    /// Empty means `auto`.
    pub summary_model: String,
    pub summary_after_tokens: u64,
    pub semantic_cache: bool,
    /// `provider/model` of an embeddings model.
    pub semantic_model: String,
    pub semantic_threshold: f64,
}

impl Default for Settings {
    // 9router's defaults: only RTK is on.
    fn default() -> Self {
        Settings {
            rtk: true,
            caveman: false,
            caveman_level: "full".into(),
            ponytail: false,
            ponytail_level: "full".into(),
            custom_prompt: false,
            custom_prompt_text: String::new(),
            custom_prompt_pairs: Vec::new(),
            headroom: false,
            headroom_url: "http://localhost:8787".into(),
            headroom_timeout_ms: 3000,
            headroom_user_messages: false,
            hedge: "always".into(),
            daily_request_limit: 0,
            daily_token_limit: 0,
            cache: false,
            cache_ttl_secs: 600,
            strategy: "priority".into(),
            weights: String::new(),
            auto_paid: false,
            daily_usd_limit: 0.0,
            guard: "off".into(),
            guard_secrets: true,
            guard_emails: true,
            guard_cards: true,
            guard_words: String::new(),
            summary: false,
            summary_model: String::new(),
            summary_after_tokens: 8000,
            semantic_cache: false,
            semantic_model: String::new(),
            semantic_threshold: 0.95,
        }
    }
}

static PROMPTS: LazyLock<Value> = LazyLock::new(|| serde_json::from_str(include_str!("prompts.json")).expect("prompts.json"));

impl Settings {
    pub fn check(&self) -> Result<(), &'static str> {
        if PROMPTS["caveman"][&self.caveman_level].is_null() {
            return Err("unknown caveman level");
        }
        if PROMPTS["ponytail"][&self.ponytail_level].is_null() {
            return Err("unknown ponytail level");
        }
        if !self.headroom_url.starts_with("http://") && !self.headroom_url.starts_with("https://") {
            return Err("headroom URL must start with http:// or https://");
        }
        if !["always", "stream", "off"].contains(&self.hedge.as_str()) {
            return Err("hedge must be always, stream or off");
        }
        if !crate::auto::STRATEGIES.contains(&self.strategy.as_str()) {
            return Err("unknown routing strategy");
        }
        if crate::auto::weights(&self.weights).is_none() {
            return Err("weights must look like provider=2, other=1");
        }
        if !(0.0..=100_000.0).contains(&self.daily_usd_limit) {
            return Err("the daily budget must be between 0 and 100000 USD");
        }
        if !["off", "mask", "block"].contains(&self.guard.as_str()) {
            return Err("guardrails must be off, mask or block");
        }
        if self.summary_after_tokens < 500 {
            return Err("summaries must start at 500 tokens or more");
        }
        if self.semantic_cache && !self.semantic_model.contains('/') {
            return Err("the semantic cache needs an embeddings model as provider/model");
        }
        if !(0.8..=1.0).contains(&self.semantic_threshold) {
            return Err("the similarity threshold must be between 0.8 and 1");
        }
        Ok(())
    }
}

#[derive(Clone, Copy, PartialEq)]
pub enum Shape {
    Openai,
    Claude,
}

/// RTK, then headroom, on both copies of the request. Returns bytes removed.
/// `raw` is the client's own body; `pivot` is the OpenAI form of it.
pub async fn compress(s: &Settings, http: &reqwest::Client, shape: Shape, raw: &mut Value, pivot: &mut Value) -> u64 {
    let mut saved = 0;
    if s.rtk {
        // Translation drops `is_error`, so remember failed calls before touching the pivot.
        let failed = error_ids(raw);
        let a = rtk(raw);
        let b = rtk_except(pivot, &failed);
        saved = a.max(b) as u64;
    }
    // Headroom only reads OpenAI messages; a Claude body would lose fields on the way back.
    if s.headroom && shape == Shape::Openai {
        if let Some(messages) = headroom(s, http, pivot).await {
            let size = |v: &Value| v.to_string().len() as u64;
            saved += size(&pivot["messages"]).saturating_sub(size(&json!(messages)));
            pivot["messages"] = json!(messages);
            raw["messages"] = pivot["messages"].clone();
        }
    }
    saved
}

/// Add the enabled instructions. Run after `compress`.
pub fn inject(s: &Settings, shape: Shape, body: &mut Value) {
    let custom = s.custom_prompt && !s.custom_prompt_text.trim().is_empty();
    if s.custom_prompt {
        add_pairs(body, &s.custom_prompt_pairs);
    }
    let mut prompts = Vec::new();
    if s.caveman {
        prompts.extend(PROMPTS["caveman"][&s.caveman_level].as_str());
    }
    if s.ponytail {
        prompts.extend(PROMPTS["ponytail"][&s.ponytail_level].as_str());
    }
    if custom {
        prompts.push(&s.custom_prompt_text);
    }
    for p in prompts {
        match shape {
            Shape::Openai => system_openai(body, p),
            Shape::Claude => system_claude(body, p),
        }
    }
}

// ---------- system prompt injection ----------

fn has_prompt(haystack: &str, prompt: &str) -> bool {
    haystack == prompt || haystack.split("\n\n").any(|p| p == prompt)
}

fn is_system(m: &Value) -> bool {
    matches!(m["role"].as_str(), Some("system" | "developer"))
}

fn system_openai(body: &mut Value, prompt: &str) {
    let Some(messages) = body["messages"].as_array_mut() else { return };
    let present = messages.iter().filter(|m| is_system(m)).any(|m| match &m["content"] {
        Value::String(s) => has_prompt(s, prompt),
        Value::Array(parts) => parts.iter().any(|p| p["text"].as_str().is_some_and(|t| has_prompt(t, prompt))),
        _ => false,
    });
    if present {
        return;
    }
    match messages.iter_mut().find(|m| is_system(m)) {
        Some(m) => match &mut m["content"] {
            Value::String(s) if !s.is_empty() => *s = format!("{s}\n\n{prompt}"),
            Value::Array(parts) => parts.push(json!({"type": "text", "text": prompt})),
            other => *other = json!(prompt),
        },
        None => messages.insert(0, json!({"role": "system", "content": prompt})),
    }
}

fn system_claude(body: &mut Value, prompt: &str) {
    let Some(body) = body.as_object_mut() else { return };
    match body.get_mut("system") {
        Some(Value::String(s)) => {
            if !has_prompt(s, prompt) {
                *s = if s.is_empty() { prompt.into() } else { format!("{s}\n\n{prompt}") };
            }
        }
        Some(Value::Array(blocks)) => {
            if blocks.iter().any(|b| b["text"] == prompt) {
                return;
            }
            // Before the last cache breakpoint, so the cached prefix stays stable.
            let mut at = blocks.iter().rposition(|b| !b["cache_control"].is_null()).unwrap_or(blocks.len());
            // Anthropic OAuth requires its identity block to stay first.
            if blocks.get(at).and_then(|b| b["text"].as_str()).is_some_and(|t| t.starts_with("You are Claude Code")) {
                at += 1;
            }
            blocks.insert(at, json!({"type": "text", "text": prompt}));
        }
        _ => {
            body.insert("system".into(), json!(prompt));
        }
    }
}

/// Example user/assistant turns, placed after the system messages.
fn add_pairs(body: &mut Value, pairs: &[Pair]) {
    let Some(messages) = body["messages"].as_array_mut() else { return };
    let start = messages.iter().take_while(|m| is_system(m)).count();
    let Some(first) = messages.get(start) else { return };
    if first["role"] == "tool" || first["content"][0]["type"] == "tool_result" {
        return;
    }
    let prefix: Vec<Value> = pairs
        .iter()
        .filter(|p| !p.user.is_empty() && !p.assistant.is_empty())
        .flat_map(|p| [json!({"role": "user", "content": p.user}), json!({"role": "assistant", "content": p.assistant})])
        .collect();
    if messages[start..].starts_with(&prefix) {
        return;
    }
    messages.splice(start..start, prefix);
}

// ---------- headroom ----------

async fn headroom(s: &Settings, http: &reqwest::Client, body: &Value) -> Option<Vec<Value>> {
    let before = body["messages"].as_array()?;
    let url = format!("{}/v1/compress", s.headroom_url.trim_end_matches('/'));
    let mut payload = json!({"messages": before, "model": body["model"]});
    if s.headroom_user_messages {
        payload["config"] = json!({"compress_user_messages": true});
    }
    let res = http.post(url).timeout(Duration::from_millis(s.headroom_timeout_ms)).json(&payload).send().await.ok()?;
    if !res.status().is_success() {
        return None;
    }
    let after = res.json::<Value>().await.ok()?["messages"].as_array()?.clone();
    // Reject a reply that drops, adds or reorders turns, or breaks a tool call.
    let same = after.len() == before.len()
        && after.iter().zip(before).all(|(a, b)| ["role", "tool_call_id", "tool_calls"].iter().all(|k| a[*k] == b[*k]));
    same.then_some(after)
}

// ---------- RTK ----------

const MIN_COMPRESS: usize = 500;
const RAW_CAP: usize = 10 * 1024 * 1024;
const NORMALIZE_MIN: usize = 400;
const DETECT_WINDOW: usize = 1024;
/// Never rewrite file contents the model may quote back in a later edit.
const READ_TOOLS: [&str; 6] = ["read", "read_file", "readfile", "read_file_v2", "view", "view_file"];

/// Length as JavaScript counts it, so the thresholds match 9router.
fn units(s: &str) -> usize {
    s.encode_utf16().count()
}

/// Compress tool results in place (OpenAI `tool` messages and Claude `tool_result`
/// blocks). Returns the characters removed.
pub fn rtk(body: &mut Value) -> usize {
    rtk_except(body, &[])
}

fn error_ids(body: &Value) -> Vec<String> {
    body["messages"].as_array().into_iter().flatten()
        .flat_map(|m| m["content"].as_array().into_iter().flatten())
        .filter(|b| b["type"] == "tool_result" && b["is_error"] == true)
        .filter_map(|b| b["tool_use_id"].as_str().map(String::from))
        .collect()
}

fn rtk_except(body: &mut Value, failed: &[String]) -> usize {
    let Some(messages) = body["messages"].as_array_mut() else { return 0 };
    let mut names: HashMap<String, String> = HashMap::new();
    for m in messages.iter() {
        for b in m["content"].as_array().into_iter().flatten().filter(|b| b["type"] == "tool_use") {
            if let (Some(id), Some(n)) = (b["id"].as_str(), b["name"].as_str()) {
                names.insert(id.into(), n.into());
            }
        }
        for c in m["tool_calls"].as_array().into_iter().flatten() {
            if let (Some(id), Some(n)) = (c["id"].as_str(), c["function"]["name"].as_str()) {
                names.insert(id.into(), n.into());
            }
        }
    }
    let name_of = |id: &Value| id.as_str().and_then(|i| names.get(i)).map(String::as_str);
    let mut saved = 0;
    for m in messages.iter_mut() {
        if m["role"] == "tool" {
            if m["tool_call_id"].as_str().is_some_and(|id| failed.iter().any(|f| f == id)) {
                continue;
            }
            let tool = name_of(&m["tool_call_id"]);
            text_or_parts(&mut m["content"], tool, &mut saved);
            continue;
        }
        let Some(blocks) = m.get_mut("content").and_then(Value::as_array_mut) else { continue };
        for b in blocks.iter_mut().filter(|b| b["type"] == "tool_result" && b["is_error"] != true) {
            let tool = name_of(&b["tool_use_id"]);
            if let Some(content) = b.get_mut("content") {
                text_or_parts(content, tool, &mut saved);
            }
        }
    }
    saved
}

fn text_or_parts(content: &mut Value, tool: Option<&str>, saved: &mut usize) {
    let mut one = |v: &mut Value| {
        let Value::String(s) = v else { return };
        // A bug in a filter must not take the request down with it.
        let out = std::panic::catch_unwind(|| compress_text(s, tool)).ok().flatten();
        if let Some(out) = out {
            *saved += units(s) - units(&out);
            *s = out;
        }
    };
    match content {
        Value::String(_) => one(content),
        Value::Array(parts) => parts.iter_mut().filter(|p| p["type"] == "text").for_each(|p| one(&mut p["text"])),
        _ => {}
    }
}

/// `None` keeps the original text.
pub fn compress_text(text: &str, tool: Option<&str>) -> Option<String> {
    let size = units(text);
    if !(MIN_COMPRESS..=RAW_CAP).contains(&size) || tool.is_some_and(|t| READ_TOOLS.contains(&t.to_lowercase().as_str())) {
        return None;
    }
    let base = match tool {
        Some(t) if !t.is_empty() => normalize(text),
        _ => text.to_string(),
    };
    let fits = |s: &str| !s.is_empty() && units(s) < size;
    match detect(&base).map(|f| f(&base)) {
        Some(out) if fits(&out) => Some(out),
        _ => fits(&base).then_some(base),
    }
}

macro_rules! re {
    ($p:expr) => {{
        static R: LazyLock<Regex> = LazyLock::new(|| Regex::new($p).expect("regex"));
        &*R
    }};
}

fn js_space(c: char) -> bool {
    c == '\u{feff}' || (c.is_whitespace() && c != '\u{85}')
}

fn trim(s: &str) -> &str {
    s.trim_matches(js_space)
}

fn trim_end(s: &str) -> &str {
    s.trim_end_matches(js_space)
}

fn strip_csi(s: &str) -> String {
    re!(r"\x1b\[[0-?]*[ -/]*[@-~]").replace_all(s, "").into_owned()
}

fn normalize(text: &str) -> String {
    if units(text) < NORMALIZE_MIN {
        return text.into();
    }
    let mut out = text.to_string();
    if out.contains('\x1b') {
        out = strip_csi(&re!(r"\x1b\][\s\S]*?(?:\x07|\x1b\\)").replace_all(&out, ""));
    }
    // Only what follows the last \r of a progress redraw was ever displayed.
    let out = out
        .split('\n')
        .map(|l| {
            let l = l.strip_suffix('\r').unwrap_or(l);
            trim_end(l.rsplit('\r').next().unwrap_or(l))
        })
        .collect::<Vec<_>>()
        .join("\n");
    if out.len() < text.len() {
        out
    } else {
        text.into()
    }
}

type Filter = fn(&str) -> String;

/// 9router disables git-log, git-diff, grep, read-numbered and smart-truncate
/// because they can drop text the model needs. Those shapes return `None` here
/// without falling through to a later filter.
fn detect(text: &str) -> Option<Filter> {
    let mut used = 0;
    let end = text.char_indices().find(|(_, c)| {
        used += c.len_utf16();
        used > DETECT_WINDOW
    });
    let head = &text[..end.map_or(text.len(), |(i, _)| i)];

    if re!(r"(?m)^[*|/\\ ]*commit [0-9a-f]{7,40}$").is_match(head) || re!(r"(?m)^diff --git |^@@ ").is_match(head) {
        return None;
    }
    if re!(r"(?m)^On branch |^nothing to commit|^Changes (not |to be )|^Untracked files:").is_match(head) {
        return Some(git_status);
    }
    if head.contains("=== test session starts") {
        return Some(pytest);
    }
    if is_go_test(head) {
        return Some(go_test);
    }
    if re!(r"(?im)^(npm (warn|error|ERR!)|yarn (warn|error)|\s*Compiling\s+\S+|\s*Downloading\s+\S+|added \d+ package|\[ERROR\]|BUILD (SUCCESS|FAILED)|\s*Finished\s+|Successfully (installed|built)|ERROR:)").is_match(head) {
        return Some(build_output);
    }
    let lines: Vec<&str> = head.split('\n').collect();
    let non_empty: Vec<&str> = lines.iter().copied().filter(|l| !trim(l).is_empty()).collect();
    let numbered = re!(r"^\s*\d+\|");

    if non_empty.len() >= 3
        && (non_empty.iter().filter(|l| numbered.is_match(l)).count() as f64) / (non_empty.len() as f64) < 0.6
        && (non_empty.iter().filter(|l| re!(r"^[ MADRCU?!][ MADRCU?!] \S").is_match(l)).count() as f64) / (non_empty.len() as f64) >= 0.6
    {
        return Some(git_status);
    }
    // grep: disabled.
    if non_empty.iter().take(5).any(|l| {
        let mut p = l.splitn(3, ':');
        let (_, n, rest) = (p.next(), p.next(), p.next());
        rest.is_some() && n.is_some_and(|n| !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit()))
    }) {
        return None;
    }
    let path_like = |l: &&str| {
        let t = trim(l);
        re!(r"^[A-Za-z]:[\\/]").is_match(t) || (!t.contains(':') && (t.starts_with('.') || t.contains('/')))
    };
    if non_empty.len() >= 3 && non_empty.iter().all(path_like) {
        return Some(find);
    }
    if re!(r"[├└]──|│  ").is_match(head) {
        return Some(tree);
    }
    if re!(r"(?m)^total \d+$").is_match(head) || re!(r"(?m)^[-dlbcps][rwx-]{9}").find_iter(head).count() >= 3 {
        return Some(ls);
    }
    if re!(r"^Result of search in '[^']*' \(total (\d+) files?\):").is_match(head) {
        return Some(search_list);
    }
    // read-numbered: disabled.
    if lines.len() >= 250 {
        let sample: Vec<&&str> = lines.iter().take(100).filter(|l| !l.is_empty()).collect();
        if sample.len() >= 5 && sample.iter().filter(|l| numbered.is_match(l)).count() as f64 / sample.len() as f64 >= 0.7 {
            return None;
        }
    }
    (non_empty.len() >= 5).then_some(dedup_log as Filter)
}

fn git_status(input: &str) -> String {
    let mut branch = String::new();
    let (mut staged, mut modified, mut untracked, mut conflicts) = (vec![], vec![], vec![], vec![]);
    let mut in_untracked = false;
    for raw in input.split('\n') {
        if trim(raw).is_empty() {
            in_untracked = false;
            continue;
        }
        if let Some(c) = re!(r"^On branch (\S+)").captures(raw) {
            branch = c[1].to_string();
            continue;
        }
        if let Some(rest) = raw.strip_prefix("##") {
            branch = rest.trim_start_matches(js_space).to_string();
            continue;
        }
        if raw.starts_with("Untracked files:") {
            in_untracked = true;
            continue;
        }
        if in_untracked {
            let path = trim(raw);
            if !path.starts_with('(') {
                untracked.push(path);
            }
            continue;
        }
        if re!(r"^[ MADRCU?!][ MADRCU?!] ").is_match(raw) {
            let (x, y, file) = (raw.as_bytes()[0], raw.as_bytes()[1], &raw[3..]);
            if x == b'?' && y == b'?' {
                untracked.push(file);
                continue;
            }
            if b"MADRC".contains(&x) {
                staged.push(file);
            } else if x == b'U' {
                conflicts.push(file);
            }
            if y == b'M' || y == b'D' {
                modified.push(file);
            }
            continue;
        }
        if let Some(c) = re!(r"^\s*(modified|new file|deleted|renamed|both modified):\s+(.+)$").captures(raw) {
            let path = trim(c.get(2).map_or("", |m| m.as_str()));
            match &c[1] {
                "both modified" => conflicts.push(path),
                "modified" | "deleted" => modified.push(path),
                _ => staged.push(path),
            }
        }
    }
    let groups = [("+ Staged", &staged), ("~ Modified", &modified), ("? Untracked", &untracked), ("conflicts", &conflicts)];
    let none = groups.iter().all(|(_, f)| f.is_empty());
    if none && branch.is_empty() && !input.to_ascii_lowercase().contains("nothing to commit") {
        return input.into();
    }
    let mut out = String::new();
    if !branch.is_empty() {
        out += &format!("* {branch}\n");
    }
    for (label, files) in groups {
        if !files.is_empty() {
            out += &format!("{label}: {} files\n", files.len());
            files.iter().for_each(|f| out += &format!("   {f}\n"));
        }
    }
    if none {
        out += "clean — nothing to commit\n";
    }
    out.trim_end_matches('\n').into()
}

fn build_output(input: &str) -> String {
    let progress = [
        (re!(r"(?i)^Compiling\s+\S+"), "Compiled", "packages"),
        (re!(r"(?i)^(Downloading|Downloaded)\s+\S+|^Fetching\s+"), "Downloaded", "packages"),
        (re!(r"(?i)^(Collecting\s+\S+|Using cached\s+\S+|Requirement already satisfied:)"), "Resolved", "pip requirement lines"),
    ];
    let mut out: Vec<String> = Vec::new();
    let mut run: Vec<&str> = Vec::new();
    let mut kind = 0;
    let flush = |run: &mut Vec<&str>, kind: usize, out: &mut Vec<String>| {
        match run.len() {
            0 => {}
            1 => out.push(run[0].into()),
            n => out.push(format!("{} {n} {}", progress[kind].1, progress[kind].2)),
        }
        run.clear();
    };
    let (mut deprecated, mut warnings) = (0, 0);
    let (mut deprecated_at, mut warnings_at) = (None, None);
    let mut blank = false;
    for line in input.split('\n') {
        let t = trim(line);
        if let Some(k) = progress.iter().position(|p| !t.is_empty() && p.0.is_match(t)) {
            if kind != k {
                flush(&mut run, kind, &mut out);
            }
            kind = k;
            run.push(line);
            blank = false;
            continue;
        }
        flush(&mut run, kind, &mut out);
        if t.is_empty() {
            if !blank {
                out.push(line.into());
            }
            blank = true;
            continue;
        }
        blank = false;
        if re!(r"(?i)^npm warn deprecated").is_match(t) {
            deprecated += 1;
            if deprecated <= 3 {
                out.push(line.into());
            } else if deprecated_at.is_none() {
                deprecated_at = Some(out.len());
                out.push(String::new());
            }
            continue;
        }
        if re!(r"(?i)^(npm|yarn) warn").is_match(t) {
            warnings += 1;
            if warnings <= 5 {
                out.push(line.into());
            } else if warnings_at.is_none() {
                warnings_at = Some(out.len());
                out.push(String::new());
            }
            continue;
        }
        out.push(line.into());
    }
    flush(&mut run, kind, &mut out);
    if let Some(i) = deprecated_at {
        out[i] = format!("... +{} more deprecated packages", deprecated - 3);
    }
    if let Some(i) = warnings_at {
        out[i] = format!("... +{} more warnings", warnings - 5);
    }
    let result = out.join("\n").trim_end_matches('\n').to_string();
    if result.is_empty() {
        input.into()
    } else {
        result
    }
}

fn dedup_log(input: &str) -> String {
    let mut out: Vec<String> = Vec::new();
    let (mut prev, mut count, mut blanks) = (None, 0usize, 0usize);
    let flush = |prev: Option<&str>, count: usize, out: &mut Vec<String>| {
        if prev.is_some() && count > 1 {
            out.push(format!("  ... ({} duplicate lines)", count - 1));
        }
    };
    for line in input.split('\n') {
        if trim(line).is_empty() {
            if blanks < 1 {
                out.push(line.into());
            }
            blanks += 1;
            flush(prev, count, &mut out);
            (prev, count) = (None, 0);
            continue;
        }
        blanks = 0;
        if prev == Some(line) {
            count += 1;
            continue;
        }
        flush(prev, count, &mut out);
        out.push(line.into());
        (prev, count) = (Some(line), 1);
    }
    flush(prev, count, &mut out);
    out.join("\n")
}

fn by_dir<'a>(paths: &[&'a str], separators: &[char]) -> BTreeMap<String, Vec<&'a str>> {
    let mut map: BTreeMap<String, Vec<&str>> = BTreeMap::new();
    for p in paths {
        let (dir, name) = match p.rfind(separators) {
            None => (".".to_string(), *p),
            Some(0) => ("/".to_string(), &p[1..]),
            Some(i) => (p[..i].to_string(), &p[i + 1..]),
        };
        map.entry(dir).or_default().push(name);
    }
    map
}

fn find(input: &str) -> String {
    let lines: Vec<&str> = input.split('\n').filter(|l| !trim(l).is_empty()).collect();
    if lines.is_empty() {
        return input.into();
    }
    let dirs = by_dir(&lines, &['/', '\\']);
    let mut out = format!("{} files in {} dirs:\n\n", lines.len(), dirs.len());
    for (dir, files) in dirs.iter().take(20) {
        out += &format!("{}/  ({})\n", dir.replace('\\', "/"), files.len());
        files.iter().take(10).for_each(|f| out += &format!("  {f}\n"));
        if files.len() > 10 {
            out += &format!("  +{}\n", files.len() - 10);
        }
    }
    if dirs.len() > 20 {
        out += &format!("\n+{} more dirs\n", dirs.len() - 20);
    }
    out
}

fn search_list(input: &str) -> String {
    let mut lines = input.split('\n');
    let header = lines.next().unwrap_or("");
    let paths: Vec<&str> = lines.filter_map(|l| trim(l).strip_prefix("- ")).collect();
    if paths.is_empty() {
        return input.into();
    }
    let dirs = by_dir(&paths, &['/']);
    let mut out = format!("{header}\n{} files in {} dirs:\n\n", paths.len(), dirs.len());
    for (dir, names) in dirs.iter().take(20) {
        out += &format!("{dir}/ ({}):\n", names.len());
        names.iter().take(10).for_each(|n| out += &format!("  {n}\n"));
        if names.len() > 10 {
            out += &format!("  +{}\n", names.len() - 10);
        }
        out.push('\n');
    }
    if dirs.len() > 20 {
        out += &format!("+{} more dirs\n", dirs.len() - 20);
    }
    out.trim_end_matches('\n').into()
}

fn human(bytes: u64) -> String {
    // Integer rounding (half up) matches JavaScript's toFixed on these values.
    let tenths = |div: u64| {
        let t = (bytes as u128 * 10 + div as u128 / 2) / div as u128;
        format!("{}.{}", t / 10, t % 10)
    };
    match bytes {
        1_048_576.. => format!("{}M", tenths(1_048_576)),
        1024.. => format!("{}K", tenths(1024)),
        _ => format!("{bytes}B"),
    }
}

const NOISE_DIRS: &[&str] = &[
    "node_modules", ".git", "target", "__pycache__", ".next", "dist", "build", ".cache", ".turbo", ".vercel",
    ".pytest_cache", ".mypy_cache", ".tox", ".venv", "venv", "env", "coverage", ".nyc_output", ".DS_Store",
    "Thumbs.db", ".idea", ".vscode", ".vs", "*.egg-info", ".eggs",
];

fn ls(input: &str) -> String {
    let date = re!(r"\s+(Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec)\s+\d{1,2}\s+(\d{4}|\d{2}:\d{2})\s+");
    let mut dirs = Vec::new();
    let mut files = Vec::new();
    let mut extensions: Vec<(&str, usize)> = Vec::new();
    for line in input.split('\n') {
        if line.starts_with("total ") || line.is_empty() {
            continue;
        }
        let Some(m) = date.find(line) else { continue };
        let name = &line[m.end()..];
        let parts: Vec<&str> = line[..m.start()].split_whitespace().collect();
        if parts.len() < 4 || name == "." || name == ".." {
            continue;
        }
        let kind = parts[0].as_bytes()[0];
        if NOISE_DIRS.contains(&name) || kind == b'd' {
            dirs.push(name);
        } else if kind == b'-' || kind == b'l' {
            let size = parts.iter().rev().find_map(|p| p.parse::<u64>().ok().filter(|n| n.to_string() == *p)).unwrap_or(0);
            let ext = match name.rfind('.') {
                Some(i) if i > 0 => &name[i..],
                _ => "no ext",
            };
            match extensions.iter_mut().find(|(e, _)| *e == ext) {
                Some((_, n)) => *n += 1,
                None => extensions.push((ext, 1)),
            }
            files.push((name, human(size)));
        }
    }
    if dirs.is_empty() && files.is_empty() {
        return input.into();
    }
    let mut out = String::new();
    dirs.iter().for_each(|d| out += &format!("{d}/\n"));
    files.iter().for_each(|(n, s)| out += &format!("{n}  {s}\n"));
    out += &format!("\nSummary: {} files, {} dirs", files.len(), dirs.len());
    if !extensions.is_empty() {
        extensions.sort_by_key(|(_, n)| std::cmp::Reverse(*n));
        let top: Vec<String> = extensions.iter().take(5).map(|(e, n)| format!("{n} {e}")).collect();
        out += &format!(" ({}", top.join(", "));
        if extensions.len() > 5 {
            out += &format!(", +{} more", extensions.len() - 5);
        }
        out.push(')');
    }
    out
}

fn tree(input: &str) -> String {
    let mut out: Vec<&str> = Vec::new();
    for line in input.split('\n') {
        let summary = line.contains("director") && line.contains("file");
        if !(summary || (trim(line).is_empty() && out.is_empty())) {
            out.push(line);
        }
    }
    while out.last().is_some_and(|l| trim(l).is_empty()) {
        out.pop();
    }
    out.join("\n")
}

fn pytest(input: &str) -> String {
    let text = if input.contains('\x1b') { strip_csi(input) } else { input.into() };
    let lines: Vec<&str> = text.split('\n').collect();
    let header = re!(r"^=+ (FAILURES|ERRORS) =+$");
    match lines.iter().position(|l| header.is_match(trim(l))) {
        Some(i) => lines[i..].join("\n").trim_end_matches('\n').into(),
        None => text,
    }
}

const TEST_ACTIONS: [&str; 11] = ["run", "pause", "cont", "pass", "bench", "fail", "output", "skip", "start", "build-output", "build-fail"];

fn event(line: &str) -> Option<Value> {
    let t = trim(line);
    let t = t.strip_prefix('\u{feff}').unwrap_or(t);
    if !t.starts_with('{') {
        return None;
    }
    let e: Value = serde_json::from_str(t).ok()?;
    e["Action"].is_string().then_some(e)
}

fn known(e: &Value) -> bool {
    e["Action"].as_str().is_some_and(|a| TEST_ACTIONS.contains(&a))
}

fn set(v: &Value) -> Option<&str> {
    v.as_str().filter(|s| !s.is_empty())
}

fn is_go_test(text: &str) -> bool {
    for line in text.split('\n') {
        let t = trim(line);
        if t.is_empty() || t.starts_with("go: downloading ") {
            continue;
        }
        let Some(e) = event(t).filter(known) else { return false };
        if set(&e["Package"]).is_some() || set(&e["Test"]).is_some() || e.get("Output").is_some() || e.get("Elapsed").is_some() {
            return true;
        }
    }
    false
}

#[derive(Default)]
struct Package {
    pass: usize,
    fail: usize,
    skip: usize,
    failed: Vec<String>,
    output: Vec<String>,
    build_import: Option<String>,
    package_failed: bool,
}

fn go_test(input: &str) -> String {
    if !is_go_test(input) {
        return input.into();
    }
    let mut packages: Vec<(String, Package)> = Vec::new();
    let mut builds: HashMap<String, Vec<String>> = HashMap::new();
    let mut outputs: HashMap<(String, String), Vec<String>> = HashMap::new();
    let mut residual = Vec::new();
    for raw in input.split('\n') {
        let Some(e) = event(raw).filter(known) else {
            if !trim(raw).is_empty() {
                residual.push(raw);
            }
            continue;
        };
        let action = e["Action"].as_str().unwrap_or("");
        if action == "build-output" {
            if let (Some(path), Some(text)) = (set(&e["ImportPath"]), e["Output"].as_str()) {
                builds.entry(path.into()).or_default().push(trim_end(text).into());
            }
            continue;
        }
        if action == "build-fail" {
            continue;
        }
        let name = set(&e["Package"]).unwrap_or("unknown").to_string();
        let i = packages.iter().position(|(n, _)| *n == name).unwrap_or_else(|| {
            packages.push((name.clone(), Package::default()));
            packages.len() - 1
        });
        let p = &mut packages[i].1;
        let test = set(&e["Test"]);
        match (action, test) {
            ("output", _) => {
                let Some(text) = e["Output"].as_str() else { continue };
                match test {
                    Some(t) => outputs.entry((name, t.into())).or_default().push(trim_end(text).into()),
                    None if !trim(text).is_empty() => p.output.push(trim_end(text).into()),
                    None => {}
                }
            }
            ("pass", Some(_)) => p.pass += 1,
            ("skip", Some(_)) => p.skip += 1,
            ("fail", Some(t)) => {
                p.fail += 1;
                p.failed.push(t.into());
            }
            ("fail", None) => match set(&e["FailedBuild"]) {
                Some(path) => p.build_import = Some(path.into()),
                None => p.package_failed = true,
            },
            _ => {}
        }
    }
    let pass: usize = packages.iter().map(|(_, p)| p.pass).sum();
    let skip: usize = packages.iter().map(|(_, p)| p.skip).sum();
    // A package-level failure after a test failure is only test2json's cascade.
    let package_only = |p: &Package| p.package_failed && p.fail == 0 && p.build_import.is_none();
    let failed: usize = packages.iter().map(|(_, p)| p.fail + usize::from(p.build_import.is_some()) + usize::from(package_only(p))).sum();
    if pass == 0 && failed == 0 {
        return input.into();
    }
    let short = |n: &str| n.rsplit('/').next().unwrap_or(n).to_string();
    let mut header = format!("Go test: {pass} passed, {failed} failed");
    if skip > 0 {
        header += &format!(", {skip} skipped");
    }
    let mut out = vec![format!("{header} in {} packages", packages.len())];
    for (name, p) in packages.iter().filter(|(_, p)| package_only(p)) {
        out.push(format!("\n{} [FAIL]", short(name)));
        out.extend(p.output.iter().map(|l| format!("  {}", trim(l))));
    }
    for (name, p) in &packages {
        let Some(import) = &p.build_import else { continue };
        out.push(format!("\n{} [build failed]", short(name)));
        let errors = builds.get(import).map(Vec::as_slice).unwrap_or_default();
        out.extend(errors.iter().map(|l| trim(l)).filter(|l| !l.is_empty() && !l.starts_with('#')).map(|l| format!("  {l}")));
    }
    for (name, p) in packages.iter().filter(|(_, p)| p.fail > 0) {
        out.push(format!("\n{} ({} passed, {} failed)", short(name), p.pass, p.fail));
        for test in &p.failed {
            out.push(format!("  [FAIL] {test}"));
            let lines = outputs.get(&(name.clone(), test.clone()));
            out.extend(lines.into_iter().flatten().map(|l| format!("     {}", trim(l))));
        }
    }
    let rest = residual.join("\n");
    let rest = rest.trim_end_matches('\n');
    if !trim(rest).is_empty() {
        out.push(format!("\n{rest}"));
    }
    out.join("\n").trim_end_matches('\n').into()
}
