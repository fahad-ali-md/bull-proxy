//! Summaries of old turns, and a semantic cache for one-question chats. Both are off
//! by default and both make extra upstream calls, which show up in the usage log.
use serde_json::{json, Value};
use std::hash::{Hash, Hasher};

/// Messages always sent in full.
const KEEP: usize = 8;
const SEMANTIC_MAX: usize = 200;

pub fn tokens(messages: &[Value]) -> u64 {
    messages.iter().map(|m| m.to_string().len() as u64).sum::<u64>() / 4
}

/// `(start, end)` of the turns to summarise. The tail starts at a user message, so a
/// tool call is never separated from its result.
pub fn split(messages: &[Value]) -> Option<(usize, usize)> {
    let start = messages.iter().take_while(|m| m["role"] == "system" || m["role"] == "developer").count();
    let end = (start..=messages.len().checked_sub(KEEP)?).rev().find(|&i| messages[i]["role"] == "user")?;
    (end > start + 1).then_some((start, end))
}

pub fn prompt(old: &[Value]) -> String {
    let text: String = old.iter().map(|m| {
        let content = m["content"].as_str().map(String::from).unwrap_or_else(|| m["content"].to_string());
        let calls = if m["tool_calls"].is_array() { format!(" [tool calls: {}]", m["tool_calls"]) } else { String::new() };
        format!("{}: {}{calls}\n", m["role"].as_str().unwrap_or("user"), content.chars().take(4000).collect::<String>())
    }).collect();
    format!("Summarise this conversation so another model can continue it. Keep names, numbers, file paths, decisions and open tasks. Reply with the summary only.\n\n{text}")
}

pub fn key(value: &impl Hash) -> u64 {
    let mut h = std::collections::hash_map::DefaultHasher::new();
    value.hash(&mut h);
    h.finish()
}

/// For a chat with one user question and no tools: `(scope, question)`. The scope
/// is everything else in the request, which must match exactly.
pub fn question(client: &str, raw: &Value) -> Option<(u64, String)> {
    if raw["tools"].is_array() || raw["functions"].is_array() {
        return None;
    }
    let messages = raw["messages"].as_array()?;
    let mut turns = messages.iter().filter(|m| m["role"] != "system" && m["role"] != "developer");
    let (only, None) = (turns.next()?, turns.next()) else { return None };
    let text = only["content"].as_str()?.to_string();
    let mut rest = raw.clone();
    rest["messages"] = json!(messages.iter().filter(|m| m["role"] != "user").collect::<Vec<_>>());
    Some((key(&(client, rest.to_string())), text))
}

pub struct Entry<T> {
    pub scope: u64,
    pub vector: Vec<f32>,
    pub at: std::time::Instant,
    pub body: T,
}

pub fn similarity(a: &[f32], b: &[f32]) -> f32 {
    let dot = |x: &[f32], y: &[f32]| x.iter().zip(y).map(|(p, q)| p * q).sum::<f32>();
    let norm = dot(a, a).sqrt() * dot(b, b).sqrt();
    if a.len() != b.len() || norm == 0.0 { 0.0 } else { dot(a, b) / norm }
}

pub fn put<T>(cache: &mut Vec<Entry<T>>, entry: Entry<T>) {
    if cache.len() >= SEMANTIC_MAX {
        cache.remove(0);
    }
    cache.push(entry);
}
