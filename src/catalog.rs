//! Live model lists, asked from each provider and cached. Falls back to the built-in list.
use crate::providers::{Format, Provider};
use serde_json::Value;
use std::collections::HashMap;
use std::sync::{LazyLock, Mutex};
use std::time::{Duration, Instant};

const TTL: Duration = Duration::from_secs(600);
const RETRY: Duration = Duration::from_secs(30);

#[derive(Clone, Debug, PartialEq)]
pub struct Entry {
    pub id: String,
    /// Costs nothing: marked so by name, tier or a zero price.
    pub free: bool,
    /// Dollars per token [input, output], when the model list publishes it.
    pub price: Option<[f64; 2]>,
}
type Cache = Mutex<HashMap<(String, String), (Instant, Vec<Entry>)>>;
static CACHE: LazyLock<Cache> = LazyLock::new(Default::default);

pub async fn list(http: &reqwest::Client, p: &Provider, key: &str) -> Vec<Entry> {
    let slot = (p.url.clone(), key.to_string());
    // An entry's time is its expiry, so a failed fetch can be retried sooner.
    let hit = CACHE.lock().unwrap_or_else(|e| e.into_inner()).get(&slot).filter(|(until, _)| Instant::now() < *until).map(|(_, m)| m.clone());
    if let Some(models) = hit {
        return models;
    }
    let mut models = fetch(http, p, key).await.unwrap_or_default();
    let mut ttl = TTL;
    if models.is_empty() {
        models = p.models.iter().map(|id| Entry { id: id.clone(), free: free(&p.id, id, &Value::Null), price: None }).collect();
        ttl = RETRY;
    }
    CACHE.lock().unwrap_or_else(|e| e.into_inner()).insert(slot, (Instant::now() + ttl, models.clone()));
    models
}

fn zero(v: Option<&Value>) -> bool {
    v.and_then(|v| v.as_f64().or_else(|| v.as_str()?.parse().ok())) == Some(0.0)
}

/// OpenRouter-style `pricing: {prompt, completion}`, dollars per token. Negative means "varies".
fn price(row: &Value) -> Option<[f64; 2]> {
    let num = |v: &Value| v.as_f64().or_else(|| v.as_str()?.parse().ok()).filter(|n: &f64| *n >= 0.0);
    let p = &row["pricing"];
    Some([num(&p["prompt"]).or_else(|| num(&p["input"]))?, num(&p["completion"]).or_else(|| num(&p["output"]))?])
}

fn free(provider: &str, id: &str, row: &Value) -> bool {
    let price = |a: &str, b: &str| zero(row.pointer(a)) && zero(row.pointer(b));
    matches!(provider, "pollinations" | "ollama")
        || id.ends_with(":free")
        || id.ends_with("-free")
        || id.ends_with("/free")
        || row["tier"] == "free"
        || price("/pricing/prompt", "/pricing/completion")
        || price("/pricing/input", "/pricing/output")
}

/// Drop models that cannot hold a text chat (embeddings, images, audio, music).
fn chats(id: &str, row: &Value) -> bool {
    const OTHER: [&str; 9] = ["embed", "rerank", "whisper", "tts", "transcri", "moderat", "image", "video", "audio"];
    let kind = ["model_type", "type"].iter().find_map(|k| row[*k].as_str()).unwrap_or("");
    let id = id.to_ascii_lowercase();
    let text_only = row.pointer("/architecture/output_modalities").and_then(Value::as_array).is_none_or(|m| m.iter().all(|v| v == "text"));
    text_only && row["supports_chat"] != false && !OTHER.iter().any(|w| kind.contains(w)) && !["embed", "rerank", "whisper", "tts"].iter().any(|w| id.contains(w))
}

fn parse(provider: &str, body: &Value) -> Option<Vec<Entry>> {
    // OpenAI and Claude use `data`, Gemini uses `models`, a few return a bare array.
    let rows = body.get("data").or_else(|| body.get("models")).unwrap_or(body).as_array()?;
    let mut out: Vec<Entry> = rows
        .iter()
        .filter_map(|m| {
            let id = m.get("id").or_else(|| m.get("name"))?.as_str()?;
            let id = id.strip_prefix("models/").unwrap_or(id);
            chats(id, m).then(|| Entry { id: id.to_string(), free: free(provider, id, m), price: price(m) })
        })
        .collect();
    out.sort_by(|a, b| a.id.cmp(&b.id));
    out.dedup_by(|a, b| a.id == b.id);
    Some(out)
}

async fn fetch(http: &reqwest::Client, p: &Provider, key: &str) -> Option<Vec<Entry>> {
    let url = match p.format {
        Format::Openai => format!("{}/models", p.url.trim_end_matches("/chat/completions")),
        Format::Claude => format!("{}/models?limit=1000", p.url.trim_end_matches("/messages")),
        Format::Gemini => format!("{}?pageSize=1000", p.url),
    };
    let mut req = http.get(url).timeout(Duration::from_secs(8));
    if p.format == Format::Claude {
        req = req.header("anthropic-version", "2023-06-01");
    }
    if !key.is_empty() {
        req = match p.format {
            Format::Openai => req.bearer_auth(key),
            Format::Claude => req.header("x-api-key", key),
            Format::Gemini => req.header("x-goog-api-key", key),
        };
    }
    let body: Value = req.send().await.ok()?.error_for_status().ok()?.json().await.ok()?;
    parse(&p.id, &body)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn marks_free_and_drops_non_chat() {
        let body = json!({"data": [
            {"id": "a/zero", "pricing": {"prompt": "0", "completion": "0"}},
            {"id": "b/paid", "pricing": {"prompt": "0.000001", "completion": "0"}},
            {"id": "c/x:free"},
            {"id": "d/music", "pricing": {"prompt": "0", "completion": "0"}, "architecture": {"output_modalities": ["text", "audio"]}},
            {"id": "text-embedding-3"},
            {"id": "plain"}
        ]});
        let got: Vec<(String, bool)> = parse("openrouter", &body).unwrap().into_iter().map(|e| (e.id, e.free)).collect();
        let want = [("a/zero", true), ("b/paid", false), ("c/x:free", true), ("plain", false)];
        assert_eq!(got, want.map(|(id, f)| (id.to_string(), f)));
    }
}
