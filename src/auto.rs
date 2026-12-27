//! The `auto` routes and the order in which a route's candidates are tried.
//! Both only choose an order: cooldown, hedge and fallback still apply.

use std::collections::HashMap;

use crate::{api::App, catalog, db::Account, providers::Provider, savers::Settings};

pub const NAMES: [&str; 6] = ["auto", "auto/fast", "auto/cheap", "auto/coding", "auto/smart", "auto/offline"];
pub const STRATEGIES: [&str; 7] = ["priority", "round-robin", "sticky", "weighted", "least-busy", "latency", "cheapest"];
const TARGETS: usize = 6;
// Model names are the only hint of what a model is good at, so these are guesses.
const CODING: [&str; 6] = ["coder", "codestral", "devstral", "code", "deepseek", "qwen3"];
const SMART: [&str; 9] = ["opus", "gpt-5", "sonnet", "-pro", "large", "405b", "reasoner", "thinking", "70b"];

struct Pick {
    target: String,
    keyless: bool,
    price: Option<f64>,
}

fn is_local(url: &str) -> bool {
    let host = url.split("://").nth(1).unwrap_or("").split(['/', ':']).next().unwrap_or("");
    matches!(host, "localhost" | "127.0.0.1" | "host.docker.internal")
}

/// `$/token` input plus output. Free models cost 0; `None` means unknown.
pub fn price_of(e: &catalog::Entry) -> Option<f64> {
    if e.free { Some(0.0) } else { e.price.map(|[i, o]| i + o) }
}

fn best<'a>(models: &[&'a catalog::Entry], words: &[&str]) -> Option<&'a catalog::Entry> {
    words.iter().find_map(|w| models.iter().copied().find(|m| m.id.to_lowercase().contains(w)))
}

/// One model per ready provider, saved keys first, ordered for the variant.
/// Paid models are used only when the user allowed them.
pub async fn targets(app: &App, variant: &str, settings: &Settings) -> Vec<String> {
    let offline = variant == "auto/offline";
    let mut usable: Vec<(bool, Provider, String)> = app
        .providers()
        .into_iter()
        .filter(|p| !offline || is_local(&p.url))
        .filter_map(|p| match app.db.accounts(&p.id).unwrap_or_default().into_iter().next() {
            Some(Account { api_key, .. }) => Some((false, p, api_key)),
            None => p.no_auth.then(|| (true, p, String::new())),
        })
        .collect();
    usable.sort_by_key(|(keyless, ..)| *keyless);
    let picks = usable.iter().map(|(keyless, p, key)| async move {
        let models = catalog::list(&app.http, p, key).await;
        // Everything on this machine costs nothing.
        let allowed: Vec<&catalog::Entry> = models.iter().filter(|m| m.free || is_local(&p.url) || settings.auto_paid).collect();
        let free = || allowed.iter().copied().filter(|m| m.free || is_local(&p.url));
        let default = free()
            .find(|m| m.id == "kilo-auto/free" || m.id == "openrouter/free")
            .or_else(|| free().next())
            .or_else(|| allowed.first().copied());
        let m = match variant {
            "auto/coding" => best(&allowed, &CODING).or(default),
            "auto/smart" => best(&allowed, &SMART).or(default),
            "auto/cheap" => allowed.iter().copied().filter(|m| price_of(m).is_some()).min_by(|a, b| price_of(a).unwrap().total_cmp(&price_of(b).unwrap())).or(default),
            _ => default,
        }?;
        Some(Pick { target: format!("{}/{}", p.id, m.id), keyless: *keyless, price: price_of(m) })
    });
    let mut picks: Vec<Pick> = futures_util::future::join_all(picks).await.into_iter().flatten().collect();
    match variant {
        // Unmeasured models go first so that each one gets measured once.
        "auto/fast" => {
            let ms = app.db.latencies().unwrap_or_default();
            picks.sort_by_key(|p| ms.get(&p.target).copied().unwrap_or(0));
        }
        "auto/cheap" => picks.sort_by(|a, b| a.price.unwrap_or(f64::MAX).total_cmp(&b.price.unwrap_or(f64::MAX)).then(a.keyless.cmp(&b.keyless))),
        _ => {}
    }
    picks.into_iter().take(TARGETS).map(|p| p.target).collect()
}

/// What a strategy may look at for one candidate.
pub struct Seen {
    pub provider: String,
    pub busy: u32,
    pub latency_ms: u64,
    pub price: Option<f64>,
}

fn random() -> f64 {
    let mut b = [0u8; 4];
    let _ = getrandom::getrandom(&mut b);
    f64::from(u32::from_le_bytes(b)) / (f64::from(u32::MAX) + 1.0)
}

/// `provider=weight` pairs, separated by commas or new lines. Unlisted providers weigh 1.
pub fn weights(text: &str) -> Option<HashMap<String, u32>> {
    text.split([',', '\n'])
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| s.split_once('=').and_then(|(p, w)| Some((p.trim().to_string(), w.trim().parse().ok()?))))
        .collect()
}

/// Returns the candidate indexes in the order to try them.
/// `turn` counts requests and `sticky` is a hash of the conversation.
pub fn order(strategy: &str, seen: &[Seen], turn: u64, sticky: u64, weight_text: &str) -> Vec<usize> {
    let mut idx: Vec<usize> = (0..seen.len()).collect();
    if seen.is_empty() {
        return idx;
    }
    match strategy {
        "round-robin" => idx.rotate_left(turn as usize % seen.len()),
        "sticky" => idx.rotate_left(sticky as usize % seen.len()),
        "weighted" => {
            let w = weights(weight_text).unwrap_or_default();
            // Weighted sampling without replacement: the largest u^(1/w) goes first.
            let score: Vec<f64> = seen.iter().map(|s| match w.get(&s.provider).copied().unwrap_or(1) {
                0 => -1.0,
                n => random().powf(1.0 / f64::from(n)),
            }).collect();
            idx.sort_by(|&a, &b| score[b].total_cmp(&score[a]));
        }
        "least-busy" => idx.sort_by_key(|&i| seen[i].busy),
        "latency" => idx.sort_by_key(|&i| seen[i].latency_ms),
        "cheapest" => idx.sort_by(|&a, &b| seen[a].price.unwrap_or(f64::MAX).total_cmp(&seen[b].price.unwrap_or(f64::MAX))),
        _ => {}
    }
    idx
}

#[cfg(test)]
mod tests {
    use super::*;

    fn seen(provider: &str, busy: u32, latency_ms: u64, price: Option<f64>) -> Seen {
        Seen { provider: provider.into(), busy, latency_ms, price }
    }

    #[test]
    fn strategies_only_reorder() {
        let s = [seen("a", 2, 300, None), seen("b", 0, 100, Some(2.0)), seen("c", 1, 200, Some(0.0))];
        assert_eq!(order("priority", &s, 7, 7, ""), [0, 1, 2]);
        assert_eq!(order("round-robin", &s, 4, 0, ""), [1, 2, 0]);
        assert_eq!(order("sticky", &s, 0, 5, ""), [2, 0, 1]);
        assert_eq!(order("least-busy", &s, 0, 0, ""), [1, 2, 0]);
        assert_eq!(order("latency", &s, 0, 0, ""), [1, 2, 0]);
        assert_eq!(order("cheapest", &s, 0, 0, ""), [2, 1, 0]);
        assert_eq!(order("weighted", &s, 0, 0, "a=0, b=0").first(), Some(&2));
        assert!(weights("a=x").is_none());
    }
}
