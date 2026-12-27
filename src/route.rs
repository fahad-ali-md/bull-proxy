//! Fallback rules and cooldowns. Numbers follow 9router's errorConfig.js (MIT).
use std::collections::HashMap;
use std::sync::Mutex;
use std::time::{Duration, Instant};

const BASE: u64 = 2;
const MAX_BACKOFF: u64 = 300;
const LONG: u64 = 120;
const TRANSIENT: u64 = 30;
const MAX_RETRY_AFTER: u64 = 1800;

const RATE_TEXT: &[&str] = &["rate limit", "rate_limit_exceeded", "too many requests", "tokens per minute",
    "requests per minute", "exceeded your current quota", "quota exceeded", "insufficient credit",
    "credit balance is too low", "capacity", "overloaded"];

#[derive(Debug, PartialEq)]
pub enum Verdict {
    /// The request itself is bad for this model: keep the key healthy.
    Request,
    RateLimit,
    Cooldown(u64),
}

pub fn classify(status: u16, body: &str) -> Verdict {
    let body = body.to_lowercase();
    if status == 429 || RATE_TEXT.iter().any(|t| body.contains(t)) {
        return Verdict::RateLimit;
    }
    match status {
        401..=404 => Verdict::Cooldown(LONG),
        400..=499 => Verdict::Request,
        _ => Verdict::Cooldown(TRANSIENT),
    }
}

/// Keyed by (connection, provider/model) so one bad model does not lock the whole key.
#[derive(Default)]
pub struct Cooldowns(Mutex<HashMap<(i64, String), Entry>>);

struct Entry {
    until: Instant,
    /// Rate limits in a row.
    strikes: u32,
    /// Last failure was a 5xx or network error, so a last-resort retry may work.
    transient: bool,
    /// One request is testing the key after a rate limit.
    probing: bool,
}

impl Entry {
    fn new() -> Entry {
        Entry { until: Instant::now(), strikes: 0, transient: false, probing: false }
    }
    fn left(&self) -> Option<Duration> {
        self.until.checked_duration_since(Instant::now()).filter(|d| !d.is_zero())
    }
}

impl Cooldowns {
    pub fn remaining(&self, conn: i64, model: &str) -> Option<Duration> {
        let map = self.0.lock().unwrap_or_else(|e| e.into_inner());
        map.get(&(conn, model.to_string()))?.left()
    }

    /// May a request use this key now? `Ok(true)` means it is the single probe and
    /// must call `release` when done. `Err` is how long to wait.
    pub fn begin(&self, conn: i64, model: &str) -> Result<bool, Duration> {
        let mut map = self.0.lock().unwrap_or_else(|e| e.into_inner());
        let Some(entry) = map.get_mut(&(conn, model.to_string())) else { return Ok(false) };
        if let Some(left) = entry.left() {
            return Err(left);
        }
        if entry.strikes == 0 {
            return Ok(false);
        }
        if entry.probing {
            return Err(Duration::from_secs(1));
        }
        entry.probing = true;
        Ok(true)
    }

    pub fn release(&self, conn: i64, model: &str) {
        if let Some(entry) = self.0.lock().unwrap_or_else(|e| e.into_inner()).get_mut(&(conn, model.to_string())) {
            entry.probing = false;
        }
    }

    /// Cooling only because of a 5xx or network error (never a 429 or a bad key).
    pub fn retryable(&self, conn: i64, model: &str) -> bool {
        self.0.lock().unwrap_or_else(|e| e.into_inner()).get(&(conn, model.to_string())).is_some_and(|e| e.transient)
    }

    pub fn fail(&self, conn: i64, model: &str, verdict: &Verdict, retry_after: Option<u64>) {
        let mut map = self.0.lock().unwrap_or_else(|e| e.into_inner());
        let entry = map.entry((conn, model.to_string())).or_insert_with(Entry::new);
        let secs = match verdict {
            Verdict::Request => return,
            Verdict::Cooldown(s) => *s,
            Verdict::RateLimit => {
                entry.strikes = (entry.strikes + 1).min(15);
                (BASE << (entry.strikes - 1)).min(MAX_BACKOFF)
            }
        };
        let secs = retry_after.map_or(secs, |r| r.min(MAX_RETRY_AFTER));
        entry.transient = *verdict == Verdict::Cooldown(TRANSIENT);
        entry.until = Instant::now() + Duration::from_secs(secs);
    }

    pub fn ok(&self, conn: i64, model: &str) {
        self.0.lock().unwrap_or_else(|e| e.into_inner()).remove(&(conn, model.to_string()));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_one_request_probes_after_a_rate_limit() {
        let c = Cooldowns::default();
        c.fail(1, "m", &Verdict::RateLimit, Some(0));
        assert_eq!(c.begin(1, "m"), Ok(true));
        assert!(c.begin(1, "m").is_err());
        c.release(1, "m");
        assert_eq!(c.begin(1, "m"), Ok(true));
        c.ok(1, "m");
        assert_eq!(c.begin(1, "m"), Ok(false));
    }
}
