//! Guardrails: mask or block secrets and personal data in requests, before anything
//! is stored, cached or sent. Replies are not filtered.
use crate::savers::Settings;
use regex_lite::Regex;
use serde_json::Value;

/// Keys whose values steer the protocol or hold binary data.
const SKIP: [&str; 12] = ["model", "type", "role", "id", "tool_call_id", "tool_use_id", "call_id", "name", "url", "data", "image_url", "signature"];

struct Rule(&'static str, Regex, bool);

fn rules(s: &Settings) -> Vec<Rule> {
    let mut out = Vec::new();
    let mut add = |label, pattern: &str, luhn| {
        if let Ok(r) = Regex::new(pattern) {
            out.push(Rule(label, r, luhn));
        }
    };
    if s.guard_secrets {
        add("SECRET", r"(?s)-----BEGIN [A-Z ]*PRIVATE KEY-----.*?-----END [A-Z ]*PRIVATE KEY-----", false);
        add("SECRET", r"\b(sk-[A-Za-z0-9_-]{16,}|AKIA[0-9A-Z]{16}|gh[pousr]_[A-Za-z0-9]{30,}|github_pat_[A-Za-z0-9_]{40,}|AIza[0-9A-Za-z_-]{30,}|xox[abprs]-[A-Za-z0-9-]{10,}|gsk_[A-Za-z0-9]{30,}|hf_[A-Za-z0-9]{30,})", false);
    }
    if s.guard_emails {
        add("EMAIL", r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}", false);
    }
    if s.guard_cards {
        add("CARD", r"\b[0-9](?:[ -]?[0-9]){12,18}\b", true);
    }
    for word in s.guard_words.split([',', '\n']).map(str::trim).filter(|w| !w.is_empty()) {
        add("WORD", &format!("(?i){}", regex_lite::escape(word)), false);
    }
    out
}

fn luhn(s: &str) -> bool {
    let sum: u32 = s.chars().rev().filter_map(|c| c.to_digit(10)).enumerate()
        .map(|(i, d)| if i % 2 == 1 { if d > 4 { d * 2 - 9 } else { d * 2 } } else { d })
        .sum();
    sum.is_multiple_of(10)
}

/// Masks matches in place and returns the labels that matched.
pub fn apply(s: &Settings, body: &mut Value) -> Vec<&'static str> {
    let mut found = Vec::new();
    if s.guard != "off" {
        walk(&rules(s), body, &mut found);
    }
    found
}

fn walk(rules: &[Rule], v: &mut Value, found: &mut Vec<&'static str>) {
    match v {
        Value::String(text) => {
            for Rule(label, re, check) in rules {
                let mut hit = false;
                let masked = re.replace_all(text, |c: &regex_lite::Captures| {
                    if *check && !luhn(&c[0]) {
                        return c[0].to_string();
                    }
                    hit = true;
                    format!("[{label}]")
                });
                if hit {
                    *text = masked.into_owned();
                    if !found.contains(label) {
                        found.push(label);
                    }
                }
            }
        }
        Value::Array(items) => items.iter_mut().for_each(|i| walk(rules, i, found)),
        // A tool call's arguments are free-form, so nothing inside them is skipped.
        Value::Object(map) => map.iter_mut().for_each(|(k, v)| {
            if !(v.is_string() && SKIP.contains(&k.as_str())) {
                walk(rules, v, found)
            }
        }),
        _ => {}
    }
}
