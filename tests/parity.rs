//! Our RTK port must give byte-for-byte what 9router gives. Regenerate with bench/parity.mjs.
use bullproxy::savers;
use serde_json::{json, Value};

#[test]
fn rtk_matches_9router() {
    let cases: Vec<Value> = serde_json::from_str(include_str!("fixtures/rtk.json")).unwrap();
    let mut wrong = Vec::new();
    for c in &cases {
        let mut body = json!({"messages": [
            {"role":"assistant","tool_calls":[{"id":"c1","function":{"name":c["tool"]}}]},
            {"role":"tool","tool_call_id":"c1","content":c["input"]}]});
        savers::rtk(&mut body);
        let got = body["messages"][1]["content"].as_str().unwrap();
        let want = c["expected"].as_str().unwrap();
        if got != want {
            wrong.push(format!("== {}\n--- want\n{:.600}\n--- got\n{:.600}", c["name"], want, got));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}
