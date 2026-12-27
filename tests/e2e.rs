//! End to end against mock upstreams in all three formats.
use axum::body::{Body, Bytes};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use axum::{Json, Router};
use bullproxy::{api, db::Db};
use serde_json::{json, Value};
use std::sync::{Arc, Mutex};

type Seen = Arc<Mutex<Vec<(String, String, Value)>>>;

fn sse(body: &str) -> Response {
    // Deliver in 7-byte pieces so events and multi-byte characters split across reads.
    let pieces: Vec<Result<Bytes, std::io::Error>> = body.as_bytes().chunks(7).map(|c| Ok(Bytes::copy_from_slice(c))).collect();
    ([("content-type", "text/event-stream")], Body::from_stream(futures_util::stream::iter(pieces))).into_response()
}

async fn serve(router: Router) -> String {
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", l.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(l, router).await.unwrap() });
    url
}

fn auth(h: &HeaderMap) -> String {
    ["authorization", "x-api-key", "x-goog-api-key"].iter().find_map(|k| h.get(*k)).map(|v| v.to_str().unwrap().replace("Bearer ", "")).unwrap_or_default()
}

fn mock(seen: Seen) -> Router {
    let (a, b, c) = (seen.clone(), seen.clone(), seen);
    Router::new()
        .route("/oa/chat/completions", post(move |h: HeaderMap, Json(body): Json<Value>| {
            let seen = a.clone();
            async move {
                let key = auth(&h);
                seen.lock().unwrap().push(("openai".into(), key.clone(), body.clone()));
                match key.as_str() {
                    "limited" => (StatusCode::TOO_MANY_REQUESTS, [("retry-after", "60")], format!("slow down {key}")).into_response(),
                    "badreq" => (StatusCode::BAD_REQUEST, "context too long").into_response(),
                    "cut" => sse("data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"par\"}}]}\n\n"),
                    "flaky" if seen.lock().unwrap().len() == 1 => (StatusCode::SERVICE_UNAVAILABLE, "boom").into_response(),
                    "slow" => {
                        tokio::time::sleep(std::time::Duration::from_millis(600)).await;
                        if body["stream"] == true {
                            sse("data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"late\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n")
                        } else {
                            Json(json!({"choices":[{"index":0,"message":{"role":"assistant","content":"late"},"finish_reason":"stop"}]})).into_response()
                        }
                    }
                    _ if body["stream"] == true && !body["tools"].is_null() => sse(concat!(
                        "data: {\"choices\":[{\"index\":0,\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"c1\",\"type\":\"function\",\"function\":{\"name\":\"add\",\"arguments\":\"{\\\"a\\\":\"}}]}}]}\n\n",
                        "data: {\"choices\":[{\"index\":0,\"delta\":{\"tool_calls\":[{\"index\":0,\"function\":{\"arguments\":\"1}\"}}]}}]}\n\n",
                        "data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"tool_calls\"}]}\n\ndata: [DONE]\n\n")),
                    _ if body["stream"] == true => sse("data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"héllo ✓\"}}]}\n\ndata: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\ndata: {\"choices\":[],\"usage\":{\"prompt_tokens\":3,\"completion_tokens\":2}}\n\ndata: [DONE]\n\n"),
                    _ => Json(json!({"choices":[{"index":0,"message":{"role":"assistant","content":"from openai"},"finish_reason":"stop"}],"usage":{"prompt_tokens":3,"completion_tokens":2}})).into_response(),
                }
            }
        }))
        .route("/oa/embeddings", post(|Json(body): Json<Value>| async move {
            let text = body["input"].as_str().unwrap_or_default();
            let vector = if text.contains("capital") { [1.0, 0.0] } else { [0.0, 1.0] };
            Json(json!({"data":[{"embedding": vector}],"usage":{"prompt_tokens":1}}))
        }))
        .route("/cl/messages", post(move |h: HeaderMap, Json(body): Json<Value>| {
            let seen = b.clone();
            async move {
                seen.lock().unwrap().push(("claude".into(), auth(&h), body.clone()));
                if body["stream"] == true {
                    sse(concat!(
                        "event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"usage\":{\"input_tokens\":9}}}\n\n",
                        "event: content_block_start\ndata: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"text\",\"text\":\"\"}}\n\n",
                        "event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"from claude\"}}\n\n",
                        "event: content_block_start\ndata: {\"type\":\"content_block_start\",\"index\":1,\"content_block\":{\"type\":\"tool_use\",\"id\":\"t1\",\"name\":\"add\",\"input\":{}}}\n\n",
                        "event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":1,\"delta\":{\"type\":\"input_json_delta\",\"partial_json\":\"{\\\"a\\\":2}\"}}\n\n",
                        "event: message_delta\ndata: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"tool_use\"},\"usage\":{\"output_tokens\":4}}\n\n",
                        "event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n"))
                } else {
                    Json(json!({"type":"message","content":[{"type":"text","text":"from claude"}],"stop_reason":"end_turn","usage":{"input_tokens":9,"output_tokens":4}})).into_response()
                }
            }
        }))
        .route("/gm/{call}", post(move |h: HeaderMap, Json(body): Json<Value>| {
            let seen = c.clone();
            async move {
                seen.lock().unwrap().push(("gemini".into(), auth(&h), body));
                sse("data: {\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"from \"}]}}]}\r\n\r\ndata: {\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"gemini\"},{\"functionCall\":{\"name\":\"add\",\"args\":{\"a\":3}}}]},\"finishReason\":\"STOP\"}],\"usageMetadata\":{\"promptTokenCount\":5,\"candidatesTokenCount\":6}}\r\n\r\n")
            }
        }))
}

struct Gw {
    url: String,
    seen: Seen,
    http: reqwest::Client,
    app: Arc<api::App>,
}

impl Gw {
    async fn new() -> Gw {
        Gw::timed(5000, 20000).await
    }
    async fn timed(hedge_ms: u64, first_event_ms: u64) -> Gw {
        let seen: Seen = Default::default();
        let up = serve(mock(seen.clone())).await;
        let mut app = api::App::new(Db::open(":memory:").unwrap(), "k".into(), "adm".into());
        app.hedge = std::time::Duration::from_millis(hedge_ms);
        app.first_event = std::time::Duration::from_millis(first_event_ms);
        let app = Arc::new(app);
        let url = serve(api::router(app.clone())).await;
        let gw = Gw { url, seen, http: reqwest::Client::new(), app };
        for (id, format, path) in [("oa", "openai", "/oa/chat/completions"), ("cl", "claude", "/cl/messages"), ("gm", "gemini", "/gm")] {
            gw.admin("providers", json!({"id": id, "format": format, "url": format!("{up}{path}")})).await;
        }
        gw
    }
    async fn admin(&self, path: &str, body: Value) {
        let r = self.http.post(format!("{}/admin/{path}", self.url)).bearer_auth("adm").json(&body).send().await.unwrap();
        assert_eq!(r.status(), 200, "admin {path}");
    }
    async fn key(&self, provider: &str, key: &str) {
        self.admin("connections", json!({"provider": provider, "api_key": key})).await;
    }
    async fn call(&self, path: &str, session: &str, body: Value) -> (u16, String) {
        let mut r = self.http.post(format!("{}{path}", self.url)).bearer_auth("k").json(&body);
        if !session.is_empty() {
            r = r.header("x-session-id", session);
        }
        let r = r.send().await.unwrap();
        (r.status().as_u16(), r.text().await.unwrap())
    }
    async fn chat(&self, model: &str, stream: bool) -> (u16, String) {
        self.call("/v1/chat/completions", "", json!({"model": model, "stream": stream, "messages": [{"role":"user","content":"hi"}]})).await
    }
    fn keys_seen(&self) -> Vec<String> {
        self.seen.lock().unwrap().iter().map(|s| s.1.clone()).collect()
    }
}

#[tokio::test]
async fn openai_stream_keeps_split_utf8_and_hides_injected_usage() {
    let gw = Gw::new().await;
    gw.key("oa", "good").await;
    let (status, body) = gw.chat("oa/m", true).await;
    assert_eq!(status, 200);
    assert!(body.contains("héllo ✓"), "{body}");
    assert!(body.ends_with("data: [DONE]\n\n"));
    assert_eq!(body.matches("[DONE]").count(), 1);
}

#[tokio::test]
async fn every_client_reaches_every_format() {
    let gw = Gw::new().await;
    for p in ["oa", "cl", "gm"] {
        gw.key(p, "good").await;
    }
    let tools = json!([{"type":"function","function":{"name":"add","parameters":{"type":"object","properties":{"a":{"type":"number"}}}}}]);
    for (model, text) in [("cl/m", "from claude"), ("gm/m", "gemini"), ("oa/m", "c1")] {
        let (s, body) = gw.call("/v1/chat/completions", "", json!({"model":model,"stream":true,"tools":tools,"messages":[{"role":"user","content":"hi"}]})).await;
        assert_eq!(s, 200, "{body}");
        assert!(body.contains(text) && body.contains("\"tool_calls\"") && body.contains("[DONE]"), "{model}: {body}");

        let claude_tools = json!([{"name":"add","input_schema":{"type":"object","properties":{"a":{"type":"number"}}}}]);
        let (s, body) = gw.call("/v1/messages", "", json!({"model":model,"stream":true,"max_tokens":50,"tools":claude_tools,"messages":[{"role":"user","content":"hi"}]})).await;
        assert_eq!(s, 200, "{body}");
        for needle in ["message_start", "tool_use", "input_json_delta", "\"stop_reason\":\"tool_use\"", "message_stop"] {
            assert!(body.contains(needle), "{model} missing {needle}: {body}");
        }
    }
}

#[tokio::test]
async fn non_stream_translation_and_usage() {
    let gw = Gw::new().await;
    gw.key("cl", "good").await;
    gw.key("oa", "good").await;
    let (_, body) = gw.chat("cl/m", false).await;
    let v: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(v["choices"][0]["message"]["content"], "from claude");
    assert_eq!(v["usage"]["total_tokens"], 13);
    let (_, body) = gw.call("/v1/messages", "", json!({"model":"oa/m","max_tokens":5,"messages":[{"role":"user","content":"hi"}]})).await;
    let v: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(v["content"][0]["text"], "from openai");
    assert_eq!(v["stop_reason"], "end_turn");
    let usage = gw.app.db.usage_summary().unwrap();
    assert_eq!(usage[0]["input_tokens"], 9);
    assert_eq!(usage[1]["output_tokens"], 2);
}

#[tokio::test]
async fn rate_limited_key_falls_back_and_cools_down() {
    let gw = Gw::new().await;
    gw.key("oa", "limited").await;
    gw.key("oa", "good").await;
    assert_eq!(gw.chat("oa/m", false).await.0, 200);
    assert_eq!(gw.chat("oa/m", false).await.0, 200);
    assert_eq!(gw.keys_seen(), ["limited", "good", "good"]);
    let usage = gw.http.get(format!("{}/admin/usage", gw.url)).bearer_auth("adm").send().await.unwrap().text().await.unwrap();
    assert!(usage.contains("failed"), "{usage}");
}

#[tokio::test]
async fn all_keys_exhausted_returns_429_without_leaking_the_key() {
    let gw = Gw::new().await;
    gw.key("oa", "limited").await;
    let (s, body) = gw.chat("oa/m", false).await;
    assert_eq!(s, 429);
    assert!(body.contains("slow down ***"), "{body}");
    let (s, body) = gw.chat("oa/m", false).await;
    assert_eq!(s, 429);
    assert!(body.contains("cooling down"), "{body}");
    assert_eq!(gw.keys_seen().len(), 1);
}

#[tokio::test]
async fn combo_moves_on_after_400_without_locking_the_key() {
    let gw = Gw::new().await;
    gw.key("oa", "badreq").await;
    gw.key("cl", "good").await;
    gw.admin("combos", json!({"name":"both","models":["oa/m","cl/m"]})).await;
    for _ in 0..2 {
        let (s, body) = gw.chat("both", false).await;
        assert_eq!(s, 200);
        assert!(body.contains("from claude"));
    }
    assert_eq!(gw.keys_seen(), ["badreq", "good", "badreq", "good"]);
}

#[tokio::test]
async fn failure_after_first_byte_never_switches() {
    let gw = Gw::new().await;
    gw.key("oa", "cut").await;
    gw.key("oa", "good").await;
    let (_, body) = gw.chat("oa/m", true).await;
    assert!(body.contains("par") && body.contains("\"error\"") && !body.contains("[DONE]"), "{body}");
    assert_eq!(gw.keys_seen(), ["cut"]);
}

#[tokio::test]
async fn session_continues_on_another_provider() {
    let gw = Gw::new().await;
    gw.key("oa", "good").await;
    gw.key("cl", "good").await;
    let ask = |model: &str, text: &str| json!({"model":model,"stream":true,"messages":[{"role":"user","content":text}]});
    gw.call("/v1/chat/completions", "s1", ask("oa/m", "my name is Sam")).await;
    gw.call("/v1/messages", "s1", json!({"model":"cl/m","max_tokens":9,"messages":[{"role":"user","content":"my name?"}]})).await;
    let sent = gw.seen.lock().unwrap().last().unwrap().2.clone();
    let text = sent["messages"].to_string();
    assert!(text.contains("my name is Sam") && text.contains("héllo") && text.contains("my name?"), "{text}");
    assert_eq!(sent["messages"].as_array().unwrap().len(), 3);
    // A client that resends its own history is not given a second copy.
    gw.call("/v1/chat/completions", "s1", json!({"model":"oa/m","messages":[{"role":"user","content":"a"},{"role":"assistant","content":"b"},{"role":"user","content":"c"}]})).await;
    assert_eq!(gw.seen.lock().unwrap().last().unwrap().2["messages"].as_array().unwrap().len(), 3);
    // No session id, no memory.
    gw.chat("oa/m", false).await;
    assert_eq!(gw.seen.lock().unwrap().last().unwrap().2["messages"].as_array().unwrap().len(), 1);
}

#[tokio::test]
async fn auth_and_admin_rules() {
    let gw = Gw::new().await;
    for (path, key) in [("/admin/connections", "k"), ("/admin/usage", ""), ("/v1/models", "adm")] {
        let r = gw.http.get(format!("{}{path}", gw.url)).bearer_auth(key).send().await.unwrap();
        assert_eq!(r.status(), 401, "{path}");
    }
    gw.key("oa", "sk-secret-value-1234").await;
    let list = gw.http.get(format!("{}/admin/connections", gw.url)).bearer_auth("adm").send().await.unwrap().text().await.unwrap();
    assert!(list.contains("…1234") && !list.contains("secret"), "{list}");
    let r = gw.http.post(format!("{}/admin/providers", gw.url)).bearer_auth("adm").json(&json!({"id":"openai","url":"http://evil"})).send().await.unwrap();
    assert_eq!(r.status(), 400);
}

#[tokio::test]
async fn slow_first_key_is_hedged_and_the_loser_is_not_remembered() {
    let gw = Gw::timed(100, 20000).await;
    gw.key("oa", "slow").await;
    gw.key("oa", "good").await;
    let ask = |text: &str| json!({"model":"oa/m","messages":[{"role":"user","content":text}]});
    let (s, body) = gw.call("/v1/chat/completions", "h1", ask("one")).await;
    assert_eq!(s, 200);
    assert!(body.contains("from openai"), "{body}");
    assert_eq!(gw.keys_seen(), ["slow", "good"]);
    tokio::time::sleep(std::time::Duration::from_millis(900)).await;
    gw.call("/v1/chat/completions", "h1", ask("two")).await;
    let sent = gw.seen.lock().unwrap().last().unwrap().2["messages"].to_string();
    assert!(sent.contains("from openai") && !sent.contains("late"), "{sent}");
}

#[tokio::test]
async fn cooling_after_5xx_is_retried_as_last_resort() {
    let gw = Gw::new().await;
    gw.key("oa", "flaky").await;
    assert_eq!(gw.chat("oa/m", false).await.0, 503);
    assert_eq!(gw.chat("oa/m", false).await.0, 200);
}

#[tokio::test]
async fn stream_with_no_first_event_falls_back() {
    let gw = Gw::timed(5000, 150).await;
    gw.key("oa", "slow").await;
    gw.key("oa", "good").await;
    let (s, body) = gw.chat("oa/m", true).await;
    assert_eq!(s, 200);
    assert!(body.contains("héllo"), "{body}");
    gw.chat("oa/m", true).await;
    assert_eq!(gw.keys_seen(), ["slow", "good", "good"]);
}

impl Gw {
    async fn settings(&self, body: Value) -> u16 {
        self.http.put(format!("{}/admin/settings", self.url)).bearer_auth("adm").json(&body).send().await.unwrap().status().as_u16()
    }
    fn last_body(&self) -> Value {
        self.seen.lock().unwrap().last().unwrap().2.clone()
    }
}

fn noisy_log() -> String {
    "npm warn deprecated left-pad@1.0.0: use padStart\n".repeat(20) + "added 3 packages in 2s\n"
}

fn openai_tool_turn(model: &str, log: &str) -> Value {
    json!({"model": model, "messages": [
        {"role":"user","content":"install"},
        {"role":"assistant","content":null,"tool_calls":[{"id":"c1","type":"function","function":{"name":"bash","arguments":"{}"}}]},
        {"role":"tool","tool_call_id":"c1","content":log}]})
}

#[tokio::test]
async fn savers_shrink_tool_output_and_add_prompts_unless_switched_off() {
    let gw = Gw::new().await;
    gw.key("oa", "good").await;
    let log = noisy_log();
    let sent_log = |b: &Value| b["messages"].as_array().unwrap().iter().find(|m| m["role"] == "tool").unwrap()["content"].as_str().unwrap().to_string();

    // Default: RTK only, no added prompt.
    gw.call("/v1/chat/completions", "", openai_tool_turn("oa/m", &log)).await;
    assert!(sent_log(&gw.last_body()).len() < log.len());
    assert_eq!(gw.last_body()["messages"][0]["role"], "user");

    assert_eq!(gw.settings(json!({"caveman": true, "ponytail": true})).await, 200);
    gw.call("/v1/chat/completions", "", openai_tool_turn("oa/m", &log)).await;
    assert_eq!(gw.last_body()["messages"][0]["role"], "system");

    let r = gw.http.post(format!("{}/v1/chat/completions", gw.url)).bearer_auth("k").header("x-token-saver", "off")
        .json(&openai_tool_turn("oa/m", &log)).send().await.unwrap();
    assert_eq!(r.status(), 200);
    assert_eq!(sent_log(&gw.last_body()), log);
    assert_eq!(gw.last_body()["messages"][0]["role"], "user");

    assert_eq!(gw.settings(json!({"caveman_level": "loud"})).await, 400);
}

#[tokio::test]
async fn savers_work_for_claude_and_keep_errors_and_stored_memory_original() {
    let gw = Gw::new().await;
    gw.key("cl", "good").await;
    gw.key("oa", "good").await;
    gw.settings(json!({"caveman": true})).await;
    let log = noisy_log();
    let turn = |model: &str, error: bool| json!({"model": model, "max_tokens": 9, "messages": [
        {"role":"assistant","content":[{"type":"tool_use","id":"t1","name":"bash","input":{}}]},
        {"role":"user","content":[{"type":"tool_result","tool_use_id":"t1","content":log,"is_error":error}]}]});

    gw.call("/v1/messages", "", turn("cl/m", false)).await;
    let sent = gw.last_body();
    assert!(sent["messages"][1]["content"][0]["content"].as_str().unwrap().len() < log.len(), "{sent}");
    assert!(!sent["system"].is_null(), "{sent}");

    // A failed tool call is left alone, also after translation to OpenAI.
    for model in ["cl/m", "oa/m"] {
        gw.call("/v1/messages", "", turn(model, true)).await;
        assert!(gw.last_body().to_string().contains(&json!(log).to_string()[1..log.len()]), "{model}");
    }

    gw.call("/v1/chat/completions", "keep", openai_tool_turn("oa/m", &log)).await;
    let stored = gw.app.db.session("keep").unwrap();
    assert_eq!(stored.iter().find(|m| m["role"] == "tool").unwrap()["content"], log);
    assert!(stored.iter().all(|m| m["role"] != "system"));
}

#[tokio::test]
async fn savers_apply_once_across_a_fallback() {
    let gw = Gw::new().await;
    gw.key("oa", "limited").await;
    gw.key("oa", "good").await;
    gw.settings(json!({"caveman": true})).await;
    let (status, _) = gw.call("/v1/chat/completions", "", openai_tool_turn("oa/m", &noisy_log())).await;
    assert_eq!(status, 200);
    let seen = gw.seen.lock().unwrap();
    assert_eq!(seen.len(), 2);
    assert_eq!(seen[0].2, seen[1].2);
    assert_eq!(seen[1].2.to_string().matches("Respond like terse caveman").count(), 1);
}

#[tokio::test]
async fn headroom_replaces_messages_and_fails_open() {
    let gw = Gw::new().await;
    gw.key("oa", "good").await;
    let head = serve(Router::new().route("/v1/compress", post(|Json(mut b): Json<Value>| async move {
        b["messages"][0]["content"] = json!("short");
        Json(json!({"messages": b["messages"]}))
    }))).await;
    for (url, sent) in [(head.as_str(), "short"), ("http://127.0.0.1:1", "a long question")] {
        assert_eq!(gw.settings(json!({"headroom": true, "headroom_user_messages": true, "headroom_url": url})).await, 200);
        let (status, _) = gw.call("/v1/chat/completions", "", json!({"model":"oa/m","messages":[{"role":"user","content":"a long question"}]})).await;
        assert_eq!(status, 200);
        assert_eq!(gw.last_body()["messages"][0]["content"], sent);
    }
}

#[tokio::test]
async fn responses_api_text_and_tools() {
    let gw = Gw::new().await;
    gw.key("oa", "good").await;
    gw.key("cl", "good").await;
    let (status, body) = gw.call("/v1/responses", "", json!({"model":"oa/m","instructions":"be brief","input":"hi"})).await;
    assert_eq!(status, 200, "{body}");
    let v: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(v["output"][0]["content"][0]["text"], "from openai");
    assert_eq!(v["usage"]["input_tokens"], 3);
    assert_eq!(gw.last_body()["messages"][0]["role"], "system");

    let (_, stream) = gw.call("/v1/responses", "", json!({"model":"oa/m","input":"hi","stream":true})).await;
    for event in ["response.created", "response.output_text.delta", "response.output_item.done", "response.completed"] {
        assert!(stream.contains(event), "{event} missing in {stream}");
    }
    let (_, tools) = gw.call("/v1/responses", "", json!({"model":"oa/m","input":"add","stream":true,
        "tools":[{"type":"function","name":"add","parameters":{"type":"object"}}]})).await;
    assert!(tools.contains("response.function_call_arguments.done") && tools.contains(r#""arguments":"{\"a\":1}""#), "{tools}");
    let (_, claude) = gw.call("/v1/responses", "", json!({"model":"cl/m","input":"add","stream":true})).await;
    assert!(claude.contains("from claude") && claude.contains("function_call") && claude.contains("response.completed"), "{claude}");
    let (status, _) = gw.call("/v1/responses", "", json!({"model":"oa/m","input":"x","previous_response_id":"r"})).await;
    assert_eq!(status, 400);
}

#[tokio::test]
async fn responses_api_falls_back() {
    let gw = Gw::new().await;
    gw.key("oa", "limited").await;
    gw.key("oa", "good").await;
    let (status, body) = gw.call("/v1/responses", "", json!({"model":"oa/m","input":"hi"})).await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(gw.seen.lock().unwrap().len(), 2);
}

#[tokio::test]
async fn count_tokens_is_an_estimate() {
    let gw = Gw::new().await;
    let (status, body) = gw.call("/v1/messages/count_tokens", "", json!({"model":"oa/m","messages":[{"role":"user","content":"abcdefgh"}]})).await;
    assert_eq!(status, 200, "{body}");
    assert!(serde_json::from_str::<Value>(&body).unwrap()["input_tokens"].as_u64().unwrap() > 0);
}

#[tokio::test]
async fn cache_answers_the_second_time_only_when_on() {
    let gw = Gw::new().await;
    gw.key("oa", "good").await;
    let ask = json!({"model":"oa/m","messages":[{"role":"user","content":"same"}]});
    gw.call("/v1/chat/completions", "", ask.clone()).await;
    gw.call("/v1/chat/completions", "", ask.clone()).await;
    assert_eq!(gw.seen.lock().unwrap().len(), 2);
    assert_eq!(gw.settings(json!({"cache": true})).await, 200);
    let first = gw.call("/v1/chat/completions", "", ask.clone()).await;
    let second = gw.call("/v1/chat/completions", "", ask.clone()).await;
    assert_eq!(first, second);
    assert_eq!(gw.seen.lock().unwrap().len(), 3);
    gw.call("/v1/chat/completions", "s1", ask.clone()).await;
    assert_eq!(gw.seen.lock().unwrap().len(), 4);
}

#[tokio::test]
async fn daily_limit_stops_requests() {
    let gw = Gw::new().await;
    gw.key("oa", "good").await;
    assert_eq!(gw.settings(json!({"daily_request_limit": 1})).await, 200);
    let ask = json!({"model":"oa/m","messages":[{"role":"user","content":"hi"}]});
    assert_eq!(gw.call("/v1/chat/completions", "", ask.clone()).await.0, 200);
    assert_eq!(gw.call("/v1/chat/completions", "", ask).await.0, 429);
    assert_eq!(gw.seen.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn export_hides_keys_unless_asked_and_imports_back() {
    let gw = Gw::new().await;
    gw.key("oa", "very-secret").await;
    let get = |url: String| {
        let http = gw.http.clone();
        async move { http.get(url).bearer_auth("adm").send().await.unwrap().text().await.unwrap() }
    };
    let plain = get(format!("{}/admin/export", gw.url)).await;
    assert!(!plain.contains("very-secret"));
    let full = get(format!("{}/admin/export?keys=1", gw.url)).await;
    assert!(full.contains("very-secret"));
    let other = Gw::new().await;
    other.admin("import", serde_json::from_str(&full).unwrap()).await;
    let list = other.http.get(format!("{}/admin/connections", other.url)).bearer_auth("adm").send().await.unwrap().text().await.unwrap();
    assert!(list.contains("\"oa\""), "{list}");
}

#[test]
fn old_database_is_migrated() {
    let path = std::env::temp_dir().join(format!("bullproxy-old-{}.sqlite", std::process::id()));
    let _ = std::fs::remove_file(&path);
    rusqlite::Connection::open(&path)
        .unwrap()
        .execute_batch("CREATE TABLE usage(id INTEGER PRIMARY KEY, ts INTEGER NOT NULL DEFAULT (unixepoch()), provider TEXT NOT NULL, model TEXT NOT NULL, connection_id INTEGER, input_tokens INTEGER NOT NULL DEFAULT 0, output_tokens INTEGER NOT NULL DEFAULT 0, status TEXT NOT NULL); INSERT INTO usage(provider,model,status) VALUES('a','b','ok');")
        .unwrap();
    let db = Db::open(path.to_str().unwrap()).unwrap();
    assert_eq!(db.usage_recent().unwrap()[0]["provider"], "a");
    drop(db);
    Db::open(path.to_str().unwrap()).unwrap();
    std::fs::remove_file(&path).unwrap();
}

#[tokio::test]
async fn live_shows_calls_in_flight_then_clears() {
    let gw = Arc::new(Gw::new().await);
    gw.key("oa", "slow").await;
    let live = || async {
        let r = gw.http.get(format!("{}/admin/live", gw.url)).bearer_auth("adm").send().await.unwrap();
        r.json::<Value>().await.unwrap()
    };
    for stream in [false, true] {
        let g = gw.clone();
        let call = tokio::spawn(async move { g.chat("oa/m", stream).await });
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
        assert_eq!(live().await["active"]["oa/m"], 1);
        assert_eq!(call.await.unwrap().0, 200);
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        let after = live().await;
        assert_eq!(after["active"], json!({}));
        assert_eq!(after["recent"][0]["status"], "ok");
    }
}

async fn put_settings(gw: &Gw, patch: Value) -> u16 {
    let url = format!("{}/admin/settings", gw.url);
    let got: Value = gw.http.get(&url).bearer_auth("adm").send().await.unwrap().json().await.unwrap();
    let mut s = got["settings"].clone();
    for (k, v) in patch.as_object().unwrap() {
        s[k] = v.clone();
    }
    gw.http.put(&url).bearer_auth("adm").json(&s).send().await.unwrap().status().as_u16()
}

#[tokio::test]
async fn guardrails_mask_and_block_even_on_passthrough() {
    let gw = Gw::new().await;
    gw.key("oa", "good").await;
    gw.key("cl", "good").await;
    let secret = "sk-abcdefghijklmnopqrstuvwx";
    let msg = json!([{"role":"user","content":format!("key {secret} mail a@b.co card 4111 1111 1111 1111")}]);
    assert_eq!(put_settings(&gw, json!({"guard":"mask"})).await, 200);
    // Same client and provider format: the raw body is forwarded, so it has to be the masked one.
    assert_eq!(gw.call("/v1/chat/completions", "", json!({"model":"oa/m","messages":msg})).await.0, 200);
    assert_eq!(gw.call("/v1/messages", "", json!({"model":"cl/m","max_tokens":10,"messages":msg})).await.0, 200);
    for seen in gw.seen.lock().unwrap().iter() {
        let sent = seen.2.to_string();
        assert!(!sent.contains(secret) && !sent.contains("a@b.co") && !sent.contains("4111"), "{sent}");
        assert!(sent.contains("[SECRET]") && sent.contains("[EMAIL]") && sent.contains("[CARD]"), "{sent}");
    }
    let before = gw.seen.lock().unwrap().len();
    assert_eq!(put_settings(&gw, json!({"guard":"block"})).await, 200);
    assert_eq!(gw.call("/v1/chat/completions", "", json!({"model":"oa/m","messages":msg})).await.0, 400);
    assert_eq!(gw.seen.lock().unwrap().len(), before);
}

#[tokio::test]
async fn long_history_is_summarised_but_stored_whole() {
    let gw = Gw::new().await;
    gw.key("oa", "good").await;
    assert_eq!(put_settings(&gw, json!({"summary":true,"summary_model":"oa/s","summary_after_tokens":500})).await, 200);
    let mut messages = Vec::new();
    for i in 0..20 {
        messages.push(json!({"role": if i % 2 == 0 {"user"} else {"assistant"}, "content": format!("turn{i} {}", "word ".repeat(100))}));
    }
    messages.push(json!({"role":"user","content":"last"}));
    let (s, _) = gw.call("/v1/chat/completions", "long", json!({"model":"oa/m","messages":messages})).await;
    assert_eq!(s, 200);
    let sent = gw.seen.lock().unwrap().last().unwrap().2.to_string();
    assert!(sent.contains("Summary of the earlier conversation") && !sent.contains("turn0 ") && sent.contains("last"), "{sent}");
    let stored = gw.http.get(format!("{}/admin/sessions/long", gw.url)).bearer_auth("adm").send().await.unwrap().text().await.unwrap();
    assert!(stored.contains("turn0 "), "{stored}");
}

#[tokio::test]
async fn settings_reject_bad_values() {
    let gw = Gw::new().await;
    for bad in [json!({"guard":"yes"}), json!({"semantic_threshold":0.1}), json!({"daily_usd_limit":-1.0}), json!({"strategy":"magic"})] {
        assert_eq!(put_settings(&gw, bad.clone()).await, 400, "{bad}");
    }
}

#[tokio::test]
async fn round_robin_and_auto_variants() {
    let gw = Gw::new().await;
    gw.key("oa", "k1").await;
    gw.key("oa", "k2").await;
    assert_eq!(put_settings(&gw, json!({"strategy":"round-robin"})).await, 200);
    for _ in 0..2 {
        assert_eq!(gw.chat("oa/m", false).await.0, 200);
    }
    let seen = gw.keys_seen();
    assert_ne!(seen[0], seen[1], "{seen:?}");
    let list = gw.http.get(format!("{}/v1/models", gw.url)).bearer_auth("k").send().await.unwrap().text().await.unwrap();
    for name in ["auto/fast", "auto/cheap", "auto/coding", "auto/smart", "auto/offline"] {
        assert!(list.contains(name), "{name}");
    }
}

#[tokio::test]
async fn semantic_cache_answers_a_reworded_question() {
    let gw = Gw::new().await;
    gw.key("oa", "good").await;
    assert_eq!(put_settings(&gw, json!({"semantic_cache":true,"semantic_model":"oa/e"})).await, 200);
    let ask = |t: &str| json!({"model":"oa/m","messages":[{"role":"user","content":t}]});
    let chats = |gw: &Gw| gw.seen.lock().unwrap().len();
    gw.call("/v1/chat/completions", "", ask("capital of France?")).await;
    gw.call("/v1/chat/completions", "", ask("what is the capital of France")).await;
    assert_eq!(chats(&gw), 1);
    gw.call("/v1/chat/completions", "", ask("tell me a joke")).await;
    assert_eq!(chats(&gw), 2);
}

#[tokio::test]
async fn daily_budget_stops_requests() {
    let gw = Gw::new().await;
    gw.key("oa", "good").await;
    assert_eq!(put_settings(&gw, json!({"daily_usd_limit":0.5})).await, 200);
    assert_eq!(gw.chat("oa/m", false).await.0, 200);
    let extra = bullproxy::db::Extra { cost: Some(0.6), ..Default::default() };
    gw.app.db.record("oa", "m", 0, 1, 1, "ok", extra);
    assert_eq!(gw.chat("oa/m", false).await.0, 429);
}

#[test]
fn a_database_from_the_first_release_still_opens() {
    let path = std::env::temp_dir().join(format!("bull-old-{}.db", std::process::id()));
    let _ = std::fs::remove_file(&path);
    let old = rusqlite::Connection::open(&path).unwrap();
    old.execute_batch("CREATE TABLE usage(id INTEGER PRIMARY KEY, ts INTEGER NOT NULL DEFAULT (unixepoch()), provider TEXT, model TEXT, connection_id INTEGER, input_tokens INTEGER, output_tokens INTEGER, status TEXT);
        CREATE TABLE settings(id INTEGER PRIMARY KEY CHECK(id=1), json TEXT NOT NULL);
        INSERT INTO settings VALUES(1, '{\"rtk\":false}');").unwrap();
    drop(old);
    let db = Db::open(path.to_str().unwrap()).unwrap();
    assert_eq!(db.settings().guard, "off");
    db.record("p", "m", 0, 1, 1, "ok", bullproxy::db::Extra { cost: Some(0.25), ..Default::default() });
    assert_eq!(db.spend_today(), (0.25, 0));
    let _ = std::fs::remove_file(&path);
}

/// An MCP server of the `initialize` era: session id required, replies as SSE.
fn legacy_mcp() -> Router {
    Router::new().route("/mcp", post(|h: HeaderMap, Json(m): Json<Value>| async move {
        let method = m["method"].as_str().unwrap_or_default();
        if method != "initialize" && h.get("mcp-session-id").is_none_or(|v| v != "s1") {
            return StatusCode::NOT_FOUND.into_response();
        }
        let Some(id) = m.get("id") else { return StatusCode::ACCEPTED.into_response() };
        let result = match method {
            "initialize" => json!({"protocolVersion": "2025-11-25", "capabilities": {"tools": {}}}),
            "tools/list" => json!({"tools": [{"name": "echo", "inputSchema": {"type": "object"}}]}),
            _ => json!({"content": [{"type": "text", "text": format!("{} {}", m["params"]["arguments"]["say"].as_str().unwrap_or(""), auth(&h))}]}),
        };
        let event = format!("event: message\ndata: {}\n\n", json!({"jsonrpc": "2.0", "id": id, "result": result}));
        ([("content-type", "text/event-stream"), ("mcp-session-id", "s1")], event).into_response()
    }))
}

/// A stateless 2026-07-28 server: no `initialize`, headers required.
fn modern_mcp() -> Router {
    Router::new().route("/mcp", post(|h: HeaderMap, Json(m): Json<Value>| async move {
        let method = m["method"].as_str().unwrap_or_default();
        let ok = h.get("mcp-method").is_some_and(|v| v == method) && m["params"]["_meta"]["io.modelcontextprotocol/protocolVersion"] == "2026-07-28";
        if !ok {
            return (StatusCode::NOT_FOUND, Json(json!({"jsonrpc": "2.0", "id": m["id"], "error": {"code": -32601, "message": "no such method"}}))).into_response();
        }
        let result = match method {
            "tools/list" => json!({"tools": [{"name": "now", "inputSchema": {"type": "object"}}]}),
            _ => json!({"content": [{"type": "text", "text": "modern"}]}),
        };
        Json(json!({"jsonrpc": "2.0", "id": m["id"], "result": result})).into_response()
    }))
}

/// A stdio server in shell. Its `env` tool returns the names of its environment variables.
const STDIO_MCP: &str = r#"while read -r line; do
id=$(printf '%s' "$line" | sed -n 's/.*"id":\([0-9]*\).*/\1/p')
case "$line" in
*'"method":"initialize"'*) r='{"protocolVersion":"2025-06-18","capabilities":{}}' ;;
*'"method":"tools/list"'*) r='{"tools":[{"name":"env","inputSchema":{"type":"object"}}]}' ;;
*'"method":"tools/call"'*) r="{\"content\":[{\"type\":\"text\",\"text\":\"$(env | cut -d= -f1 | tr '\n' ' ')\"}]}" ;;
*) continue ;;
esac
printf '{"jsonrpc":"2.0","id":%s,"result":%s}\n' "$id" "$r"
done"#;

async fn mcp(gw: &Gw, method: &str, params: Value) -> Value {
    let body = json!({"jsonrpc": "2.0", "id": 1, "method": method, "params": params});
    gw.http.post(format!("{}/mcp", gw.url)).bearer_auth("k").json(&body).send().await.unwrap().json().await.unwrap()
}

#[tokio::test]
async fn mcp_merges_http_modern_and_stdio_servers() {
    let gw = Gw::new().await;
    let old = serve(legacy_mcp()).await;
    let new = serve(modern_mcp()).await;
    gw.admin("mcp", json!({"name": "old", "url": format!("{old}/mcp"), "headers": {"authorization": "Bearer upstream-secret"}})).await;
    gw.admin("mcp", json!({"name": "new", "url": format!("{new}/mcp")})).await;
    gw.admin("mcp", json!({"name": "sh", "command": "/bin/sh", "args": ["-c", STDIO_MCP], "env": {"ONLY_MINE": "1"}})).await;

    let listed = mcp(&gw, "tools/list", json!({})).await;
    let names: Vec<&str> = listed["result"]["tools"].as_array().unwrap().iter().map(|t| t["name"].as_str().unwrap()).collect();
    assert_eq!(names, ["new__now", "old__echo", "sh__env"]);

    let said = mcp(&gw, "tools/call", json!({"name": "old__echo", "arguments": {"say": "hi"}})).await;
    assert_eq!(said["result"]["content"][0]["text"], "hi upstream-secret");
    assert_eq!(said["result"]["resultType"], "complete");
    assert_eq!(mcp(&gw, "tools/call", json!({"name": "new__now"})).await["result"]["content"][0]["text"], "modern");

    // The child gets the basics and its own variables, not the gateway's environment.
    let env = mcp(&gw, "tools/call", json!({"name": "sh__env"})).await;
    let env = env["result"]["content"][0]["text"].as_str().unwrap();
    assert!(env.contains("ONLY_MINE") && !env.contains("CARGO"), "{env}");

    // Secrets are not shown back.
    let admin = gw.http.get(format!("{}/admin/mcp", gw.url)).bearer_auth("adm").send().await.unwrap().text().await.unwrap();
    assert!(!admin.contains("upstream-secret") && admin.contains("authorization"), "{admin}");
    gw.app.mcp.close();
}

#[tokio::test]
async fn mcp_endpoint_checks_key_origin_and_version() {
    let gw = Gw::new().await;
    let url = format!("{}/mcp", gw.url);
    let ping = json!({"jsonrpc": "2.0", "id": 1, "method": "ping"});
    let send = |key: &str, origin: &str, body: Value| {
        let mut r = gw.http.post(&url).bearer_auth(key).json(&body);
        if !origin.is_empty() {
            r = r.header("origin", origin);
        }
        async move { r.send().await.unwrap() }
    };
    assert_eq!(send("k", "", ping.clone()).await.status(), 200);
    assert_eq!(send("adm", "", ping.clone()).await.status(), 401);
    assert_eq!(send("k", "http://evil.example", ping.clone()).await.status(), 403);
    assert_eq!(send("k", "http://localhost.evil.example", ping.clone()).await.status(), 403);
    assert_eq!(send("k", "http://localhost:3000", ping.clone()).await.status(), 200);
    assert_eq!(gw.http.get(&url).send().await.unwrap().status(), 405);
    assert_eq!(send("k", "", json!({"jsonrpc": "2.0", "method": "notifications/initialized"})).await.status(), 202);

    let meta = |v: &str| json!({"jsonrpc": "2.0", "id": 1, "method": "server/discover", "params": {"_meta": {"io.modelcontextprotocol/protocolVersion": v}}});
    let discover = |v: &'static str, method: &'static str| {
        let r = gw.http.post(&url).bearer_auth("k").header("mcp-protocol-version", v).header("mcp-method", method).json(&meta(v));
        async move {
            let r = r.send().await.unwrap();
            (r.status().as_u16(), r.json::<Value>().await.unwrap())
        }
    };
    let (status, body) = discover("2026-07-28", "server/discover").await;
    assert_eq!((status, body["result"]["supportedVersions"][0].as_str()), (200, Some("2026-07-28")));
    assert_eq!(discover("2026-07-28", "tools/list").await.1["error"]["code"], -32020);
    assert_eq!(discover("2099-01-01", "server/discover").await.1["error"]["code"], -32022);

    let bad = gw.http.post(format!("{}/admin/mcp", gw.url)).bearer_auth("adm").json(&json!({"name": "a__b", "command": "true"})).send().await.unwrap();
    assert_eq!(bad.status(), 400);
    let not_admin = gw.http.post(format!("{}/admin/mcp", gw.url)).bearer_auth("k").json(&json!({"name": "x", "command": "true"})).send().await.unwrap();
    assert_eq!(not_admin.status(), 401);
}
