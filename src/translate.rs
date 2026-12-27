//! Format translation. The pivot is OpenAI Chat Completions.
use crate::providers::Format;
use serde_json::{json, Map, Value};

fn s<'a>(v: &'a Value, k: &str) -> &'a str {
    v[k].as_str().unwrap_or("")
}

fn arr(v: &Value) -> &[Value] {
    v.as_array().map(Vec::as_slice).unwrap_or(&[])
}

/// Plain text of an OpenAI or Claude `content` value.
pub fn text_of(content: &Value) -> String {
    match content {
        Value::String(t) => t.clone(),
        Value::Array(parts) => parts.iter().filter_map(|p| p["text"].as_str()).collect::<Vec<_>>().join(""),
        _ => String::new(),
    }
}

fn copy(from: &Value, to: &mut Map<String, Value>, src: &str, dst: &str) {
    if !from[src].is_null() {
        to.insert(dst.into(), from[src].clone());
    }
}

fn parse_args(args: &str) -> Value {
    serde_json::from_str(args).ok().filter(Value::is_object).unwrap_or_else(|| json!({}))
}

// ---------- Claude client request -> OpenAI ----------

fn claude_image(block: &Value) -> Value {
    let src = &block["source"];
    let url = match s(src, "type") {
        "base64" => format!("data:{};base64,{}", s(src, "media_type"), s(src, "data")),
        _ => s(src, "url").to_string(),
    };
    json!({"type": "image_url", "image_url": {"url": url}})
}

pub fn claude_request_to_openai(req: &Value) -> Value {
    let mut messages = Vec::new();
    let system = text_of(&req["system"]);
    if !system.is_empty() {
        messages.push(json!({"role": "system", "content": system}));
    }
    for m in arr(&req["messages"]) {
        let role = s(m, "role");
        let Some(blocks) = m["content"].as_array() else {
            messages.push(json!({"role": role, "content": m["content"]}));
            continue;
        };
        let mut parts = Vec::new();
        let mut calls = Vec::new();
        for b in blocks {
            match s(b, "type") {
                "text" => parts.push(json!({"type": "text", "text": b["text"]})),
                "image" => parts.push(claude_image(b)),
                "tool_use" => calls.push(json!({"id": b["id"], "type": "function",
                    "function": {"name": b["name"], "arguments": b["input"].to_string()}})),
                // Tool results must directly follow the assistant call, so they go first.
                "tool_result" => {
                    let mut content = text_of(&b["content"]);
                    if b["is_error"] == true {
                        content = format!("Error: {content}");
                    }
                    messages.push(json!({"role": "tool", "tool_call_id": b["tool_use_id"], "content": content}));
                }
                _ => {} // thinking blocks cannot cross providers
            }
        }
        if parts.is_empty() && calls.is_empty() {
            continue;
        }
        let content = if parts.iter().all(|p| p["type"] == "text") {
            if parts.is_empty() { Value::Null } else { Value::String(text_of(&Value::Array(parts))) }
        } else {
            Value::Array(parts)
        };
        let mut msg = json!({"role": role, "content": content});
        if !calls.is_empty() {
            msg["tool_calls"] = Value::Array(calls);
        }
        messages.push(msg);
    }
    let mut out = Map::new();
    out.insert("messages".into(), Value::Array(messages));
    for k in ["model", "stream", "max_tokens", "temperature", "top_p"] {
        copy(req, &mut out, k, k);
    }
    copy(req, &mut out, "stop_sequences", "stop");
    // Server-side Claude tools have no input_schema and cannot be translated.
    let tools: Vec<Value> = arr(&req["tools"])
        .iter()
        .filter(|t| !t["input_schema"].is_null())
        .map(|t| json!({"type": "function", "function": {"name": t["name"], "description": t["description"], "parameters": t["input_schema"]}}))
        .collect();
    if !tools.is_empty() {
        out.insert("tools".into(), Value::Array(tools));
        let choice = &req["tool_choice"];
        match s(choice, "type") {
            "auto" => { out.insert("tool_choice".into(), json!("auto")); }
            "any" => { out.insert("tool_choice".into(), json!("required")); }
            "none" => { out.insert("tool_choice".into(), json!("none")); }
            "tool" => { out.insert("tool_choice".into(), json!({"type": "function", "function": {"name": choice["name"]}})); }
            _ => {}
        }
    }
    Value::Object(out)
}

// ---------- OpenAI -> Claude upstream request ----------

fn image_parts(url: &str) -> Option<(&str, &str)> {
    url.strip_prefix("data:")?.split_once(";base64,")
}

fn claude_blocks(content: &Value) -> Vec<Value> {
    match content {
        Value::String(t) if !t.is_empty() => vec![json!({"type": "text", "text": t})],
        Value::Array(parts) => parts
            .iter()
            .filter_map(|p| match s(p, "type") {
                "text" => Some(json!({"type": "text", "text": p["text"]})),
                "image_url" => {
                    let url = s(&p["image_url"], "url");
                    Some(match image_parts(url) {
                        Some((mt, data)) => json!({"type": "image", "source": {"type": "base64", "media_type": mt, "data": data}}),
                        None => json!({"type": "image", "source": {"type": "url", "url": url}}),
                    })
                }
                _ => None,
            })
            .collect(),
        _ => vec![],
    }
}

/// Append blocks, merging consecutive messages of the same role.
fn push_merged(list: &mut Vec<Value>, role: &str, key: &str, blocks: Vec<Value>) {
    if blocks.is_empty() {
        return;
    }
    if let Some(last) = list.last_mut() {
        if last["role"] == role {
            if let Some(a) = last[key].as_array_mut() {
                a.extend(blocks);
                return;
            }
        }
    }
    let mut m = Map::new();
    m.insert("role".into(), json!(role));
    m.insert(key.into(), Value::Array(blocks));
    list.push(Value::Object(m));
}

fn system_text(req: &Value) -> String {
    arr(&req["messages"])
        .iter()
        .filter(|m| matches!(s(m, "role"), "system" | "developer"))
        .map(|m| text_of(&m["content"]))
        .collect::<Vec<_>>()
        .join("\n\n")
}

fn max_tokens(req: &Value) -> Option<u64> {
    req["max_completion_tokens"].as_u64().or_else(|| req["max_tokens"].as_u64())
}

fn stop_list(req: &Value) -> Option<Value> {
    match &req["stop"] {
        Value::String(x) => Some(json!([x])),
        Value::Array(a) => Some(Value::Array(a.clone())),
        _ => None,
    }
}

pub fn openai_to_claude_request(req: &Value) -> Value {
    let mut messages = Vec::new();
    for m in arr(&req["messages"]) {
        match s(m, "role") {
            "system" | "developer" => {}
            "tool" => push_merged(&mut messages, "user", "content",
                vec![json!({"type": "tool_result", "tool_use_id": m["tool_call_id"], "content": text_of(&m["content"])})]),
            role => {
                let mut blocks = claude_blocks(&m["content"]);
                for c in arr(&m["tool_calls"]) {
                    blocks.push(json!({"type": "tool_use", "id": c["id"], "name": c["function"]["name"],
                        "input": parse_args(s(&c["function"], "arguments"))}));
                }
                push_merged(&mut messages, role, "content", blocks);
            }
        }
    }
    let mut out = Map::new();
    out.insert("messages".into(), Value::Array(messages));
    out.insert("max_tokens".into(), json!(max_tokens(req).unwrap_or(8192)));
    for k in ["model", "stream", "temperature", "top_p"] {
        copy(req, &mut out, k, k);
    }
    let system = system_text(req);
    if !system.is_empty() {
        out.insert("system".into(), json!(system));
    }
    if let Some(stop) = stop_list(req) {
        out.insert("stop_sequences".into(), stop);
    }
    let tools: Vec<Value> = arr(&req["tools"])
        .iter()
        .map(|t| {
            let f = &t["function"];
            let schema = if f["parameters"].is_object() { f["parameters"].clone() } else { json!({"type": "object"}) };
            let mut tool = json!({"name": f["name"], "input_schema": schema});
            if !f["description"].is_null() {
                tool["description"] = f["description"].clone();
            }
            tool
        })
        .collect();
    if !tools.is_empty() {
        out.insert("tools".into(), Value::Array(tools));
        let choice = &req["tool_choice"];
        let mapped = match choice.as_str() {
            Some("auto") => Some(json!({"type": "auto"})),
            Some("required") => Some(json!({"type": "any"})),
            Some("none") => Some(json!({"type": "none"})),
            _ => choice["function"]["name"].as_str().map(|n| json!({"type": "tool", "name": n})),
        };
        if let Some(c) = mapped {
            out.insert("tool_choice".into(), c);
        }
    }
    Value::Object(out)
}

// ---------- OpenAI -> Gemini upstream request ----------

fn gemini_schema(v: &Value) -> Value {
    match v {
        Value::Object(o) => Value::Object(
            o.iter()
                .filter(|(k, _)| !matches!(k.as_str(), "$schema" | "additionalProperties" | "$id" | "default" | "strict"))
                .map(|(k, v)| (k.clone(), gemini_schema(v)))
                .collect(),
        ),
        Value::Array(a) => Value::Array(a.iter().map(gemini_schema).collect()),
        other => other.clone(),
    }
}

fn gemini_parts(content: &Value) -> Vec<Value> {
    match content {
        Value::String(t) if !t.is_empty() => vec![json!({"text": t})],
        Value::Array(parts) => parts
            .iter()
            .filter_map(|p| match s(p, "type") {
                "text" => Some(json!({"text": p["text"]})),
                "image_url" => {
                    let url = s(&p["image_url"], "url");
                    Some(match image_parts(url) {
                        Some((mt, data)) => json!({"inlineData": {"mimeType": mt, "data": data}}),
                        None => json!({"fileData": {"fileUri": url}}),
                    })
                }
                _ => None,
            })
            .collect(),
        _ => vec![],
    }
}

pub fn openai_to_gemini_request(req: &Value) -> Value {
    let mut contents = Vec::new();
    let mut names = std::collections::HashMap::new();
    for m in arr(&req["messages"]) {
        match s(m, "role") {
            "system" | "developer" => {}
            "tool" => {
                let name = names.get(s(m, "tool_call_id")).cloned().unwrap_or_else(|| "tool".to_string());
                push_merged(&mut contents, "user", "parts",
                    vec![json!({"functionResponse": {"name": name, "response": {"result": text_of(&m["content"])}}})]);
            }
            role => {
                let mut parts = gemini_parts(&m["content"]);
                for (i, c) in arr(&m["tool_calls"]).iter().enumerate() {
                    let name = s(&c["function"], "name").to_string();
                    names.insert(s(c, "id").to_string(), name.clone());
                    let mut part = json!({"functionCall": {"name": name, "args": parse_args(s(&c["function"], "arguments"))}});
                    // Google's documented placeholder for history that came from another model.
                    if i == 0 {
                        part["thoughtSignature"] = json!("skip_thought_signature_validator");
                    }
                    parts.push(part);
                }
                push_merged(&mut contents, if role == "assistant" { "model" } else { "user" }, "parts", parts);
            }
        }
    }
    let mut out = json!({"contents": contents});
    let system = system_text(req);
    if !system.is_empty() {
        out["systemInstruction"] = json!({"parts": [{"text": system}]});
    }
    let mut cfg = Map::new();
    copy(req, &mut cfg, "temperature", "temperature");
    copy(req, &mut cfg, "top_p", "topP");
    if let Some(n) = max_tokens(req) {
        cfg.insert("maxOutputTokens".into(), json!(n));
    }
    if let Some(stop) = stop_list(req) {
        cfg.insert("stopSequences".into(), stop);
    }
    if !cfg.is_empty() {
        out["generationConfig"] = Value::Object(cfg);
    }
    let decls: Vec<Value> = arr(&req["tools"])
        .iter()
        .map(|t| {
            let f = &t["function"];
            let mut d = json!({"name": f["name"], "description": f["description"].as_str().unwrap_or("")});
            if f["parameters"]["properties"].as_object().is_some_and(|p| !p.is_empty()) {
                d["parameters"] = gemini_schema(&f["parameters"]);
            }
            d
        })
        .collect();
    if !decls.is_empty() {
        out["tools"] = json!([{"functionDeclarations": decls}]);
        let choice = &req["tool_choice"];
        let cfg = match choice.as_str() {
            Some("required") => Some(json!({"mode": "ANY"})),
            Some("none") => Some(json!({"mode": "NONE"})),
            _ => choice["function"]["name"].as_str().map(|n| json!({"mode": "ANY", "allowedFunctionNames": [n]})),
        };
        if let Some(c) = cfg {
            out["toolConfig"] = json!({"functionCallingConfig": c});
        }
    }
    out
}

// ---------- upstream events -> OpenAI chunks ----------

fn chunk(model: &str, delta: Value, finish: Value) -> Value {
    json!({"id": "chatcmpl-bull", "object": "chat.completion.chunk", "created": 0, "model": model,
        "choices": [{"index": 0, "delta": delta, "finish_reason": finish}]})
}

fn usage_chunk(model: &str, input: u64, output: u64) -> Value {
    json!({"id": "chatcmpl-bull", "object": "chat.completion.chunk", "created": 0, "model": model, "choices": [],
        "usage": {"prompt_tokens": input, "completion_tokens": output, "total_tokens": input + output}})
}

fn finish_from_claude(r: &str) -> &'static str {
    match r {
        "tool_use" => "tool_calls",
        "max_tokens" => "length",
        "refusal" => "content_filter",
        _ => "stop",
    }
}

/// Converts upstream JSON events (or one full response) into OpenAI chunks.
pub struct Upstream {
    format: Format,
    model: String,
    tools: u64,
    input: u64,
    /// Set once the upstream declared the answer complete.
    pub done: bool,
}

impl Upstream {
    pub fn new(format: Format, model: &str) -> Self {
        Upstream { format, model: model.into(), tools: 0, input: 0, done: false }
    }

    fn tool(&mut self, id: Value, name: &Value, args: String) -> Value {
        let index = self.tools;
        self.tools += 1;
        chunk(&self.model, json!({"tool_calls": [{"index": index, "id": id, "type": "function",
            "function": {"name": name, "arguments": args}}]}), Value::Null)
    }

    pub fn event(&mut self, v: &Value) -> Vec<Value> {
        match self.format {
            Format::Openai => {
                if arr(&v["choices"]).iter().any(|c| c["finish_reason"].is_string()) {
                    self.done = true;
                }
                vec![v.clone()]
            }
            Format::Claude => self.claude(v),
            Format::Gemini => self.gemini(v),
        }
    }

    fn claude(&mut self, v: &Value) -> Vec<Value> {
        let m = self.model.clone();
        match s(v, "type") {
            "message_start" => {
                let u = &v["message"]["usage"];
                self.input = ["input_tokens", "cache_read_input_tokens", "cache_creation_input_tokens"]
                    .iter().filter_map(|k| u[*k].as_u64()).sum();
                vec![chunk(&m, json!({"role": "assistant"}), Value::Null)]
            }
            "content_block_start" if v["content_block"]["type"] == "tool_use" => {
                let b = &v["content_block"];
                vec![self.tool(b["id"].clone(), &b["name"], String::new())]
            }
            "content_block_delta" => match s(&v["delta"], "type") {
                "text_delta" => vec![chunk(&m, json!({"content": v["delta"]["text"]}), Value::Null)],
                "input_json_delta" => vec![chunk(&m, json!({"tool_calls": [{"index": self.tools.saturating_sub(1),
                    "function": {"arguments": v["delta"]["partial_json"]}}]}), Value::Null)],
                _ => vec![],
            },
            "message_delta" => vec![
                chunk(&m, json!({}), json!(finish_from_claude(s(&v["delta"], "stop_reason")))),
                usage_chunk(&m, self.input, v["usage"]["output_tokens"].as_u64().unwrap_or(0)),
            ],
            "message_stop" => {
                self.done = true;
                vec![]
            }
            _ => vec![],
        }
    }

    fn gemini(&mut self, v: &Value) -> Vec<Value> {
        let m = self.model.clone();
        let mut out = Vec::new();
        let cand = &v["candidates"][0];
        for p in arr(&cand["content"]["parts"]) {
            if p["thought"] == true {
                continue;
            }
            if let Some(t) = p["text"].as_str() {
                out.push(chunk(&m, json!({"content": t}), Value::Null));
            }
            if p["functionCall"].is_object() {
                let call = &p["functionCall"];
                let id = json!(format!("call_{}_{}", crate::random_hex(6), self.tools));
                let args = if call["args"].is_object() { call["args"].to_string() } else { "{}".into() };
                out.push(self.tool(id, &call["name"], args));
            }
        }
        if let Some(reason) = cand["finishReason"].as_str() {
            let finish = match reason {
                "MAX_TOKENS" => "length",
                "SAFETY" | "RECITATION" | "PROHIBITED_CONTENT" => "content_filter",
                _ if self.tools > 0 => "tool_calls",
                _ => "stop",
            };
            out.push(chunk(&m, json!({}), json!(finish)));
            let u = &v["usageMetadata"];
            let input = u["promptTokenCount"].as_u64().unwrap_or(0);
            let output = u["candidatesTokenCount"].as_u64().unwrap_or(0) + u["thoughtsTokenCount"].as_u64().unwrap_or(0);
            out.push(usage_chunk(&m, input, output));
            self.done = true;
        }
        out
    }

    /// A complete non-streaming upstream response as an OpenAI completion.
    pub fn full(mut self, v: Value) -> Value {
        let chunks = match self.format {
            Format::Openai => return v,
            Format::Gemini => self.gemini(&v),
            Format::Claude => {
                let mut events = vec![json!({"type": "message_start", "message": {"usage": v["usage"]}})];
                for b in arr(&v["content"]) {
                    match s(b, "type") {
                        "text" => events.push(json!({"type": "content_block_delta", "delta": {"type": "text_delta", "text": b["text"]}})),
                        "tool_use" => {
                            events.push(json!({"type": "content_block_start", "content_block": b}));
                            events.push(json!({"type": "content_block_delta", "delta": {"type": "input_json_delta", "partial_json": b["input"].to_string()}}));
                        }
                        _ => {}
                    }
                }
                events.push(json!({"type": "message_delta", "delta": {"stop_reason": v["stop_reason"]}, "usage": v["usage"]}));
                events.iter().flat_map(|e| self.claude(e)).collect()
            }
        };
        let mut a = Assembler::default();
        chunks.iter().for_each(|c| a.add(c));
        a.completion(&self.model)
    }
}

// ---------- OpenAI chunks -> full message ----------

#[derive(Default)]
pub struct Assembler {
    text: String,
    calls: Vec<(u64, String, String, String)>, // index, id, name, arguments
    pub finish: Option<String>,
    pub input: u64,
    pub output: u64,
}

impl Assembler {
    pub fn add(&mut self, c: &Value) {
        let choice = &c["choices"][0];
        let delta = if choice["delta"].is_object() { &choice["delta"] } else { &choice["message"] };
        if let Some(t) = delta["content"].as_str() {
            self.text.push_str(t);
        }
        for (n, t) in arr(&delta["tool_calls"]).iter().enumerate() {
            let index = t["index"].as_u64().unwrap_or(n as u64);
            let pos = match self.calls.iter().position(|c| c.0 == index) {
                Some(p) => p,
                None => {
                    self.calls.push((index, String::new(), String::new(), String::new()));
                    self.calls.len() - 1
                }
            };
            let call = &mut self.calls[pos];
            if !s(t, "id").is_empty() {
                call.1 = s(t, "id").into();
            }
            if !s(&t["function"], "name").is_empty() {
                call.2 = s(&t["function"], "name").into();
            }
            call.3.push_str(s(&t["function"], "arguments"));
        }
        if let Some(f) = choice["finish_reason"].as_str() {
            self.finish = Some(f.into());
        }
        if c["usage"].is_object() {
            self.input = c["usage"]["prompt_tokens"].as_u64().unwrap_or(self.input);
            self.output = c["usage"]["completion_tokens"].as_u64().unwrap_or(self.output);
        }
    }

    pub fn message(&self) -> Value {
        let content = if self.text.is_empty() && !self.calls.is_empty() { Value::Null } else { json!(self.text) };
        let mut m = json!({"role": "assistant", "content": content});
        if !self.calls.is_empty() {
            m["tool_calls"] = self.calls.iter()
                .map(|c| json!({"id": c.1, "type": "function", "function": {"name": c.2, "arguments": c.3}}))
                .collect();
        }
        m
    }

    pub fn completion(&self, model: &str) -> Value {
        json!({"id": "chatcmpl-bull", "object": "chat.completion", "created": 0, "model": model,
            "choices": [{"index": 0, "message": self.message(), "finish_reason": self.finish.as_deref().unwrap_or("stop")}],
            "usage": {"prompt_tokens": self.input, "completion_tokens": self.output, "total_tokens": self.input + self.output}})
    }
}

// ---------- OpenAI -> Claude client response ----------

fn claude_stop(finish: &str) -> &'static str {
    match finish {
        "tool_calls" => "tool_use",
        "length" => "max_tokens",
        "content_filter" => "refusal",
        _ => "end_turn",
    }
}

pub fn openai_to_claude_response(v: &Value, model: &str) -> Value {
    let choice = &v["choices"][0];
    let msg = &choice["message"];
    let mut content = Vec::new();
    let text = text_of(&msg["content"]);
    if !text.is_empty() {
        content.push(json!({"type": "text", "text": text}));
    }
    for c in arr(&msg["tool_calls"]) {
        content.push(json!({"type": "tool_use", "id": c["id"], "name": c["function"]["name"], "input": parse_args(s(&c["function"], "arguments"))}));
    }
    json!({"id": "msg_bull", "type": "message", "role": "assistant", "model": model, "content": content,
        "stop_reason": claude_stop(s(choice, "finish_reason")), "stop_sequence": null,
        "usage": {"input_tokens": v["usage"]["prompt_tokens"].as_u64().unwrap_or(0), "output_tokens": v["usage"]["completion_tokens"].as_u64().unwrap_or(0)}})
}

/// Turns OpenAI chunks into Claude SSE. Text streams live; tool blocks are sent whole at the end,
/// because OpenAI may interleave parallel call fragments and Claude blocks cannot interleave.
#[derive(Default)]
pub struct ClaudeStream {
    started: bool,
    text_open: bool,
    acc: Assembler,
}

fn sse(v: Value) -> String {
    format!("event: {}\ndata: {v}\n\n", s(&v, "type"))
}

impl ClaudeStream {
    fn start(&mut self, model: &str) -> String {
        if self.started {
            return String::new();
        }
        self.started = true;
        sse(json!({"type": "message_start", "message": {"id": "msg_bull", "type": "message", "role": "assistant", "model": model,
            "content": [], "stop_reason": null, "stop_sequence": null, "usage": {"input_tokens": 0, "output_tokens": 0}}}))
    }

    pub fn chunk(&mut self, c: &Value, model: &str) -> String {
        self.acc.add(c);
        let mut out = self.start(model);
        if let Some(t) = c["choices"][0]["delta"]["content"].as_str().filter(|t| !t.is_empty()) {
            if !self.text_open {
                self.text_open = true;
                out += &sse(json!({"type": "content_block_start", "index": 0, "content_block": {"type": "text", "text": ""}}));
            }
            out += &sse(json!({"type": "content_block_delta", "index": 0, "delta": {"type": "text_delta", "text": t}}));
        }
        out
    }

    pub fn end(&mut self, model: &str) -> String {
        let mut out = self.start(model);
        let mut index = 0;
        if self.text_open {
            out += &sse(json!({"type": "content_block_stop", "index": 0}));
            index = 1;
        }
        for (_, id, name, args) in &self.acc.calls {
            out += &sse(json!({"type": "content_block_start", "index": index, "content_block": {"type": "tool_use", "id": id, "name": name, "input": {}}}));
            out += &sse(json!({"type": "content_block_delta", "index": index, "delta": {"type": "input_json_delta", "partial_json": args}}));
            out += &sse(json!({"type": "content_block_stop", "index": index}));
            index += 1;
        }
        out += &sse(json!({"type": "message_delta", "delta": {"stop_reason": claude_stop(self.acc.finish.as_deref().unwrap_or("stop")), "stop_sequence": null},
            "usage": {"input_tokens": self.acc.input, "output_tokens": self.acc.output}}));
        out + &sse(json!({"type": "message_stop"}))
    }
}
