//! OpenAI Responses API (`/v1/responses`, used by Codex) on top of the chat-completions pivot.
//! Stateless: the client sends the whole input each time.

use serde_json::{json, Map, Value};

/// Plain text of a `content` / `output` value.
fn flat_text(v: &Value) -> String {
    match v {
        Value::String(s) => s.clone(),
        Value::Array(parts) => parts.iter().filter_map(|p| p["text"].as_str()).collect::<Vec<_>>().join(""),
        Value::Null => String::new(),
        other => other.to_string(),
    }
}

fn content(v: &Value) -> Value {
    let Some(parts) = v.as_array() else { return v.clone() };
    let mut out = Vec::new();
    for p in parts {
        match p["type"].as_str() {
            Some("input_text" | "output_text" | "text") => out.push(json!({"type": "text", "text": p["text"]})),
            Some("refusal") => out.push(json!({"type": "text", "text": p["refusal"]})),
            Some("input_image") => {
                if let Some(url) = p["image_url"].as_str() {
                    out.push(json!({"type": "image_url", "image_url": {"url": url}}));
                }
            }
            _ => {}
        }
    }
    if out.iter().all(|p| p["type"] == "text") {
        Value::String(flat_text(&Value::Array(out)))
    } else {
        Value::Array(out)
    }
}

/// Appends a tool call to the current assistant turn, opening one if needed.
fn push_call(messages: &mut Vec<Value>, call: Value) {
    if let Some(last) = messages.last_mut() {
        if last["role"] == "assistant" {
            if !last["tool_calls"].is_array() {
                last["tool_calls"] = json!([]);
            }
            if let Some(calls) = last["tool_calls"].as_array_mut() {
                calls.push(call);
                return;
            }
        }
    }
    messages.push(json!({"role": "assistant", "content": Value::Null, "tool_calls": [call]}));
}

/// Responses request → chat-completions body.
pub fn request_to_openai(raw: &Value) -> Result<Value, String> {
    if !raw["previous_response_id"].is_null() {
        return Err("previous_response_id is not supported: send the full input each time".into());
    }
    let mut messages = Vec::new();
    if let Some(s) = raw["instructions"].as_str().filter(|s| !s.is_empty()) {
        messages.push(json!({"role": "system", "content": s}));
    }
    match &raw["input"] {
        Value::String(s) => messages.push(json!({"role": "user", "content": s})),
        Value::Array(items) => {
            for item in items {
                match item["type"].as_str().unwrap_or("message") {
                    "message" => {
                        let role = match item["role"].as_str().unwrap_or("user") {
                            "developer" => "system",
                            r => r,
                        };
                        messages.push(json!({"role": role, "content": content(&item["content"])}));
                    }
                    "function_call" => push_call(
                        &mut messages,
                        json!({"id": item["call_id"], "type": "function",
                               "function": {"name": item["name"], "arguments": item["arguments"]}}),
                    ),
                    "custom_tool_call" => push_call(
                        &mut messages,
                        json!({"id": item["call_id"], "type": "function",
                               "function": {"name": item["name"], "arguments": json!({"input": item["input"]}).to_string()}}),
                    ),
                    "function_call_output" | "custom_tool_call_output" => messages.push(json!(
                        {"role": "tool", "tool_call_id": item["call_id"], "content": flat_text(&item["output"])}
                    )),
                    // Provider-private items (encrypted reasoning, search calls) cannot be replayed elsewhere.
                    _ => {}
                }
            }
        }
        _ => return Err("input is required".into()),
    }
    if messages.iter().all(|m| m["role"] == "system") {
        return Err("input is required".into());
    }

    let mut body = Map::new();
    body.insert("model".into(), raw["model"].clone());
    body.insert("messages".into(), Value::Array(messages));
    for key in ["stream", "temperature", "top_p", "parallel_tool_calls"] {
        if !raw[key].is_null() {
            body.insert(key.into(), raw[key].clone());
        }
    }
    if !raw["max_output_tokens"].is_null() {
        body.insert("max_tokens".into(), raw["max_output_tokens"].clone());
    }
    // Hosted tools (web_search, …) run on OpenAI's servers and are dropped.
    // Freeform ("custom") tools become functions with one string argument.
    let tools: Vec<Value> = raw["tools"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|t| match t["type"].as_str() {
            Some("function") => Some(json!({"type": "function", "function": {
                "name": t["name"], "description": t["description"],
                "parameters": if t["parameters"].is_null() { json!({"type": "object", "properties": {}}) } else { t["parameters"].clone() }}})),
            Some("custom") => Some(json!({"type": "function", "function": {
                "name": t["name"], "description": t["description"],
                "parameters": {"type": "object", "properties": {"input": {"type": "string"}}, "required": ["input"]}}})),
            _ => None,
        })
        .collect();
    if !tools.is_empty() {
        body.insert("tools".into(), Value::Array(tools));
        let choice = &raw["tool_choice"];
        if choice.is_string() {
            body.insert("tool_choice".into(), choice.clone());
        } else if let Some(name) = choice["name"].as_str() {
            body.insert("tool_choice".into(), json!({"type": "function", "function": {"name": name}}));
        }
    }
    let format = &raw["text"]["format"];
    match format["type"].as_str() {
        Some("json_object") => {
            body.insert("response_format".into(), json!({"type": "json_object"}));
        }
        Some("json_schema") => {
            body.insert(
                "response_format".into(),
                json!({"type": "json_schema", "json_schema": {"name": format["name"], "schema": format["schema"], "strict": format["strict"]}}),
            );
        }
        _ => {}
    }
    Ok(Value::Object(body))
}

/// Names of the request's freeform tools, whose calls must be answered as `custom_tool_call`.
pub fn custom_tools(raw: &Value) -> Vec<String> {
    raw["tools"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|t| t["type"] == "custom")
        .filter_map(|t| t["name"].as_str().map(String::from))
        .collect()
}

fn usage(input: u64, output: u64) -> Value {
    json!({"input_tokens": input, "output_tokens": output, "total_tokens": input + output,
           "input_tokens_details": {"cached_tokens": 0}, "output_tokens_details": {"reasoning_tokens": 0}})
}

fn message_item(id: &str, text: &str, status: &str) -> Value {
    let content = if status == "completed" {
        json!([{"type": "output_text", "text": text, "annotations": []}])
    } else {
        json!([])
    };
    json!({"type": "message", "id": id, "status": status, "role": "assistant", "content": content})
}

fn call_item(n: usize, call_id: &str, name: &str, args: &str, custom: bool) -> Value {
    if custom {
        let input = serde_json::from_str::<Value>(args)
            .ok()
            .and_then(|v| v["input"].as_str().map(String::from))
            .unwrap_or_else(|| args.to_string());
        json!({"type": "custom_tool_call", "id": format!("ctc_{n}"), "call_id": call_id, "name": name, "input": input, "status": "completed"})
    } else {
        json!({"type": "function_call", "id": format!("fc_{n}"), "call_id": call_id, "name": name, "arguments": args, "status": "completed"})
    }
}

/// Non-streaming: chat completion → response object.
pub fn from_completion(completion: &Value, model: &str, custom: &[String]) -> Value {
    let choice = &completion["choices"][0];
    let message = &choice["message"];
    let mut output = Vec::new();
    let text = flat_text(&message["content"]);
    if !text.is_empty() {
        output.push(message_item("msg_0", &text, "completed"));
    }
    for (n, call) in message["tool_calls"].as_array().into_iter().flatten().enumerate() {
        let name = call["function"]["name"].as_str().unwrap_or("");
        output.push(call_item(
            n,
            call["id"].as_str().unwrap_or(""),
            name,
            call["function"]["arguments"].as_str().unwrap_or("{}"),
            custom.iter().any(|c| c == name),
        ));
    }
    let cut = choice["finish_reason"] == "length";
    json!({
        "id": format!("resp_{}", completion["id"].as_str().unwrap_or("local")),
        "object": "response",
        "created_at": completion["created"].as_u64().unwrap_or(0),
        "status": if cut { "incomplete" } else { "completed" },
        "incomplete_details": if cut { json!({"reason": "max_output_tokens"}) } else { Value::Null },
        "model": model,
        "output": output,
        "usage": usage(completion["usage"]["prompt_tokens"].as_u64().unwrap_or(0),
                       completion["usage"]["completion_tokens"].as_u64().unwrap_or(0)),
    })
}

/// Turns chat-completion chunks into Responses SSE events.
/// Text is forwarded live; tool calls are emitted whole when the stream ends.
pub struct ResponsesStream {
    model: String,
    custom: Vec<String>,
    seq: u64,
    started: bool,
    text_open: bool,
    text: String,
}

impl ResponsesStream {
    pub fn new(model: String, custom: Vec<String>) -> Self {
        Self { model, custom, seq: 0, started: false, text_open: false, text: String::new() }
    }

    fn event(&mut self, out: &mut String, kind: &str, mut data: Value) {
        data["type"] = json!(kind);
        data["sequence_number"] = json!(self.seq);
        self.seq += 1;
        out.push_str(&format!("event: {kind}\ndata: {data}\n\n"));
    }

    fn envelope(&self, status: &str, output: Value) -> Value {
        json!({"id": "resp_local", "object": "response", "status": status, "model": self.model, "output": output})
    }

    fn start(&mut self, out: &mut String) {
        if self.started {
            return;
        }
        self.started = true;
        let response = self.envelope("in_progress", json!([]));
        self.event(out, "response.created", json!({"response": response}));
        self.event(out, "response.in_progress", json!({"response": response}));
    }

    pub fn chunk(&mut self, chunk: &Value) -> String {
        let mut out = String::new();
        self.start(&mut out);
        let Some(delta) = chunk["choices"][0]["delta"]["content"].as_str().filter(|s| !s.is_empty()) else {
            return out;
        };
        if !self.text_open {
            self.text_open = true;
            self.event(&mut out, "response.output_item.added", json!({"output_index": 0, "item": message_item("msg_0", "", "in_progress")}));
            self.event(&mut out, "response.content_part.added", json!({"item_id": "msg_0", "output_index": 0, "content_index": 0,
                "part": {"type": "output_text", "text": "", "annotations": []}}));
        }
        self.text.push_str(delta);
        self.event(&mut out, "response.output_text.delta", json!({"item_id": "msg_0", "output_index": 0, "content_index": 0, "delta": delta}));
        out
    }

    /// `completion` is the assembled non-streaming form of everything received.
    pub fn end(&mut self, completion: &Value) -> String {
        let mut out = String::new();
        self.start(&mut out);
        let mut response = from_completion(completion, &self.model, &self.custom);
        response["id"] = json!("resp_local");
        let items = response["output"].as_array().cloned().unwrap_or_default();
        for (index, item) in items.iter().enumerate() {
            if item["type"] == "message" {
                let text = self.text.clone();
                self.event(&mut out, "response.output_text.done", json!({"item_id": "msg_0", "output_index": index, "content_index": 0, "text": text}));
                self.event(&mut out, "response.content_part.done", json!({"item_id": "msg_0", "output_index": index, "content_index": 0,
                    "part": item["content"][0]}));
            } else {
                let mut added = item.clone();
                added["status"] = json!("in_progress");
                let (field, kind) = if item["type"] == "custom_tool_call" {
                    ("input", "response.custom_tool_call_input")
                } else {
                    ("arguments", "response.function_call_arguments")
                };
                added[field] = json!("");
                self.event(&mut out, "response.output_item.added", json!({"output_index": index, "item": added}));
                self.event(&mut out, &format!("{kind}.delta"), json!({"item_id": item["id"], "output_index": index, "delta": item[field]}));
                let mut done = json!({"item_id": item["id"], "output_index": index});
                done[field] = item[field].clone();
                self.event(&mut out, &format!("{kind}.done"), done);
            }
            self.event(&mut out, "response.output_item.done", json!({"output_index": index, "item": item}));
        }
        let kind = if response["status"] == "incomplete" { "response.incomplete" } else { "response.completed" };
        self.event(&mut out, kind, json!({"response": response}));
        out
    }

    pub fn failed(&mut self, message: &str) -> String {
        let mut out = String::new();
        self.start(&mut out);
        let mut response = self.envelope("failed", json!([]));
        response["error"] = json!({"code": "upstream_error", "message": message});
        self.event(&mut out, "response.failed", json!({"response": response}));
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn calls_join_their_assistant_turn() {
        let body = request_to_openai(&json!({"model": "m", "instructions": "sys", "input": [
            {"role": "user", "content": [{"type": "input_text", "text": "hi"}]},
            {"type": "message", "role": "assistant", "content": [{"type": "output_text", "text": "ok"}]},
            {"type": "function_call", "call_id": "a", "name": "ls", "arguments": "{}"},
            {"type": "function_call", "call_id": "b", "name": "ls", "arguments": "{}"},
            {"type": "function_call_output", "call_id": "a", "output": "x"},
        ], "tools": [{"type": "web_search"}, {"type": "function", "name": "ls"}]}))
        .unwrap();
        let m = body["messages"].as_array().unwrap();
        assert_eq!(m.len(), 4);
        assert_eq!(m[2]["tool_calls"].as_array().unwrap().len(), 2);
        assert_eq!(m[3]["role"], "tool");
        assert_eq!(body["tools"].as_array().unwrap().len(), 1);
        assert!(request_to_openai(&json!({"model": "m", "input": "x", "previous_response_id": "r"})).is_err());
    }
}
