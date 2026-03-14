use chrono::Utc;
use serde_json::{json, Value};

use crate::domain::event::{AgentEvent, RateLimitSnapshot, Usage};

pub fn initialize_request(id: u64) -> Value {
    json!({
        "id": id,
        "method": "initialize",
        "params": {
            "clientInfo": { "name": "symphony-rs", "version": env!("CARGO_PKG_VERSION") },
            "capabilities": {}
        }
    })
}

pub fn initialized_notification() -> Value {
    json!({
        "method": "initialized",
        "params": {}
    })
}

pub fn thread_start_request(
    id: u64,
    approval_policy: Option<Value>,
    sandbox: Option<Value>,
    cwd: &str,
    dynamic_tools: &[Value],
) -> Value {
    json!({
        "id": id,
        "method": "thread/start",
        "params": {
            "approvalPolicy": approval_policy,
            "sandbox": sandbox,
            "cwd": cwd,
            "dynamicTools": dynamic_tools,
        }
    })
}

pub fn turn_start_request(
    id: u64,
    thread_id: &str,
    cwd: &str,
    title: &str,
    input: &str,
    approval_policy: Option<Value>,
    sandbox_policy: Option<Value>,
) -> Value {
    json!({
        "id": id,
        "method": "turn/start",
        "params": {
            "threadId": thread_id,
            "input": [{ "type": "text", "text": input }],
            "cwd": cwd,
            "title": title,
            "approvalPolicy": approval_policy,
            "sandboxPolicy": sandbox_policy
        }
    })
}

pub fn extract_thread_id(value: &Value) -> Option<String> {
    value
        .pointer("/result/thread/id")
        .and_then(Value::as_str)
        .map(ToString::to_string)
}

pub fn extract_turn_id(value: &Value) -> Option<String> {
    value
        .pointer("/result/turn/id")
        .and_then(Value::as_str)
        .map(ToString::to_string)
}

pub fn summarize_protocol_message(value: &Value) -> AgentEvent {
    let event_name = value
        .get("method")
        .and_then(Value::as_str)
        .map(ToString::to_string)
        .or_else(|| {
            value
                .get("event")
                .and_then(Value::as_str)
                .map(ToString::to_string)
        })
        .unwrap_or_else(|| "other_message".to_string());

    let usage = extract_usage(value);
    let thread_id = value
        .pointer("/params/threadId")
        .and_then(Value::as_str)
        .map(ToString::to_string)
        .or_else(|| {
            value
                .pointer("/result/thread/id")
                .and_then(Value::as_str)
                .map(ToString::to_string)
        });
    let turn_id = value
        .pointer("/params/turnId")
        .and_then(Value::as_str)
        .map(ToString::to_string)
        .or_else(|| {
            value
                .pointer("/result/turn/id")
                .and_then(Value::as_str)
                .map(ToString::to_string)
        });

    let session_id = match (&thread_id, &turn_id) {
        (Some(thread), Some(turn)) => Some(format!("{thread}-{turn}")),
        _ => None,
    };

    AgentEvent {
        event: event_name,
        timestamp: Utc::now(),
        codex_app_server_pid: None,
        usage,
        session_id,
        thread_id,
        turn_id,
        message: Some(human_message(value)),
        payload: Some(value.clone()),
        rate_limits: extract_rate_limits(value),
    }
}

pub fn is_turn_completed(value: &Value) -> bool {
    method(value) == Some("turn/completed")
}

pub fn is_turn_failed(value: &Value) -> bool {
    method(value) == Some("turn/failed")
}

pub fn is_turn_cancelled(value: &Value) -> bool {
    method(value) == Some("turn/cancelled")
}

pub fn requires_user_input(value: &Value) -> bool {
    method(value) == Some("item/tool/requestUserInput")
        || value
            .pointer("/params/inputRequired")
            .and_then(Value::as_bool)
            == Some(true)
}

pub fn dynamic_tool_call(value: &Value) -> Option<(String, Value, Value)> {
    if method(value) != Some("item/tool/call") {
        return None;
    }
    let id = value.get("id")?.clone();
    let name = value
        .pointer("/params/name")
        .and_then(Value::as_str)
        .or_else(|| value.pointer("/params/tool").and_then(Value::as_str))?
        .to_string();
    let args = value
        .pointer("/params/arguments")
        .cloned()
        .unwrap_or(Value::Null);
    Some((name, id, args))
}

pub fn tool_result_response(id: Value, payload: Value) -> Value {
    json!({
        "id": id,
        "result": payload
    })
}

pub fn approval_response(id: Value, approved: bool) -> Value {
    json!({
        "id": id,
        "result": { "approved": approved }
    })
}

pub fn approval_decision_response(id: Value, decision: &str) -> Value {
    json!({
        "id": id,
        "result": { "decision": decision }
    })
}

pub fn tool_user_input_response(id: Value, text: &str) -> Value {
    json!({
        "id": id,
        "result": {
            "text": text
        }
    })
}

pub fn response_id(value: &Value) -> Option<u64> {
    value.get("id").and_then(Value::as_u64)
}

fn method(value: &Value) -> Option<&str> {
    value.get("method").and_then(Value::as_str)
}

fn extract_usage(value: &Value) -> Option<Usage> {
    let usage = value
        .pointer("/params/usage")
        .or_else(|| value.pointer("/result/usage"))?;
    Some(Usage {
        input_tokens: usage
            .get("inputTokens")
            .and_then(Value::as_u64)
            .unwrap_or(0),
        output_tokens: usage
            .get("outputTokens")
            .and_then(Value::as_u64)
            .unwrap_or(0),
        total_tokens: usage
            .get("totalTokens")
            .and_then(Value::as_u64)
            .unwrap_or(0),
    })
}

fn extract_rate_limits(value: &Value) -> Vec<RateLimitSnapshot> {
    value
        .pointer("/params/rateLimits")
        .and_then(Value::as_array)
        .map(|items| {
            items
                .iter()
                .map(|item| RateLimitSnapshot {
                    name: item
                        .get("name")
                        .and_then(Value::as_str)
                        .map(ToString::to_string),
                    remaining: item.get("remaining").and_then(Value::as_i64),
                    reset_seconds: item.get("resetSeconds").and_then(Value::as_i64),
                })
                .collect()
        })
        .unwrap_or_default()
}

fn human_message(value: &Value) -> String {
    if let Some(message) = value.pointer("/params/message").and_then(Value::as_str) {
        return message.to_string();
    }
    if let Some(method) = method(value) {
        return method.to_string();
    }
    "protocol message".to_string()
}
