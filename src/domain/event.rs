use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Usage {
    pub input_tokens: u64,
    pub output_tokens: u64,
    pub total_tokens: u64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RateLimitSnapshot {
    pub name: Option<String>,
    pub remaining: Option<i64>,
    pub reset_seconds: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AgentEvent {
    pub event: String,
    pub timestamp: DateTime<Utc>,
    pub codex_app_server_pid: Option<u32>,
    pub usage: Option<Usage>,
    pub session_id: Option<String>,
    pub thread_id: Option<String>,
    pub turn_id: Option<String>,
    pub message: Option<String>,
    pub payload: Option<Value>,
    pub rate_limits: Vec<RateLimitSnapshot>,
}
