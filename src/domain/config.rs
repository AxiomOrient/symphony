use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::domain::error::SymphonyError;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TrackerConfig {
    pub kind: String,
    pub endpoint: String,
    pub api_key: Option<String>,
    pub project_slug: Option<String>,
    pub active_states: Vec<String>,
    pub terminal_states: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PollingConfig {
    pub interval_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkspaceConfig {
    pub root: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct HooksConfig {
    pub after_create: Option<String>,
    pub before_run: Option<String>,
    pub after_run: Option<String>,
    pub before_remove: Option<String>,
    pub timeout_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AgentConfig {
    pub max_concurrent_agents: usize,
    pub max_turns: u64,
    pub max_retry_backoff_ms: u64,
    pub max_concurrent_agents_by_state: std::collections::HashMap<String, usize>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CodexConfig {
    pub command: String,
    pub approval_policy: Option<Value>,
    pub thread_sandbox: Option<Value>,
    pub turn_sandbox_policy: Option<Value>,
    pub turn_timeout_ms: u64,
    pub read_timeout_ms: u64,
    pub stall_timeout_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ServiceConfig {
    pub tracker: TrackerConfig,
    pub polling: PollingConfig,
    pub workspace: WorkspaceConfig,
    pub hooks: HooksConfig,
    pub agent: AgentConfig,
    pub codex: CodexConfig,
}

impl ServiceConfig {
    pub fn from_workflow_config(root: &Map<String, Value>) -> Result<Self, SymphonyError> {
        let tracker = root
            .get("tracker")
            .and_then(Value::as_object)
            .cloned()
            .unwrap_or_default();

        let polling = root
            .get("polling")
            .and_then(Value::as_object)
            .cloned()
            .unwrap_or_default();

        let workspace = root
            .get("workspace")
            .and_then(Value::as_object)
            .cloned()
            .unwrap_or_default();

        let hooks = root
            .get("hooks")
            .and_then(Value::as_object)
            .cloned()
            .unwrap_or_default();

        let agent = root
            .get("agent")
            .and_then(Value::as_object)
            .cloned()
            .unwrap_or_default();

        let codex = root
            .get("codex")
            .and_then(Value::as_object)
            .cloned()
            .unwrap_or_default();

        Ok(Self {
            tracker: TrackerConfig {
                kind: string_value(&tracker, "kind").unwrap_or_else(|| "linear".to_string()),
                endpoint: string_value(&tracker, "endpoint")
                    .unwrap_or_else(|| "https://api.linear.app/graphql".to_string()),
                api_key: string_value(&tracker, "api_key"),
                project_slug: string_value(&tracker, "project_slug"),
                active_states: string_list(&tracker, "active_states")
                    .unwrap_or_else(|| vec!["Todo".to_string(), "In Progress".to_string()]),
                terminal_states: string_list(&tracker, "terminal_states").unwrap_or_else(|| {
                    vec![
                        "Closed".to_string(),
                        "Cancelled".to_string(),
                        "Canceled".to_string(),
                        "Duplicate".to_string(),
                        "Done".to_string(),
                    ]
                }),
            },
            polling: PollingConfig {
                interval_ms: integer_like(&polling, "interval_ms").unwrap_or(30_000),
            },
            workspace: WorkspaceConfig {
                root: string_value(&workspace, "root").unwrap_or_else(default_workspace_root),
            },
            hooks: HooksConfig {
                after_create: string_value(&hooks, "after_create"),
                before_run: string_value(&hooks, "before_run"),
                after_run: string_value(&hooks, "after_run"),
                before_remove: string_value(&hooks, "before_remove"),
                timeout_ms: match integer_like(&hooks, "timeout_ms").unwrap_or(60_000) {
                    0 => 60_000,
                    value => value,
                },
            },
            agent: AgentConfig {
                max_concurrent_agents: integer_like(&agent, "max_concurrent_agents").unwrap_or(10)
                    as usize,
                max_turns: match integer_like(&agent, "max_turns").unwrap_or(20) {
                    0 => 20,
                    value => value,
                },
                max_retry_backoff_ms: integer_like(&agent, "max_retry_backoff_ms")
                    .unwrap_or(300_000),
                max_concurrent_agents_by_state: positive_int_map(
                    &agent,
                    "max_concurrent_agents_by_state",
                ),
            },
            codex: CodexConfig {
                command: string_value(&codex, "command")
                    .unwrap_or_else(|| "codex app-server".to_string()),
                approval_policy: codex.get("approval_policy").cloned(),
                thread_sandbox: codex.get("thread_sandbox").cloned(),
                turn_sandbox_policy: codex.get("turn_sandbox_policy").cloned(),
                turn_timeout_ms: integer_like(&codex, "turn_timeout_ms").unwrap_or(3_600_000),
                read_timeout_ms: integer_like(&codex, "read_timeout_ms").unwrap_or(5_000),
                stall_timeout_ms: codex
                    .get("stall_timeout_ms")
                    .and_then(value_to_i64)
                    .unwrap_or(300_000),
            },
        })
    }

    pub fn validate_for_dispatch(&self) -> Result<(), SymphonyError> {
        if self.tracker.kind.to_lowercase() != "linear" {
            return Err(SymphonyError::UnsupportedTrackerKind {
                kind: self.tracker.kind.clone(),
            });
        }
        if self.tracker.api_key.as_deref().unwrap_or("").is_empty() {
            return Err(SymphonyError::MissingTrackerApiKey);
        }
        if self
            .tracker
            .project_slug
            .as_deref()
            .unwrap_or("")
            .is_empty()
        {
            return Err(SymphonyError::MissingTrackerProjectSlug);
        }
        if self.codex.command.trim().is_empty() {
            return Err(SymphonyError::MissingCodexCommand);
        }
        Ok(())
    }
}

fn default_workspace_root() -> String {
    std::env::temp_dir()
        .join("symphony_workspaces")
        .to_string_lossy()
        .into_owned()
}

fn string_value(map: &Map<String, Value>, key: &str) -> Option<String> {
    map.get(key).and_then(|value| match value {
        Value::String(text) => Some(resolve_env_indirection(text)),
        _ => None,
    })
}

fn string_list(map: &Map<String, Value>, key: &str) -> Option<Vec<String>> {
    map.get(key).and_then(|value| match value {
        Value::Array(items) => Some(
            items
                .iter()
                .filter_map(|item| item.as_str().map(ToString::to_string))
                .collect(),
        ),
        _ => None,
    })
}

fn integer_like(map: &Map<String, Value>, key: &str) -> Option<u64> {
    map.get(key).and_then(|value| match value {
        Value::Number(number) => number.as_u64(),
        Value::String(text) => resolve_env_indirection(text).parse::<u64>().ok(),
        _ => None,
    })
}

fn value_to_i64(value: &Value) -> Option<i64> {
    match value {
        Value::Number(number) => number.as_i64(),
        Value::String(text) => resolve_env_indirection(text).parse::<i64>().ok(),
        _ => None,
    }
}

fn positive_int_map(
    map: &Map<String, Value>,
    key: &str,
) -> std::collections::HashMap<String, usize> {
    map.get(key)
        .and_then(Value::as_object)
        .map(|values| {
            values
                .iter()
                .filter_map(|(k, v)| {
                    let n = match v {
                        Value::Number(number) => number.as_u64(),
                        Value::String(text) => resolve_env_indirection(text).parse::<u64>().ok(),
                        _ => None,
                    }?;
                    (n > 0).then_some((k.to_lowercase(), n as usize))
                })
                .collect()
        })
        .unwrap_or_default()
}

pub fn resolve_env_indirection(raw: &str) -> String {
    if let Some(name) = raw.strip_prefix('$') {
        std::env::var(name).unwrap_or_default()
    } else {
        raw.to_string()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn agent_max_turns_defaults_to_twenty() {
        let config = ServiceConfig::from_workflow_config(&Map::new()).unwrap();
        assert_eq!(config.agent.max_turns, 20);
    }

    #[test]
    fn agent_max_turns_uses_explicit_positive_value() {
        let mut root = Map::new();
        let mut agent = Map::new();
        agent.insert("max_turns".to_string(), Value::from(7));
        root.insert("agent".to_string(), Value::Object(agent));

        let config = ServiceConfig::from_workflow_config(&root).unwrap();
        assert_eq!(config.agent.max_turns, 7);
    }

    #[test]
    fn workspace_root_defaults_to_system_temp_directory() {
        let config = ServiceConfig::from_workflow_config(&Map::new()).unwrap();
        let expected = std::env::temp_dir().join("symphony_workspaces");
        assert_eq!(std::path::PathBuf::from(config.workspace.root), expected);
    }

    #[test]
    fn validate_for_dispatch_rejects_blank_codex_command() {
        let mut root = Map::new();
        root.insert(
            "tracker".to_string(),
            Value::Object(Map::from_iter([
                ("kind".to_string(), Value::from("linear")),
                ("api_key".to_string(), Value::from("token")),
                ("project_slug".to_string(), Value::from("proj")),
            ])),
        );
        root.insert(
            "codex".to_string(),
            Value::Object(Map::from_iter([(
                "command".to_string(),
                Value::from("   "),
            )])),
        );

        let config = ServiceConfig::from_workflow_config(&root).unwrap();
        let error = config.validate_for_dispatch().unwrap_err();
        assert!(matches!(error, SymphonyError::MissingCodexCommand));
    }
}
