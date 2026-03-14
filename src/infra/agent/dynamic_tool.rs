use serde_json::{json, Value};

use crate::{
    domain::{config::ServiceConfig, error::SymphonyError},
    infra::linear,
};

const LINEAR_GRAPHQL_TOOL: &str = "linear_graphql";

pub fn tool_specs() -> Vec<Value> {
    vec![json!({
        "name": LINEAR_GRAPHQL_TOOL,
        "description": "Execute a raw GraphQL query or mutation against Linear using Symphony's configured auth.",
        "inputSchema": {
            "type": "object",
            "additionalProperties": false,
            "required": ["query"],
            "properties": {
                "query": {
                    "type": "string",
                    "description": "GraphQL query or mutation document to execute against Linear."
                },
                "variables": {
                    "type": ["object", "null"],
                    "description": "Optional GraphQL variables object.",
                    "additionalProperties": true
                }
            }
        }
    })]
}

pub async fn execute(tool: &str, arguments: Value, config: &ServiceConfig) -> Value {
    match tool {
        LINEAR_GRAPHQL_TOOL => {
            execute_linear_graphql_with(arguments, |query, variables| async move {
                linear::graphql_raw(config, &query, variables).await
            })
            .await
        }
        other => failure_response(json!({
            "error": {
                "message": format!("Unsupported dynamic tool: {other:?}."),
                "supportedTools": supported_tool_names(),
            }
        })),
    }
}

async fn execute_linear_graphql_with<F, Fut>(arguments: Value, mut linear_client: F) -> Value
where
    F: FnMut(String, Value) -> Fut,
    Fut: std::future::Future<Output = Result<Value, SymphonyError>>,
{
    let (query, variables) = match normalize_linear_graphql_arguments(arguments) {
        Ok(value) => value,
        Err(reason) => return failure_response(tool_error_payload(reason)),
    };

    match linear_client(query, variables).await {
        Ok(payload) => graphql_response(payload),
        Err(error) => failure_response(tool_error_payload(error)),
    }
}

fn normalize_linear_graphql_arguments(arguments: Value) -> Result<(String, Value), ToolError> {
    match arguments {
        Value::String(query) => {
            let trimmed = query.trim().to_string();
            if trimmed.is_empty() {
                Err(ToolError::MissingQuery)
            } else {
                Ok((trimmed, json!({})))
            }
        }
        Value::Object(arguments) => {
            let query = arguments
                .get("query")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|query| !query.is_empty())
                .ok_or(ToolError::MissingQuery)?
                .to_string();

            let variables = arguments
                .get("variables")
                .cloned()
                .unwrap_or_else(|| json!({}));
            if !variables.is_object() && !variables.is_null() {
                return Err(ToolError::InvalidVariables);
            }

            Ok((query, variables))
        }
        _ => Err(ToolError::InvalidArguments),
    }
}

fn graphql_response(payload: Value) -> Value {
    let success = payload
        .get("errors")
        .and_then(Value::as_array)
        .map(|errors| errors.is_empty())
        .unwrap_or(true);
    dynamic_tool_response(success, encode_payload(&payload))
}

fn failure_response(payload: Value) -> Value {
    dynamic_tool_response(false, encode_payload(&payload))
}

fn dynamic_tool_response(success: bool, output: String) -> Value {
    json!({
        "success": success,
        "output": output,
        "contentItems": [
            {
                "type": "inputText",
                "text": output
            }
        ]
    })
}

fn encode_payload(payload: &Value) -> String {
    serde_json::to_string_pretty(payload).unwrap_or_else(|_| payload.to_string())
}

fn supported_tool_names() -> Vec<&'static str> {
    vec![LINEAR_GRAPHQL_TOOL]
}

fn tool_error_payload(error: impl Into<ToolError>) -> Value {
    match error.into() {
        ToolError::MissingQuery => json!({
            "error": {
                "message": "`linear_graphql` requires a non-empty `query` string."
            }
        }),
        ToolError::InvalidArguments => json!({
            "error": {
                "message": "`linear_graphql` expects either a GraphQL query string or an object with `query` and optional `variables`."
            }
        }),
        ToolError::InvalidVariables => json!({
            "error": {
                "message": "`linear_graphql.variables` must be a JSON object when provided."
            }
        }),
        ToolError::Symphony(SymphonyError::MissingTrackerApiKey) => json!({
            "error": {
                "message": "Symphony is missing Linear auth. Set `linear.api_key` in `WORKFLOW.md` or export `LINEAR_API_KEY`."
            }
        }),
        ToolError::Symphony(SymphonyError::LinearApiStatus { status }) => json!({
            "error": {
                "message": format!("Linear GraphQL request failed with HTTP {status}."),
                "status": status
            }
        }),
        ToolError::Symphony(SymphonyError::LinearApiRequest { message }) => json!({
            "error": {
                "message": "Linear GraphQL request failed before receiving a successful response.",
                "reason": message
            }
        }),
        ToolError::Symphony(other) => json!({
            "error": {
                "message": "Linear GraphQL tool execution failed.",
                "reason": other.to_string()
            }
        }),
    }
}

enum ToolError {
    MissingQuery,
    InvalidArguments,
    InvalidVariables,
    Symphony(SymphonyError),
}

impl From<SymphonyError> for ToolError {
    fn from(value: SymphonyError) -> Self {
        Self::Symphony(value)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_config() -> ServiceConfig {
        ServiceConfig {
            tracker: crate::domain::config::TrackerConfig {
                kind: "linear".to_string(),
                endpoint: "https://api.linear.app/graphql".to_string(),
                api_key: None,
                project_slug: Some("proj".to_string()),
                active_states: vec!["Todo".to_string()],
                terminal_states: vec!["Done".to_string()],
            },
            polling: crate::domain::config::PollingConfig {
                interval_ms: 30_000,
            },
            workspace: crate::domain::config::WorkspaceConfig {
                root: "/tmp".to_string(),
            },
            hooks: crate::domain::config::HooksConfig::default(),
            agent: crate::domain::config::AgentConfig {
                max_concurrent_agents: 1,
                max_turns: 2,
                max_retry_backoff_ms: 300_000,
                max_concurrent_agents_by_state: std::collections::HashMap::new(),
            },
            codex: crate::domain::config::CodexConfig {
                command: "codex app-server".to_string(),
                approval_policy: None,
                thread_sandbox: None,
                turn_sandbox_policy: None,
                turn_timeout_ms: 1_000,
                read_timeout_ms: 100,
                stall_timeout_ms: 100,
            },
        }
    }

    #[test]
    fn tool_specs_advertise_linear_graphql_contract() {
        let specs = tool_specs();
        assert_eq!(specs.len(), 1);
        assert_eq!(
            specs[0]["name"],
            Value::String("linear_graphql".to_string())
        );
        assert_eq!(specs[0]["inputSchema"]["required"], json!(["query"]));
    }

    #[tokio::test]
    async fn unsupported_tool_returns_supported_tool_list() {
        let response = execute("not_a_real_tool", json!({}), &test_config()).await;
        assert_eq!(response["success"], Value::Bool(false));
        assert!(response["output"]
            .as_str()
            .unwrap()
            .contains("supportedTools"));
    }

    #[tokio::test]
    async fn invalid_linear_graphql_arguments_are_rejected() {
        let response = execute(
            "linear_graphql",
            json!({ "variables": { "id": "c1" } }),
            &test_config(),
        )
        .await;
        assert_eq!(response["success"], Value::Bool(false));
        assert!(response["output"]
            .as_str()
            .unwrap()
            .contains("requires a non-empty `query`"));
    }

    #[tokio::test]
    async fn linear_graphql_success_payloads_are_marked_successful() {
        let response = execute_linear_graphql_with(
            json!({
                "query": "query Viewer { viewer { id } }",
                "variables": { "includeTeams": false }
            }),
            |_query, _variables| async {
                Ok(json!({
                    "data": {
                        "viewer": {
                            "id": "usr_123"
                        }
                    }
                }))
            },
        )
        .await;

        assert_eq!(response["success"], Value::Bool(true));
        assert!(response["output"].as_str().unwrap().contains("usr_123"));
    }
}
