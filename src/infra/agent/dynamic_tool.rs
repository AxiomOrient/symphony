use serde_json::{json, Value};

use crate::{
    domain::{config::ServiceConfig, error::SymphonyError},
    infra::linear,
};

const LINEAR_GRAPHQL_TOOL: &str = "linear_graphql";
const LINEAR_GRAPHQL_QUERY_ARG: &str = "query";
const LINEAR_GRAPHQL_VARIABLES_ARG: &str = "variables";
const TRACKER_API_KEY_HINT: &str =
    "Symphony is missing Linear auth. Set `tracker.api_key` in `WORKFLOW.md` or export `LINEAR_API_KEY`.";
const MISSING_QUERY_MESSAGE: &str = "`linear_graphql` requires a non-empty `query` string.";
const INVALID_ARGUMENTS_MESSAGE: &str =
    "`linear_graphql` expects either a GraphQL query string or an object with `query` and optional `variables`.";
const INVALID_VARIABLES_MESSAGE: &str =
    "`linear_graphql.variables` must be a JSON object when provided.";
const LINEAR_REQUEST_FAILURE_MESSAGE: &str =
    "Linear GraphQL request failed before receiving a successful response.";
const TOOL_EXECUTION_FAILURE_MESSAGE: &str = "Linear GraphQL tool execution failed.";

#[derive(Clone, Copy)]
struct ToolDefinition {
    name: &'static str,
    description: &'static str,
    required_argument: &'static str,
    argument_rules: &'static [ToolArgumentRule],
}

#[derive(Clone, Copy)]
struct ToolArgumentRule {
    name: &'static str,
    schema: fn() -> Value,
}

const LINEAR_GRAPHQL_ARGUMENT_RULES: &[ToolArgumentRule] = &[
    ToolArgumentRule {
        name: LINEAR_GRAPHQL_QUERY_ARG,
        schema: query_argument_schema,
    },
    ToolArgumentRule {
        name: LINEAR_GRAPHQL_VARIABLES_ARG,
        schema: variables_argument_schema,
    },
];

const TOOL_DEFINITIONS: &[ToolDefinition] = &[ToolDefinition {
    name: LINEAR_GRAPHQL_TOOL,
    description:
        "Execute a raw GraphQL query or mutation against Linear using Symphony's configured auth.",
    required_argument: LINEAR_GRAPHQL_QUERY_ARG,
    argument_rules: LINEAR_GRAPHQL_ARGUMENT_RULES,
}];

#[derive(Default)]
struct LinearGraphqlArgumentsBuilder {
    query: Option<String>,
    variables: Option<Value>,
}

struct LinearGraphqlArguments {
    query: String,
    variables: Value,
}

#[derive(Clone, Copy)]
enum LinearGraphqlArgumentKey {
    Query,
    Variables,
}

const LINEAR_GRAPHQL_ARGUMENT_KEYS: &[LinearGraphqlArgumentKey] = &[
    LinearGraphqlArgumentKey::Query,
    LinearGraphqlArgumentKey::Variables,
];

pub fn tool_specs() -> Vec<Value> {
    TOOL_DEFINITIONS.iter().map(tool_spec).collect()
}

pub async fn execute(tool: &str, arguments: Value, config: &ServiceConfig) -> Value {
    match tool_definition(tool) {
        Some(definition) if definition.name == LINEAR_GRAPHQL_TOOL => {
            execute_linear_graphql_with(arguments, |query, variables| async move {
                linear::graphql_raw(config, &query, variables).await
            })
            .await
        }
        _ => failure_response(json!({
            "error": {
                "message": format!("Unsupported dynamic tool: {tool:?}."),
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
    let LinearGraphqlArguments { query, variables } =
        match normalize_linear_graphql_arguments(arguments) {
            Ok(value) => value,
            Err(reason) => return failure_response(tool_error_payload(reason)),
        };

    match linear_client(query, variables).await {
        Ok(payload) => graphql_response(payload),
        Err(error) => failure_response(tool_error_payload(error)),
    }
}

fn normalize_linear_graphql_arguments(
    arguments: Value,
) -> Result<LinearGraphqlArguments, ToolError> {
    match arguments {
        Value::String(query) => {
            let trimmed = query.trim().to_string();
            if trimmed.is_empty() {
                Err(ToolError::MissingQuery)
            } else {
                Ok(LinearGraphqlArguments {
                    query: trimmed,
                    variables: json!({}),
                })
            }
        }
        Value::Object(arguments) => normalize_linear_graphql_object(arguments),
        _ => Err(ToolError::InvalidArguments),
    }
}

fn normalize_linear_graphql_object(
    arguments: serde_json::Map<String, Value>,
) -> Result<LinearGraphqlArguments, ToolError> {
    let builder = LINEAR_GRAPHQL_ARGUMENT_KEYS
        .iter()
        .try_fold(LinearGraphqlArgumentsBuilder::default(), |builder, key| {
            key.parse(arguments.get(key.name()), builder)
        })?;

    Ok(LinearGraphqlArguments {
        query: builder.query.ok_or(ToolError::MissingQuery)?,
        variables: builder.variables.unwrap_or_else(|| json!({})),
    })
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

fn tool_definition(name: &str) -> Option<&'static ToolDefinition> {
    TOOL_DEFINITIONS
        .iter()
        .find(|definition| definition.name == name)
}

fn tool_spec(definition: &ToolDefinition) -> Value {
    let properties = definition
        .argument_rules
        .iter()
        .map(|rule| (rule.name.to_string(), (rule.schema)()))
        .collect::<serde_json::Map<_, _>>();

    json!({
        "name": definition.name,
        "description": definition.description,
        "inputSchema": {
            "type": "object",
            "additionalProperties": false,
            "required": [definition.required_argument],
            "properties": properties,
        }
    })
}

fn query_argument_schema() -> Value {
    json!({
        "type": "string",
        "description": "GraphQL query or mutation document to execute against Linear."
    })
}

fn variables_argument_schema() -> Value {
    json!({
        "type": ["object", "null"],
        "description": "Optional GraphQL variables object.",
        "additionalProperties": true
    })
}

impl LinearGraphqlArgumentKey {
    fn name(&self) -> &'static str {
        match self {
            Self::Query => LINEAR_GRAPHQL_QUERY_ARG,
            Self::Variables => LINEAR_GRAPHQL_VARIABLES_ARG,
        }
    }

    fn parse(
        &self,
        value: Option<&Value>,
        mut builder: LinearGraphqlArgumentsBuilder,
    ) -> Result<LinearGraphqlArgumentsBuilder, ToolError> {
        match self {
            Self::Query => {
                builder.query = value
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|query| !query.is_empty())
                    .map(ToString::to_string);
                Ok(builder)
            }
            Self::Variables => {
                let variables = value.cloned().unwrap_or_else(|| json!({}));
                if !variables.is_object() && !variables.is_null() {
                    return Err(ToolError::InvalidVariables);
                }
                builder.variables = Some(variables);
                Ok(builder)
            }
        }
    }
}

fn encode_payload(payload: &Value) -> String {
    serde_json::to_string_pretty(payload).unwrap_or_else(|_| payload.to_string())
}

fn supported_tool_names() -> Vec<&'static str> {
    TOOL_DEFINITIONS
        .iter()
        .map(|definition| definition.name)
        .collect()
}

fn tool_error_payload(error: impl Into<ToolError>) -> Value {
    match error.into() {
        ToolError::MissingQuery => error_message_payload(MISSING_QUERY_MESSAGE),
        ToolError::InvalidArguments => error_message_payload(INVALID_ARGUMENTS_MESSAGE),
        ToolError::InvalidVariables => error_message_payload(INVALID_VARIABLES_MESSAGE),
        ToolError::Symphony(SymphonyError::MissingTrackerApiKey) => {
            error_message_payload(TRACKER_API_KEY_HINT)
        }
        ToolError::Symphony(SymphonyError::LinearApiStatus { status }) => json!({
            "error": {
                "message": format!("Linear GraphQL request failed with HTTP {status}."),
                "status": status
            }
        }),
        ToolError::Symphony(SymphonyError::LinearApiRequest { message }) => json!({
            "error": {
                "message": LINEAR_REQUEST_FAILURE_MESSAGE,
                "reason": message
            }
        }),
        ToolError::Symphony(other) => json!({
            "error": {
                "message": TOOL_EXECUTION_FAILURE_MESSAGE,
                "reason": other.to_string()
            }
        }),
    }
}

fn error_message_payload(message: &str) -> Value {
    json!({
        "error": {
            "message": message
        }
    })
}

#[derive(Debug)]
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

    #[test]
    fn tool_definition_table_drives_supported_tool_names_and_specs() {
        let definition = tool_definition("linear_graphql").expect("definition should exist");
        assert_eq!(definition.name, "linear_graphql");
        assert_eq!(supported_tool_names(), vec!["linear_graphql"]);

        let spec = tool_spec(definition);
        assert_eq!(spec["name"], Value::String("linear_graphql".to_string()));
        assert_eq!(
            spec["inputSchema"]["properties"]["query"]["description"],
            Value::String(
                "GraphQL query or mutation document to execute against Linear.".to_string()
            )
        );
    }

    #[test]
    fn normalize_linear_graphql_object_uses_key_rules_to_build_arguments() {
        let normalized = normalize_linear_graphql_arguments(json!({
            "query": " query Viewer { viewer { id } } ",
            "variables": { "id": "c1" }
        }))
        .expect("arguments should normalize");

        assert_eq!(normalized.query, "query Viewer { viewer { id } }");
        assert_eq!(normalized.variables, json!({ "id": "c1" }));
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

    #[tokio::test]
    async fn missing_tracker_api_key_message_uses_tracker_namespace() {
        let response = execute_linear_graphql_with(
            json!({
                "query": "query Viewer { viewer { id } }"
            }),
            |_query, _variables| async { Err(SymphonyError::MissingTrackerApiKey) },
        )
        .await;

        assert_eq!(response["success"], Value::Bool(false));
        let output = response["output"].as_str().unwrap();
        assert!(output.contains("tracker.api_key"));
        assert!(!output.contains("linear.api_key"));
    }
}
