use async_trait::async_trait;
use chrono::{DateTime, Utc};
use reqwest::header::{AUTHORIZATION, CONTENT_TYPE};
use serde_json::{json, Value};

use crate::{
    app::ports::IssueTracker,
    domain::{
        config::ServiceConfig,
        error::SymphonyError,
        issue::{BlockerRef, Issue},
    },
};

struct LinearQueryDefinition {
    query: &'static str,
    nodes_pointer: &'static str,
    page_info_pointer: Option<&'static str>,
}

const CANDIDATE_ISSUES_QUERY: LinearQueryDefinition = LinearQueryDefinition {
    query: r#"
query CandidateIssues($projectSlug: String!, $stateNames: [String!], $after: String) {
  issues(
    first: 50
    after: $after
    filter: {
      project: { slugId: { eq: $projectSlug } }
      state: { name: { in: $stateNames } }
    }
  ) {
    pageInfo { hasNextPage endCursor }
    nodes {
      id identifier title description priority url branchName createdAt updatedAt
      state { name }
      labels { nodes { name } }
      inverseRelations {
        nodes {
          type
          issue { id identifier state { name } }
        }
      }
    }
  }
}
"#,
    nodes_pointer: "/data/issues/nodes",
    page_info_pointer: Some("/data/issues/pageInfo"),
};

const ISSUES_BY_STATES_QUERY: LinearQueryDefinition = LinearQueryDefinition {
    query: r#"
query IssuesByStates($projectSlug: String!, $stateNames: [String!]) {
  issues(
    first: 250
    filter: {
      project: { slugId: { eq: $projectSlug } }
      state: { name: { in: $stateNames } }
    }
  ) {
    nodes {
      id identifier title description priority url branchName createdAt updatedAt
      state { name }
      labels { nodes { name } }
      inverseRelations { nodes { type issue { id identifier state { name } } } }
    }
  }
}
"#,
    nodes_pointer: "/data/issues/nodes",
    page_info_pointer: None,
};

const ISSUE_STATES_BY_IDS_QUERY: LinearQueryDefinition = LinearQueryDefinition {
    query: r#"
query IssueStatesByIds($ids: [ID!]) {
  issues(filter: { id: { in: $ids } }) {
    nodes { id state { name } }
  }
}
"#,
    nodes_pointer: "/data/issues/nodes",
    page_info_pointer: None,
};

const ISSUE_LABELS_POINTER: &str = "/labels/nodes";
const ISSUE_RELATIONS_POINTER: &str = "/inverseRelations/nodes";
const ISSUE_STATE_POINTER: &str = "/state/name";
const ISSUE_BRANCH_POINTER: &str = "/branchName";
const ISSUE_ID_FIELD: &str = "id";
const ISSUE_IDENTIFIER_FIELD: &str = "identifier";
const ISSUE_TITLE_FIELD: &str = "title";
const ISSUE_DESCRIPTION_FIELD: &str = "description";
const ISSUE_PRIORITY_FIELD: &str = "priority";
const ISSUE_URL_FIELD: &str = "url";
const PROJECT_SLUG_VARIABLE: &str = "projectSlug";
const STATE_NAMES_VARIABLE: &str = "stateNames";
const AFTER_VARIABLE: &str = "after";
const IDS_VARIABLE: &str = "ids";
const BLOCKER_ISSUE_ID_POINTER: &str = "/issue/id";
const BLOCKER_IDENTIFIER_POINTER: &str = "/issue/identifier";
const BLOCKER_STATE_POINTER: &str = "/issue/state/name";
const BLOCKS_RELATION_TYPE: &str = "blocks";
const CREATED_AT_FIELD: &str = "createdAt";
const UPDATED_AT_FIELD: &str = "updatedAt";

#[derive(Clone, Copy)]
enum IssueField {
    Key(&'static str),
    Pointer(&'static str),
}

struct IssueStateRecord {
    issue_id: String,
    state_name: String,
}

#[derive(Debug, Clone)]
pub struct LinearTracker {
    client: reqwest::Client,
}

impl Default for LinearTracker {
    fn default() -> Self {
        Self::new()
    }
}

impl LinearTracker {
    pub fn new() -> Self {
        Self {
            client: reqwest::Client::builder()
                .timeout(std::time::Duration::from_millis(30_000))
                .build()
                .expect("reqwest client"),
        }
    }

    async fn post_graphql_raw(
        &self,
        config: &ServiceConfig,
        query: &str,
        variables: Value,
    ) -> Result<Value, SymphonyError> {
        let api_key = config
            .tracker
            .api_key
            .clone()
            .filter(|v| !v.is_empty())
            .ok_or(SymphonyError::MissingTrackerApiKey)?;

        let response = self
            .client
            .post(&config.tracker.endpoint)
            .header(AUTHORIZATION, api_key)
            .header(CONTENT_TYPE, "application/json")
            .json(&json!({ "query": query, "variables": variables }))
            .send()
            .await
            .map_err(|error| SymphonyError::LinearApiRequest {
                message: error.to_string(),
            })?;

        if !response.status().is_success() {
            return Err(SymphonyError::LinearApiStatus {
                status: response.status().as_u16(),
            });
        }

        let body: Value =
            response
                .json()
                .await
                .map_err(|error| SymphonyError::LinearApiRequest {
                    message: error.to_string(),
                })?;
        Ok(body)
    }

    async fn post_graphql(
        &self,
        config: &ServiceConfig,
        query: &str,
        variables: Value,
    ) -> Result<Value, SymphonyError> {
        let body = self.post_graphql_raw(config, query, variables).await?;

        if let Some(errors) = body.get("errors") {
            return Err(SymphonyError::LinearGraphqlErrors {
                message: errors.to_string(),
            });
        }

        Ok(body)
    }

    fn normalize_issue(node: &Value) -> Result<Issue, SymphonyError> {
        Ok(Issue {
            id: required_issue_str(node, IssueField::Key(ISSUE_ID_FIELD))?.to_string(),
            identifier: required_issue_str(node, IssueField::Key(ISSUE_IDENTIFIER_FIELD))?
                .to_string(),
            title: required_issue_str(node, IssueField::Key(ISSUE_TITLE_FIELD))?.to_string(),
            description: optional_issue_str(node, IssueField::Key(ISSUE_DESCRIPTION_FIELD))
                .map(ToString::to_string),
            priority: node.get(ISSUE_PRIORITY_FIELD).and_then(Value::as_i64),
            state: optional_issue_str(node, IssueField::Pointer(ISSUE_STATE_POINTER))
                .unwrap_or_default()
                .to_string(),
            branch_name: optional_issue_str(node, IssueField::Pointer(ISSUE_BRANCH_POINTER))
                .map(ToString::to_string),
            url: optional_issue_str(node, IssueField::Key(ISSUE_URL_FIELD))
                .map(ToString::to_string),
            labels: normalize_labels(node),
            blocked_by: normalize_blockers(node),
            created_at: parse_ts(optional_issue_value(
                node,
                IssueField::Key(CREATED_AT_FIELD),
            )),
            updated_at: parse_ts(optional_issue_value(
                node,
                IssueField::Key(UPDATED_AT_FIELD),
            )),
        })
    }

    async fn fetch_paginated_candidates(
        &self,
        config: &ServiceConfig,
    ) -> Result<Vec<Issue>, SymphonyError> {
        let mut cursor: Option<String> = None;
        let mut out = Vec::new();

        loop {
            let payload = self
                .post_graphql(
                    config,
                    CANDIDATE_ISSUES_QUERY.query,
                    project_state_variables(config, json!({ AFTER_VARIABLE: cursor }))?,
                )
                .await?;
            let issues = query_nodes(&payload, &CANDIDATE_ISSUES_QUERY)?;
            for node in issues {
                out.push(Self::normalize_issue(node)?);
            }
            let page_info = query_page_info(&payload, &CANDIDATE_ISSUES_QUERY)?;
            let has_next = page_info
                .get("hasNextPage")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            if !has_next {
                break;
            }
            cursor = page_info
                .get("endCursor")
                .and_then(Value::as_str)
                .map(ToString::to_string);
            if cursor.is_none() {
                return Err(SymphonyError::LinearMissingEndCursor);
            }
        }

        Ok(out)
    }
}

pub async fn graphql_raw(
    config: &ServiceConfig,
    query: &str,
    variables: Value,
) -> Result<Value, SymphonyError> {
    LinearTracker::new()
        .post_graphql_raw(config, query, variables)
        .await
}

#[async_trait]
impl IssueTracker for LinearTracker {
    async fn fetch_candidate_issues(
        &self,
        config: &ServiceConfig,
    ) -> Result<Vec<Issue>, SymphonyError> {
        self.fetch_paginated_candidates(config).await
    }

    async fn fetch_issues_by_states(
        &self,
        config: &ServiceConfig,
        states: &[String],
    ) -> Result<Vec<Issue>, SymphonyError> {
        if states.is_empty() {
            return Ok(Vec::new());
        }
        let payload = self
            .post_graphql(
                config,
                ISSUES_BY_STATES_QUERY.query,
                project_state_variables(config, json!({ STATE_NAMES_VARIABLE: states }))?,
            )
            .await?;
        let nodes = query_nodes(&payload, &ISSUES_BY_STATES_QUERY)?;
        nodes.iter().map(Self::normalize_issue).collect()
    }

    async fn fetch_issue_states_by_ids(
        &self,
        config: &ServiceConfig,
        issue_ids: &[String],
    ) -> Result<Vec<(String, String)>, SymphonyError> {
        if issue_ids.is_empty() {
            return Ok(Vec::new());
        }
        let payload = self
            .post_graphql(
                config,
                ISSUE_STATES_BY_IDS_QUERY.query,
                json!({ IDS_VARIABLE: issue_ids }),
            )
            .await?;
        let nodes = query_nodes(&payload, &ISSUE_STATES_BY_IDS_QUERY)?;
        Ok(nodes
            .iter()
            .filter_map(issue_state_record)
            .map(|record| (record.issue_id, record.state_name))
            .collect())
    }
}

fn optional_issue_value(value: &Value, field: IssueField) -> Option<&Value> {
    match field {
        IssueField::Key(key) => value.get(key),
        IssueField::Pointer(pointer) => value.pointer(pointer),
    }
}

fn required_issue_str(value: &Value, field: IssueField) -> Result<&str, SymphonyError> {
    optional_issue_str(value, field).ok_or(SymphonyError::LinearUnknownPayload)
}

fn optional_issue_str(value: &Value, field: IssueField) -> Option<&str> {
    optional_issue_value(value, field).and_then(Value::as_str)
}

fn issue_state_record(node: &Value) -> Option<IssueStateRecord> {
    Some(IssueStateRecord {
        issue_id: optional_issue_str(node, IssueField::Key(ISSUE_ID_FIELD))?.to_string(),
        state_name: optional_issue_str(node, IssueField::Pointer(ISSUE_STATE_POINTER))?.to_string(),
    })
}

fn normalize_labels(node: &Value) -> Vec<String> {
    node.pointer(ISSUE_LABELS_POINTER)
        .and_then(Value::as_array)
        .map(|items| {
            items
                .iter()
                .filter_map(|item| item.get("name").and_then(Value::as_str))
                .map(|name| name.to_lowercase())
                .collect::<Vec<_>>()
        })
        .unwrap_or_default()
}

fn normalize_blockers(node: &Value) -> Vec<BlockerRef> {
    node.pointer(ISSUE_RELATIONS_POINTER)
        .and_then(Value::as_array)
        .map(|items| {
            items
                .iter()
                .filter(|item| {
                    item.get("type").and_then(Value::as_str) == Some(BLOCKS_RELATION_TYPE)
                })
                .map(normalize_blocker)
                .collect::<Vec<_>>()
        })
        .unwrap_or_default()
}

fn normalize_blocker(item: &Value) -> BlockerRef {
    BlockerRef {
        id: optional_issue_str(item, IssueField::Pointer(BLOCKER_ISSUE_ID_POINTER))
            .map(ToString::to_string),
        identifier: optional_issue_str(item, IssueField::Pointer(BLOCKER_IDENTIFIER_POINTER))
            .map(ToString::to_string),
        state: optional_issue_str(item, IssueField::Pointer(BLOCKER_STATE_POINTER))
            .map(ToString::to_string),
    }
}

fn project_state_variables(config: &ServiceConfig, extra: Value) -> Result<Value, SymphonyError> {
    let mut variables = match extra {
        Value::Object(map) => map,
        _ => serde_json::Map::new(),
    };
    variables.insert(
        PROJECT_SLUG_VARIABLE.to_string(),
        Value::String(
            config
                .tracker
                .project_slug
                .clone()
                .ok_or(SymphonyError::MissingTrackerProjectSlug)?,
        ),
    );
    if !variables.contains_key(STATE_NAMES_VARIABLE) {
        variables.insert(
            STATE_NAMES_VARIABLE.to_string(),
            json!(config.tracker.active_states),
        );
    }
    Ok(Value::Object(variables))
}

fn query_nodes<'a>(
    payload: &'a Value,
    definition: &LinearQueryDefinition,
) -> Result<&'a Vec<Value>, SymphonyError> {
    payload
        .pointer(definition.nodes_pointer)
        .and_then(Value::as_array)
        .ok_or(SymphonyError::LinearUnknownPayload)
}

fn query_page_info<'a>(
    payload: &'a Value,
    definition: &LinearQueryDefinition,
) -> Result<&'a Value, SymphonyError> {
    let pointer = definition
        .page_info_pointer
        .ok_or(SymphonyError::LinearUnknownPayload)?;
    payload
        .pointer(pointer)
        .ok_or(SymphonyError::LinearUnknownPayload)
}

fn parse_ts(value: Option<&Value>) -> Option<DateTime<Utc>> {
    value
        .and_then(Value::as_str)
        .and_then(|text| DateTime::parse_from_rfc3339(text).ok())
        .map(|dt| dt.with_timezone(&Utc))
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::{
        io::{Read, Write},
        net::TcpListener,
        sync::{Arc, Mutex},
        thread,
    };

    #[derive(Clone, Debug)]
    struct RecordedRequest {
        authorization: Option<String>,
        body: Value,
    }

    #[derive(Clone)]
    struct MockResponse {
        status: u16,
        body: String,
    }

    fn test_config(endpoint: String) -> ServiceConfig {
        ServiceConfig {
            tracker: crate::domain::config::TrackerConfig {
                kind: "linear".to_string(),
                endpoint,
                api_key: Some("token".to_string()),
                project_slug: Some("proj".to_string()),
                active_states: vec!["Todo".to_string(), "In Progress".to_string()],
                terminal_states: vec!["Done".to_string()],
            },
            polling: crate::domain::config::PollingConfig {
                interval_ms: 30_000,
            },
            workspace: crate::domain::config::WorkspaceConfig {
                root: std::env::temp_dir()
                    .join("symphony-linear-tests")
                    .display()
                    .to_string(),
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
                turn_timeout_ms: 5_000,
                read_timeout_ms: 5_000,
                stall_timeout_ms: 5_000,
            },
        }
    }

    fn start_mock_server(
        responses: Vec<MockResponse>,
    ) -> (
        String,
        Arc<Mutex<Vec<RecordedRequest>>>,
        thread::JoinHandle<()>,
    ) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let recorded = Arc::new(Mutex::new(Vec::new()));
        let recorded_clone = recorded.clone();

        let handle = thread::spawn(move || {
            for response in responses {
                let (mut stream, _) = listener.accept().unwrap();
                let mut buffer = Vec::new();
                let mut temp = [0u8; 4096];
                let mut content_length = 0usize;
                let mut header_end = None;

                loop {
                    let bytes = stream.read(&mut temp).unwrap();
                    if bytes == 0 {
                        break;
                    }
                    buffer.extend_from_slice(&temp[..bytes]);
                    if header_end.is_none() {
                        if let Some(index) = find_header_end(&buffer) {
                            header_end = Some(index);
                            let headers = String::from_utf8_lossy(&buffer[..index]);
                            content_length = headers
                                .lines()
                                .find_map(|line| {
                                    let lower = line.to_ascii_lowercase();
                                    lower
                                        .strip_prefix("content-length:")
                                        .and_then(|v| v.trim().parse::<usize>().ok())
                                })
                                .unwrap_or(0);
                        }
                    }

                    if let Some(index) = header_end {
                        if buffer.len() >= index + content_length {
                            break;
                        }
                    }
                }

                let header_end = header_end.unwrap();
                let headers = String::from_utf8_lossy(&buffer[..header_end]);
                let body_bytes = &buffer[header_end..header_end + content_length];
                let body: Value = serde_json::from_slice(body_bytes).unwrap();
                let authorization = headers.lines().find_map(|line| {
                    let lower = line.to_ascii_lowercase();
                    lower.strip_prefix("authorization:").map(|_| {
                        line.split_once(':')
                            .map(|(_, v)| v.trim().to_string())
                            .unwrap()
                    })
                });
                recorded_clone.lock().unwrap().push(RecordedRequest {
                    authorization,
                    body,
                });

                let status_text = match response.status {
                    200 => "OK",
                    500 => "Internal Server Error",
                    _ => "OK",
                };
                let reply = format!(
                    "HTTP/1.1 {} {}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    response.status,
                    status_text,
                    response.body.len(),
                    response.body
                );
                stream.write_all(reply.as_bytes()).unwrap();
                stream.flush().unwrap();
            }
        });

        (format!("http://{}", addr), recorded, handle)
    }

    fn find_header_end(buffer: &[u8]) -> Option<usize> {
        buffer
            .windows(4)
            .position(|window| window == b"\r\n\r\n")
            .map(|index| index + 4)
    }

    fn candidate_node(id: &str, identifier: &str, created_at: &str, relation_type: &str) -> Value {
        json!({
            "id": id,
            "identifier": identifier,
            "title": format!("Title {identifier}"),
            "description": "desc",
            "priority": 2,
            "url": format!("https://example.test/{identifier}"),
            "branchName": format!("feat/{identifier}"),
            "createdAt": created_at,
            "updatedAt": created_at,
            "state": { "name": "Todo" },
            "labels": { "nodes": [{ "name": "Bug" }, { "name": "Backend" }] },
            "inverseRelations": {
                "nodes": [
                    {
                        "type": relation_type,
                        "issue": {
                            "id": "blocker-1",
                            "identifier": "SYM-B",
                            "state": { "name": "In Progress" }
                        }
                    }
                ]
            }
        })
    }

    #[test]
    fn project_state_variables_merges_project_slug_and_default_active_states() {
        let config = test_config("http://127.0.0.1:9".to_string());
        let variables = project_state_variables(&config, json!({ "after": "cursor-1" })).unwrap();

        assert_eq!(variables["projectSlug"], Value::from("proj"));
        assert_eq!(variables["stateNames"], json!(["Todo", "In Progress"]));
        assert_eq!(variables["after"], Value::from("cursor-1"));
    }

    #[test]
    fn query_page_info_uses_definition_pointer() {
        let payload = json!({
            "data": {
                "issues": {
                    "pageInfo": { "hasNextPage": true, "endCursor": "cursor-1" }
                }
            }
        });

        let page_info = query_page_info(&payload, &CANDIDATE_ISSUES_QUERY).unwrap();
        assert_eq!(page_info["hasNextPage"], Value::Bool(true));
        assert_eq!(page_info["endCursor"], Value::from("cursor-1"));
    }

    #[test]
    fn normalize_labels_and_blockers_follow_pointer_rules() {
        let node = candidate_node("1", "SYM-1", "2026-03-15T09:00:00Z", "blocks");

        assert_eq!(normalize_labels(&node), vec!["bug", "backend"]);
        assert_eq!(
            normalize_blockers(&node),
            vec![BlockerRef {
                id: Some("blocker-1".to_string()),
                identifier: Some("SYM-B".to_string()),
                state: Some("In Progress".to_string()),
            }]
        );
    }

    #[test]
    fn issue_field_helpers_distinguish_required_and_optional_values() {
        let node = candidate_node("1", "SYM-1", "2026-03-15T09:00:00Z", "blocks");

        assert_eq!(
            required_issue_str(&node, IssueField::Key("identifier")).unwrap(),
            "SYM-1"
        );
        assert_eq!(
            optional_issue_str(&node, IssueField::Pointer(ISSUE_BRANCH_POINTER)),
            Some("feat/SYM-1")
        );
        assert!(matches!(
            required_issue_str(&json!({}), IssueField::Key("identifier")),
            Err(SymphonyError::LinearUnknownPayload)
        ));
    }

    #[test]
    fn issue_state_record_projects_id_and_state_name() {
        let node = json!({
            "id": "issue-1",
            "state": { "name": "Todo" }
        });

        let record = issue_state_record(&node).expect("record should project");
        assert_eq!(record.issue_id, "issue-1");
        assert_eq!(record.state_name, "Todo");
        assert!(issue_state_record(&json!({ "id": "issue-1" })).is_none());
    }

    #[test]
    fn normalize_issue_uses_declared_issue_field_constants() {
        let node = candidate_node("1", "SYM-1", "2026-03-15T09:00:00Z", "blocks");
        let issue = LinearTracker::normalize_issue(&node).expect("issue should normalize");

        assert_eq!(issue.id, "1");
        assert_eq!(issue.identifier, "SYM-1");
        assert_eq!(issue.title, "Title SYM-1");
        assert_eq!(issue.url.as_deref(), Some("https://example.test/SYM-1"));
    }

    #[tokio::test]
    async fn fetch_candidate_issues_paginates_and_normalizes_labels_and_blockers() {
        let responses = vec![
            MockResponse {
                status: 200,
                body: json!({
                    "data": {
                        "issues": {
                            "pageInfo": { "hasNextPage": true, "endCursor": "cursor-1" },
                            "nodes": [candidate_node("1", "SYM-1", "2026-03-15T09:00:00Z", "blocks")]
                        }
                    }
                })
                .to_string(),
            },
            MockResponse {
                status: 200,
                body: json!({
                    "data": {
                        "issues": {
                            "pageInfo": { "hasNextPage": false, "endCursor": null },
                            "nodes": [candidate_node("2", "SYM-2", "2026-03-15T10:00:00Z", "relates_to")]
                        }
                    }
                })
                .to_string(),
            },
        ];
        let (endpoint, recorded, handle) = start_mock_server(responses);
        let tracker = LinearTracker::new();
        let issues = tracker
            .fetch_candidate_issues(&test_config(endpoint))
            .await
            .unwrap();

        handle.join().unwrap();

        assert_eq!(issues.len(), 2);
        assert_eq!(issues[0].identifier, "SYM-1");
        assert_eq!(issues[0].labels, vec!["bug", "backend"]);
        assert_eq!(issues[0].blocked_by.len(), 1);
        assert!(issues[1].blocked_by.is_empty());

        let requests = recorded.lock().unwrap();
        assert_eq!(requests.len(), 2);
        assert_eq!(requests[0].authorization.as_deref(), Some("token"));
        assert_eq!(requests[0].body["variables"]["after"], Value::Null);
        assert_eq!(
            requests[1].body["variables"]["after"],
            Value::from("cursor-1")
        );
    }

    #[tokio::test]
    async fn fetch_issues_by_states_skips_http_when_states_empty() {
        let tracker = LinearTracker::new();
        let issues = tracker
            .fetch_issues_by_states(&test_config("http://127.0.0.1:9".to_string()), &[])
            .await
            .unwrap();

        assert!(issues.is_empty());
    }

    #[tokio::test]
    async fn fetch_issue_states_by_ids_maps_graphql_errors() {
        let (endpoint, _recorded, handle) = start_mock_server(vec![MockResponse {
            status: 200,
            body: json!({ "errors": [{ "message": "boom" }] }).to_string(),
        }]);
        let tracker = LinearTracker::new();
        let error = tracker
            .fetch_issue_states_by_ids(&test_config(endpoint), &["issue-1".to_string()])
            .await
            .unwrap_err();

        handle.join().unwrap();

        assert!(matches!(error, SymphonyError::LinearGraphqlErrors { .. }));
    }

    #[tokio::test]
    async fn graphql_raw_maps_non_success_status() {
        let (endpoint, _recorded, handle) = start_mock_server(vec![MockResponse {
            status: 500,
            body: json!({ "error": "server" }).to_string(),
        }]);
        let error = graphql_raw(
            &test_config(endpoint),
            "query Viewer { viewer { id } }",
            Value::Null,
        )
        .await
        .unwrap_err();

        handle.join().unwrap();

        assert!(matches!(
            error,
            SymphonyError::LinearApiStatus { status: 500 }
        ));
    }
}
