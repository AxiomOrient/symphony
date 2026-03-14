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
        let labels = node
            .pointer("/labels/nodes")
            .and_then(Value::as_array)
            .map(|items| {
                items
                    .iter()
                    .filter_map(|item| item.get("name").and_then(Value::as_str))
                    .map(|name| name.to_lowercase())
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default();

        let blocked_by = node
            .pointer("/inverseRelations/nodes")
            .and_then(Value::as_array)
            .map(|items| {
                items
                    .iter()
                    .filter(|item| item.get("type").and_then(Value::as_str) == Some("blocks"))
                    .map(|item| BlockerRef {
                        id: item
                            .pointer("/issue/id")
                            .and_then(Value::as_str)
                            .map(ToString::to_string),
                        identifier: item
                            .pointer("/issue/identifier")
                            .and_then(Value::as_str)
                            .map(ToString::to_string),
                        state: item
                            .pointer("/issue/state/name")
                            .and_then(Value::as_str)
                            .map(ToString::to_string),
                    })
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default();

        Ok(Issue {
            id: required_str(node, "id")?.to_string(),
            identifier: required_str(node, "identifier")?.to_string(),
            title: required_str(node, "title")?.to_string(),
            description: node
                .get("description")
                .and_then(Value::as_str)
                .map(ToString::to_string),
            priority: node.get("priority").and_then(Value::as_i64),
            state: node
                .pointer("/state/name")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string(),
            branch_name: node
                .pointer("/branchName")
                .and_then(Value::as_str)
                .map(ToString::to_string),
            url: node
                .get("url")
                .and_then(Value::as_str)
                .map(ToString::to_string),
            labels,
            blocked_by,
            created_at: parse_ts(node.get("createdAt")),
            updated_at: parse_ts(node.get("updatedAt")),
        })
    }

    async fn fetch_paginated_candidates(
        &self,
        config: &ServiceConfig,
    ) -> Result<Vec<Issue>, SymphonyError> {
        let mut cursor: Option<String> = None;
        let mut out = Vec::new();

        loop {
            let query = r#"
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
"#;
            let variables = json!({
                "projectSlug": config.tracker.project_slug.clone().ok_or(SymphonyError::MissingTrackerProjectSlug)?,
                "stateNames": config.tracker.active_states,
                "after": cursor,
            });
            let payload = self.post_graphql(config, query, variables).await?;
            let issues = payload
                .pointer("/data/issues/nodes")
                .and_then(Value::as_array)
                .ok_or(SymphonyError::LinearUnknownPayload)?;
            for node in issues {
                out.push(Self::normalize_issue(node)?);
            }
            let page_info = payload
                .pointer("/data/issues/pageInfo")
                .ok_or(SymphonyError::LinearUnknownPayload)?;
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
        let query = r#"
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
"#;
        let payload = self
            .post_graphql(
                config,
                query,
                json!({
                    "projectSlug": config.tracker.project_slug.clone().ok_or(SymphonyError::MissingTrackerProjectSlug)?,
                    "stateNames": states,
                }),
            )
            .await?;
        let nodes = payload
            .pointer("/data/issues/nodes")
            .and_then(Value::as_array)
            .ok_or(SymphonyError::LinearUnknownPayload)?;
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
        let query = r#"
query IssueStatesByIds($ids: [ID!]) {
  issues(filter: { id: { in: $ids } }) {
    nodes { id state { name } }
  }
}
"#;
        let payload = self
            .post_graphql(config, query, json!({ "ids": issue_ids }))
            .await?;
        let nodes = payload
            .pointer("/data/issues/nodes")
            .and_then(Value::as_array)
            .ok_or(SymphonyError::LinearUnknownPayload)?;
        Ok(nodes
            .iter()
            .filter_map(|node| {
                Some((
                    node.get("id")?.as_str()?.to_string(),
                    node.pointer("/state/name")?.as_str()?.to_string(),
                ))
            })
            .collect())
    }
}

fn required_str<'a>(value: &'a Value, key: &str) -> Result<&'a str, SymphonyError> {
    value
        .get(key)
        .and_then(Value::as_str)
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
