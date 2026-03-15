use std::{sync::LazyLock, time::Instant};

use crate::domain::{config::ServiceConfig, issue::Issue, state::RetryEntry};

static MONOTONIC_EPOCH: LazyLock<Instant> = LazyLock::new(Instant::now);

pub fn normalize_state(state: &str) -> String {
    state.trim().to_lowercase()
}

pub fn sanitize_workspace_key(identifier: &str) -> String {
    identifier
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-') {
                c
            } else {
                '_'
            }
        })
        .collect()
}

pub fn is_active_state(config: &ServiceConfig, state: &str) -> bool {
    let needle = normalize_state(state);
    config
        .tracker
        .active_states
        .iter()
        .any(|candidate| normalize_state(candidate) == needle)
}

pub fn is_terminal_state(config: &ServiceConfig, state: &str) -> bool {
    let needle = normalize_state(state);
    config
        .tracker
        .terminal_states
        .iter()
        .any(|candidate| normalize_state(candidate) == needle)
}

pub fn is_blocked(issue: &Issue, config: &ServiceConfig) -> bool {
    if normalize_state(&issue.state) != "todo" {
        return false;
    }

    issue.blocked_by.iter().any(|blocker| {
        blocker
            .state
            .as_ref()
            .map(|state| !is_terminal_state(config, state))
            .unwrap_or(true)
    })
}

pub fn sort_candidates(mut issues: Vec<Issue>) -> Vec<Issue> {
    issues.sort_by(|a, b| {
        let pa = a.priority.unwrap_or(i64::MAX);
        let pb = b.priority.unwrap_or(i64::MAX);
        pa.cmp(&pb)
            .then_with(|| a.created_at.cmp(&b.created_at))
            .then_with(|| a.identifier.cmp(&b.identifier))
    });
    issues
}

pub fn available_global_slots(running_count: usize, max_concurrent_agents: usize) -> usize {
    max_concurrent_agents.saturating_sub(running_count)
}

pub fn allowed_for_state(config: &ServiceConfig, running_in_state: usize, state: &str) -> bool {
    match config
        .agent
        .max_concurrent_agents_by_state
        .get(&normalize_state(state))
        .copied()
    {
        Some(limit) => running_in_state < limit,
        None => true,
    }
}

pub fn retry_backoff_ms(attempt: u32, cap_ms: u64) -> u64 {
    let shift = attempt.saturating_sub(1).min(20);
    let base = 1_000u64.saturating_mul(1u64 << shift);
    base.min(cap_ms)
}

pub fn monotonic_now_ms() -> u64 {
    MONOTONIC_EPOCH.elapsed().as_millis() as u64
}

pub fn retry_entry_due(
    now_ms: u64,
    issue_id: &str,
    identifier: &str,
    attempt: u32,
    error: Option<String>,
    cap_ms: u64,
) -> RetryEntry {
    RetryEntry {
        issue_id: issue_id.to_string(),
        identifier: identifier.to_string(),
        attempt,
        due_at_ms: now_ms.saturating_add(retry_backoff_ms(attempt, cap_ms)),
        error,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn workspace_sanitization_is_spec_compatible() {
        assert_eq!(sanitize_workspace_key("ABC-123"), "ABC-123");
        assert_eq!(sanitize_workspace_key("ABC/123"), "ABC_123");
        assert_eq!(sanitize_workspace_key("한글"), "__");
    }

    #[test]
    fn retry_backoff_caps() {
        assert_eq!(retry_backoff_ms(1, 300_000), 1_000);
        assert_eq!(retry_backoff_ms(2, 300_000), 2_000);
        assert_eq!(retry_backoff_ms(100, 300_000), 300_000);
    }

    #[test]
    fn retry_entry_due_uses_monotonic_milliseconds() {
        let now_ms = monotonic_now_ms();
        let entry = retry_entry_due(now_ms, "issue-1", "SYM-1", 2, None, 300_000);
        assert_eq!(entry.due_at_ms, now_ms + 2_000);
    }

    #[test]
    fn candidates_sort_by_priority_then_oldest_creation_time() {
        let newer = Issue {
            id: "2".to_string(),
            identifier: "SYM-2".to_string(),
            title: "newer".to_string(),
            description: None,
            priority: Some(1),
            state: "Todo".to_string(),
            branch_name: None,
            url: None,
            labels: Vec::new(),
            blocked_by: Vec::new(),
            created_at: Some(
                chrono::DateTime::parse_from_rfc3339("2026-03-15T10:00:00Z")
                    .unwrap()
                    .with_timezone(&chrono::Utc),
            ),
            updated_at: None,
        };
        let older = Issue {
            id: "1".to_string(),
            identifier: "SYM-1".to_string(),
            title: "older".to_string(),
            description: None,
            priority: Some(1),
            state: "Todo".to_string(),
            branch_name: None,
            url: None,
            labels: Vec::new(),
            blocked_by: Vec::new(),
            created_at: Some(
                chrono::DateTime::parse_from_rfc3339("2026-03-15T09:00:00Z")
                    .unwrap()
                    .with_timezone(&chrono::Utc),
            ),
            updated_at: Some(
                chrono::DateTime::parse_from_rfc3339("2026-03-15T11:00:00Z")
                    .unwrap()
                    .with_timezone(&chrono::Utc),
            ),
        };

        let sorted = sort_candidates(vec![newer, older]);
        assert_eq!(sorted[0].identifier, "SYM-1");
        assert_eq!(sorted[1].identifier, "SYM-2");
    }

    #[test]
    fn blocker_rule_only_applies_to_todo_issues() {
        let config = ServiceConfig::from_workflow_config(&serde_json::Map::new()).unwrap();
        let in_progress = Issue {
            id: "1".to_string(),
            identifier: "SYM-1".to_string(),
            title: "in progress".to_string(),
            description: None,
            priority: Some(1),
            state: "In Progress".to_string(),
            branch_name: None,
            url: None,
            labels: Vec::new(),
            blocked_by: vec![crate::domain::issue::BlockerRef {
                id: Some("2".to_string()),
                identifier: Some("SYM-2".to_string()),
                state: Some("Todo".to_string()),
            }],
            created_at: None,
            updated_at: None,
        };
        let todo = Issue {
            state: "Todo".to_string(),
            ..in_progress.clone()
        };

        assert!(!is_blocked(&in_progress, &config));
        assert!(is_blocked(&todo, &config));
    }
}
