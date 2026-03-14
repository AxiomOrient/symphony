use std::{
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, Mutex,
    },
};

use async_trait::async_trait;
use chrono::Utc;
use liquid::{model::Value as LiquidValue, Object as LiquidObject, ParserBuilder};
use notify::{recommended_watcher, RecommendedWatcher, RecursiveMode, Watcher};
use serde_json::{Map, Value};
use tokio::sync::watch;

use crate::{
    app::ports::{LoadedWorkflow, WorkflowSource},
    domain::{config::ServiceConfig, error::SymphonyError, workflow::WorkflowDefinition},
};

#[derive(Debug, Clone)]
pub struct FsWorkflowSource {
    path: PathBuf,
    reload_state: Arc<ReloadState>,
}

#[derive(Debug)]
struct ReloadState {
    version: AtomicU64,
    tx: watch::Sender<u64>,
    watcher: Mutex<Option<RecommendedWatcher>>,
}

impl FsWorkflowSource {
    pub fn new(explicit_path: Option<PathBuf>) -> Result<Self, SymphonyError> {
        let path = match explicit_path {
            Some(path) => path,
            None => std::env::current_dir()?.join("WORKFLOW.md"),
        };
        let (tx, _rx) = watch::channel(0u64);
        let reload_state = Arc::new(ReloadState {
            version: AtomicU64::new(0),
            tx,
            watcher: Mutex::new(None),
        });
        let this = Self { path, reload_state };
        this.start_watcher()?;
        Ok(this)
    }

    pub fn workflow_path(&self) -> &Path {
        &self.path
    }

    fn start_watcher(&self) -> Result<(), SymphonyError> {
        let reload_state = self.reload_state.clone();

        let mut watcher = recommended_watcher(move |result: notify::Result<notify::Event>| {
            if result.is_err() {
                return;
            }

            let next = reload_state.version.fetch_add(1, Ordering::SeqCst) + 1;
            let _ = reload_state.tx.send(next);
        })
        .map_err(|error| SymphonyError::Io {
            message: error.to_string(),
        })?;

        watcher
            .watch(&self.path, RecursiveMode::NonRecursive)
            .map_err(|error| SymphonyError::Io {
                message: error.to_string(),
            })?;

        let mut slot = self
            .reload_state
            .watcher
            .lock()
            .map_err(|error| SymphonyError::Io {
                message: error.to_string(),
            })?;
        *slot = Some(watcher);
        Ok(())
    }

    pub fn parse(raw: &str) -> Result<WorkflowDefinition, SymphonyError> {
        let (front_matter, body) = split_front_matter(raw)?;
        let config = match front_matter {
            Some(text) => {
                let yaml_value: serde_yaml::Value =
                    serde_yaml::from_str(&text).map_err(|error| {
                        SymphonyError::WorkflowParseError {
                            message: error.to_string(),
                        }
                    })?;
                yaml_to_json_map(yaml_value)?
            }
            None => Map::new(),
        };

        Ok(WorkflowDefinition {
            config,
            prompt_template: body.trim().to_string(),
        })
    }

    pub fn strict_render(
        workflow: &WorkflowDefinition,
        issue: &crate::domain::issue::Issue,
        attempt: Option<u32>,
    ) -> Result<String, SymphonyError> {
        let parser = ParserBuilder::with_stdlib().build().map_err(|error| {
            SymphonyError::TemplateParseError {
                message: error.to_string(),
            }
        })?;
        let template = parser.parse(&workflow.prompt_template).map_err(|error| {
            SymphonyError::TemplateParseError {
                message: error.to_string(),
            }
        })?;

        let issue_obj = build_issue_liquid_object(issue);

        let globals: LiquidObject = [
            ("issue".into(), LiquidValue::Object(issue_obj)),
            (
                "attempt".into(),
                attempt.map_or(LiquidValue::Nil, |v| LiquidValue::scalar(v as i64)),
            ),
        ]
        .into_iter()
        .collect();

        template
            .render(&globals)
            .map_err(|error| SymphonyError::TemplateRenderError {
                message: error.to_string(),
            })
    }
}

#[async_trait]
impl WorkflowSource for FsWorkflowSource {
    async fn load(&self) -> Result<LoadedWorkflow, SymphonyError> {
        let raw = tokio::fs::read_to_string(&self.path).await.map_err(|_| {
            SymphonyError::MissingWorkflowFile {
                path: self.path.display().to_string(),
            }
        })?;
        let definition = Self::parse(&raw)?;
        let config = ServiceConfig::from_workflow_config(&definition.config)?;
        Ok(LoadedWorkflow {
            path: self.path.clone(),
            definition,
            config,
            loaded_at: Utc::now(),
        })
    }

    fn subscribe_reload(&self) -> Option<watch::Receiver<u64>> {
        Some(self.reload_state.tx.subscribe())
    }
}

fn opt_value(v: Option<LiquidValue>) -> LiquidValue {
    v.unwrap_or(LiquidValue::Nil)
}

fn scalar_text(value: &str) -> LiquidValue {
    LiquidValue::scalar(value.to_string())
}

fn optional_text(value: Option<&str>) -> LiquidValue {
    opt_value(value.map(scalar_text))
}

fn defaulted_text(value: Option<&str>) -> LiquidValue {
    scalar_text(value.unwrap_or_default())
}

fn optional_timestamp(value: Option<chrono::DateTime<chrono::Utc>>) -> LiquidValue {
    opt_value(value.map(|dt| LiquidValue::scalar(dt.to_rfc3339())))
}

fn liquid_entry(key: &'static str, value: LiquidValue) -> (liquid::model::KString, LiquidValue) {
    (key.into(), value)
}

fn blocker_to_liquid_value(blocker: &crate::domain::issue::BlockerRef) -> LiquidValue {
    LiquidValue::Object(
        [
            liquid_entry("id", optional_text(blocker.id.as_deref())),
            liquid_entry("identifier", optional_text(blocker.identifier.as_deref())),
            liquid_entry("state", optional_text(blocker.state.as_deref())),
        ]
        .into_iter()
        .collect(),
    )
}

fn build_issue_liquid_object(issue: &crate::domain::issue::Issue) -> LiquidObject {
    let blocked_by: Vec<LiquidValue> = issue
        .blocked_by
        .iter()
        .map(blocker_to_liquid_value)
        .collect();

    [
        liquid_entry("id", scalar_text(&issue.id)),
        liquid_entry("identifier", scalar_text(&issue.identifier)),
        liquid_entry("title", scalar_text(&issue.title)),
        liquid_entry("description", defaulted_text(issue.description.as_deref())),
        liquid_entry(
            "priority",
            opt_value(issue.priority.map(LiquidValue::scalar)),
        ),
        liquid_entry("state", scalar_text(&issue.state)),
        liquid_entry("branch_name", optional_text(issue.branch_name.as_deref())),
        liquid_entry("url", defaulted_text(issue.url.as_deref())),
        liquid_entry(
            "labels",
            LiquidValue::Array(
                issue
                    .labels
                    .iter()
                    .map(|label| scalar_text(label))
                    .collect(),
            ),
        ),
        liquid_entry("blocked_by", LiquidValue::Array(blocked_by)),
        liquid_entry("created_at", optional_timestamp(issue.created_at)),
        liquid_entry("updated_at", optional_timestamp(issue.updated_at)),
    ]
    .into_iter()
    .collect()
}

fn split_front_matter(raw: &str) -> Result<(Option<String>, String), SymphonyError> {
    if !raw.starts_with("---") {
        return Ok((None, raw.to_string()));
    }

    let mut lines = raw.lines();
    let first = lines.next().unwrap_or_default();
    if first.trim() != "---" {
        return Ok((None, raw.to_string()));
    }

    let rest: Vec<&str> = lines.collect();
    match rest.iter().position(|line| line.trim() == "---") {
        None => Err(SymphonyError::WorkflowParseError {
            message: "front matter opening marker found without closing marker".to_string(),
        }),
        Some(pos) => Ok((Some(rest[..pos].join("\n")), rest[pos + 1..].join("\n"))),
    }
}

fn yaml_to_json_map(value: serde_yaml::Value) -> Result<Map<String, Value>, SymphonyError> {
    let json = serde_json::to_value(value).map_err(|error| SymphonyError::WorkflowParseError {
        message: error.to_string(),
    })?;
    match json {
        Value::Object(map) => Ok(map),
        _ => Err(SymphonyError::WorkflowFrontMatterNotAMap),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_front_matter_and_body() {
        let raw = "---\ntracker:\n  kind: linear\n---\nhello";
        let workflow = FsWorkflowSource::parse(raw).unwrap();
        assert_eq!(workflow.prompt_template, "hello");
        assert_eq!(
            workflow
                .config
                .get("tracker")
                .and_then(|v| v.get("kind"))
                .and_then(|v| v.as_str()),
            Some("linear")
        );
    }

    #[test]
    fn whole_file_is_body_without_front_matter() {
        let raw = "hello";
        let workflow = FsWorkflowSource::parse(raw).unwrap();
        assert_eq!(workflow.prompt_template, "hello");
        assert!(workflow.config.is_empty());
    }

    #[test]
    fn strict_render_exposes_all_issue_fields_required_by_spec() {
        let workflow = WorkflowDefinition {
            config: Map::new(),
            prompt_template: "{{ issue.priority }}|{{ issue.branch_name }}|{{ issue.labels[0] }}|{{ issue.blocked_by[0].identifier }}|{{ issue.created_at }}|{{ issue.updated_at }}".to_string(),
        };
        let issue = crate::domain::issue::Issue {
            id: "issue-1".to_string(),
            identifier: "SYM-1".to_string(),
            title: "Title".to_string(),
            description: Some("desc".to_string()),
            priority: Some(1),
            state: "Todo".to_string(),
            branch_name: Some("feat/sym-1".to_string()),
            url: Some("https://example.test/issues/1".to_string()),
            labels: vec!["backend".to_string()],
            blocked_by: vec![crate::domain::issue::BlockerRef {
                id: Some("issue-2".to_string()),
                identifier: Some("SYM-2".to_string()),
                state: Some("In Progress".to_string()),
            }],
            created_at: Some(
                chrono::DateTime::parse_from_rfc3339("2026-03-15T09:00:00Z")
                    .unwrap()
                    .with_timezone(&chrono::Utc),
            ),
            updated_at: Some(
                chrono::DateTime::parse_from_rfc3339("2026-03-15T10:00:00Z")
                    .unwrap()
                    .with_timezone(&chrono::Utc),
            ),
        };

        let rendered = FsWorkflowSource::strict_render(&workflow, &issue, None).unwrap();
        assert_eq!(
            rendered,
            "1|feat/sym-1|backend|SYM-2|2026-03-15T09:00:00+00:00|2026-03-15T10:00:00+00:00"
        );
    }

    #[test]
    fn strict_render_fails_on_unknown_variables() {
        let workflow = WorkflowDefinition {
            config: Map::new(),
            prompt_template: "{{ issue.missing_field }}".to_string(),
        };
        let issue = crate::domain::issue::Issue {
            id: "issue-1".to_string(),
            identifier: "SYM-1".to_string(),
            title: "Title".to_string(),
            description: None,
            priority: None,
            state: "Todo".to_string(),
            branch_name: None,
            url: None,
            labels: Vec::new(),
            blocked_by: Vec::new(),
            created_at: None,
            updated_at: None,
        };

        let error = FsWorkflowSource::strict_render(&workflow, &issue, None).unwrap_err();
        assert!(matches!(error, SymphonyError::TemplateRenderError { .. }));
    }

    #[test]
    fn strict_render_fails_on_unknown_filters() {
        let workflow = WorkflowDefinition {
            config: Map::new(),
            prompt_template: "{{ issue.identifier | does_not_exist }}".to_string(),
        };
        let issue = crate::domain::issue::Issue {
            id: "issue-1".to_string(),
            identifier: "SYM-1".to_string(),
            title: "Title".to_string(),
            description: None,
            priority: None,
            state: "Todo".to_string(),
            branch_name: None,
            url: None,
            labels: Vec::new(),
            blocked_by: Vec::new(),
            created_at: None,
            updated_at: None,
        };

        let error = FsWorkflowSource::strict_render(&workflow, &issue, None).unwrap_err();
        assert!(matches!(error, SymphonyError::TemplateParseError { .. }));
    }

    #[tokio::test]
    async fn workflow_watcher_emits_reload_signal_when_file_changes() {
        let root = std::env::temp_dir().join(format!(
            "symphony-workflow-test-{}",
            chrono::Utc::now().timestamp_nanos_opt().unwrap()
        ));
        tokio::fs::create_dir_all(&root).await.unwrap();
        let workflow_path = root.join("WORKFLOW.md");
        tokio::fs::write(&workflow_path, "---\n---\nhello")
            .await
            .unwrap();

        let source = FsWorkflowSource::new(Some(workflow_path.clone())).unwrap();
        let mut reload_rx = source.subscribe_reload().unwrap();
        let _ = reload_rx.borrow_and_update();

        tokio::fs::write(&workflow_path, "---\n---\nhello again")
            .await
            .unwrap();

        tokio::time::timeout(std::time::Duration::from_secs(5), reload_rx.changed())
            .await
            .unwrap()
            .unwrap();
        assert!(*reload_rx.borrow() > 0);
    }
}
