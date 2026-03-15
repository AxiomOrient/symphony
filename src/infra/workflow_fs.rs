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

#[derive(Clone, Copy)]
enum IssueFieldKind {
    Scalar,
    IndexedScalar,
    IndexedObject(&'static [&'static str]),
}

#[derive(Clone, Copy)]
struct LiquidBlock<'a> {
    content: &'a str,
}

#[derive(Clone, Copy)]
struct TemplateReference<'a> {
    value: &'a str,
}

const ISSUE_FIELD_RULES: &[(&str, IssueFieldKind)] = &[
    ("id", IssueFieldKind::Scalar),
    ("identifier", IssueFieldKind::Scalar),
    ("title", IssueFieldKind::Scalar),
    ("description", IssueFieldKind::Scalar),
    ("priority", IssueFieldKind::Scalar),
    ("state", IssueFieldKind::Scalar),
    ("branch_name", IssueFieldKind::Scalar),
    ("url", IssueFieldKind::Scalar),
    ("labels", IssueFieldKind::IndexedScalar),
    (
        "blocked_by",
        IssueFieldKind::IndexedObject(&["id", "identifier", "state"]),
    ),
    ("created_at", IssueFieldKind::Scalar),
    ("updated_at", IssueFieldKind::Scalar),
];
const LIQUID_DELIMITERS: &[(&str, &str)] = &[("{{", "}}"), ("{%", "%}")];
const REFERENCE_TRIM_CHARS: &[char] = &[',', ':', ';', '(', ')'];
const ROOT_REFERENCES: &[&str] = &["issue", "attempt"];
const REFERENCE_START_EXTRA_CHARS: &[char] = &['_'];
const REFERENCE_BODY_EXTRA_CHARS: &[char] = &['_', '.', '[', ']'];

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
        let target_path = self.path.clone();
        let target_name = target_path.file_name().map(|name| name.to_os_string());
        let watch_root = target_path
            .parent()
            .filter(|path| !path.as_os_str().is_empty())
            .map(Path::to_path_buf)
            .unwrap_or_else(|| PathBuf::from("."));

        let mut watcher = recommended_watcher(move |result: notify::Result<notify::Event>| {
            let Ok(event) = result else {
                return;
            };
            let matches_target = event.paths.iter().any(|path| {
                path == &target_path
                    || target_name
                        .as_ref()
                        .is_some_and(|name| path.file_name() == Some(name.as_os_str()))
            });
            if !matches_target {
                return;
            }

            let next = reload_state.version.fetch_add(1, Ordering::SeqCst) + 1;
            let _ = reload_state.tx.send(next);
        })
        .map_err(|error| SymphonyError::Io {
            message: error.to_string(),
        })?;

        watcher
            .watch(&watch_root, RecursiveMode::NonRecursive)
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
        validate_template_variables(&workflow.prompt_template)?;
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

fn validate_template_variables(template: &str) -> Result<(), SymphonyError> {
    for block in liquid_blocks(template) {
        for reference in variable_references(block.content) {
            validate_variable_reference(reference.value)?;
        }
    }
    Ok(())
}

fn liquid_blocks(template: &str) -> Vec<LiquidBlock<'_>> {
    let mut blocks = Vec::new();
    let mut remaining = template;

    while let Some(start) = remaining.find('{') {
        let candidate = &remaining[start..];
        let Some((open, close)) = liquid_delimiter(candidate) else {
            remaining = &candidate[1..];
            continue;
        };

        let after_open = &candidate[open.len()..];
        if let Some(end) = after_open.find(close) {
            blocks.push(LiquidBlock {
                content: after_open[..end].trim(),
            });
            remaining = &after_open[end + close.len()..];
        } else {
            break;
        }
    }

    blocks
}

fn variable_references(block: &str) -> Vec<TemplateReference<'_>> {
    let mut references = Vec::new();
    let mut chars = block.char_indices().peekable();

    while let Some((start, ch)) = chars.next() {
        if !is_reference_start(ch) {
            continue;
        }

        let mut end = start + ch.len_utf8();
        while let Some(&(idx, next)) = chars.peek() {
            if is_reference_char(next) {
                end = idx + next.len_utf8();
                chars.next();
            } else {
                break;
            }
        }

        let candidate = normalized_reference(&block[start..end]);
        if is_supported_reference(candidate) {
            references.push(TemplateReference { value: candidate });
        }
    }

    references
}

fn liquid_delimiter(candidate: &str) -> Option<(&'static str, &'static str)> {
    LIQUID_DELIMITERS
        .iter()
        .find_map(|(open, close)| candidate.starts_with(open).then_some((*open, *close)))
}

fn normalized_reference(candidate: &str) -> &str {
    candidate.trim_matches(|ch| REFERENCE_TRIM_CHARS.contains(&ch))
}

fn is_supported_reference(candidate: &str) -> bool {
    ROOT_REFERENCES.contains(&candidate) || candidate.starts_with("issue.")
}

fn is_reference_start(ch: char) -> bool {
    ch.is_ascii_alphabetic() || REFERENCE_START_EXTRA_CHARS.contains(&ch)
}

fn is_reference_char(ch: char) -> bool {
    ch.is_ascii_alphanumeric() || REFERENCE_BODY_EXTRA_CHARS.contains(&ch)
}

fn validate_variable_reference(reference: &str) -> Result<(), SymphonyError> {
    if reference == "attempt" || reference == "issue" {
        return Ok(());
    }

    let Some(path) = reference.strip_prefix("issue.") else {
        return Err(SymphonyError::TemplateRenderError {
            message: format!("unknown template variable: {reference}"),
        });
    };

    let field = path
        .split(['.', '['])
        .next()
        .filter(|segment| !segment.is_empty())
        .ok_or_else(|| SymphonyError::TemplateRenderError {
            message: format!("unknown template variable: {reference}"),
        })?;

    issue_field_rule(field)
        .filter(|rule| path_matches_rule(path, *rule))
        .map(|_| ())
        .ok_or_else(|| SymphonyError::TemplateRenderError {
            message: format!("unknown template variable: {reference}"),
        })
}

fn issue_field_rule(field: &str) -> Option<IssueFieldKind> {
    ISSUE_FIELD_RULES
        .iter()
        .find_map(|(name, kind)| (*name == field).then_some(*kind))
}

fn path_matches_rule(path: &str, rule: IssueFieldKind) -> bool {
    match rule {
        IssueFieldKind::Scalar => !path.contains('.') && !path.contains('['),
        IssueFieldKind::IndexedScalar => path == "labels" || path.starts_with("labels["),
        IssueFieldKind::IndexedObject(fields) => {
            path == "blocked_by"
                || path
                    .strip_prefix("blocked_by[")
                    .and_then(|rest| rest.split_once(']').map(|(_, tail)| tail))
                    .is_some_and(|tail| {
                        tail.is_empty()
                            || tail
                                .strip_prefix('.')
                                .is_some_and(|field| fields.contains(&field))
                    })
        }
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
    fn strict_render_fails_on_unknown_variables_before_render() {
        let error = validate_template_variables("{{ issue.missing_field }}").unwrap_err();
        assert!(matches!(error, SymphonyError::TemplateRenderError { .. }));
    }

    #[test]
    fn strict_render_allows_supported_issue_paths_in_tags() {
        validate_template_variables(
            "{% if issue.blocked_by[0].state %}{{ issue.identifier }}{% endif %}",
        )
        .unwrap();
    }

    #[test]
    fn liquid_delimiter_uses_supported_pairs_table() {
        assert_eq!(
            liquid_delimiter("{{ issue.identifier }}"),
            Some(("{{", "}}"))
        );
        assert_eq!(liquid_delimiter("{% if issue %}"), Some(("{%", "%}")));
        assert_eq!(liquid_delimiter("{ issue }"), None);
    }

    #[test]
    fn liquid_blocks_returns_trimmed_block_values() {
        let blocks = liquid_blocks("a {{ issue.identifier }} b {% if issue %} c");
        assert_eq!(blocks.len(), 2);
        assert_eq!(blocks[0].content, "issue.identifier");
        assert_eq!(blocks[1].content, "if issue");
    }

    #[test]
    fn variable_references_returns_reference_values() {
        let references = variable_references("issue.identifier and attempt and other.value");
        assert_eq!(references.len(), 2);
        assert_eq!(references[0].value, "issue.identifier");
        assert_eq!(references[1].value, "attempt");
    }

    #[test]
    fn normalized_reference_and_supported_reference_share_rules() {
        let normalized = normalized_reference("(issue.blocked_by[0].state,");
        assert_eq!(normalized, "issue.blocked_by[0].state");
        assert!(is_supported_reference(normalized));
        assert!(is_supported_reference("attempt"));
        assert!(!is_supported_reference("other.value"));
    }

    #[test]
    fn reference_character_rules_follow_configured_character_sets() {
        assert!(is_reference_start('_'));
        assert!(is_reference_start('a'));
        assert!(!is_reference_start('1'));
        assert!(is_reference_char(']'));
        assert!(is_reference_char('7'));
        assert!(!is_reference_char('-'));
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
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;

        tokio::fs::write(&workflow_path, "---\n---\nhello again")
            .await
            .unwrap();

        tokio::time::timeout(std::time::Duration::from_secs(5), reload_rx.changed())
            .await
            .unwrap()
            .unwrap();
        assert!(*reload_rx.borrow() > 0);
    }

    #[tokio::test]
    async fn workflow_watcher_emits_reload_signal_for_rename_replace_save() {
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
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;

        let replacement_path = root.join("WORKFLOW.md.tmp");
        tokio::fs::write(&replacement_path, "---\n---\nhello again")
            .await
            .unwrap();
        tokio::fs::rename(&replacement_path, &workflow_path)
            .await
            .unwrap();

        tokio::time::timeout(std::time::Duration::from_secs(5), reload_rx.changed())
            .await
            .unwrap()
            .unwrap();
        assert!(*reload_rx.borrow() > 0);
    }
}
