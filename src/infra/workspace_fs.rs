use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;

use async_trait::async_trait;
use tokio::process::Command;

use crate::{
    app::ports::{PreparedWorkspace, WorkspaceStore},
    domain::{
        config::ServiceConfig, error::SymphonyError, issue::Issue, rules::sanitize_workspace_key,
    },
};

const ARTIFACT_TMP: &str = "tmp";
const ARTIFACT_ELIXIR_LS: &str = ".elixir_ls";
const TRANSIENT_ARTIFACTS: &[&str] = &[ARTIFACT_TMP, ARTIFACT_ELIXIR_LS];

#[derive(Clone, Copy)]
enum HookStage {
    AfterCreate,
    BeforeRun,
    AfterRun,
    BeforeRemove,
}

#[derive(Clone, Copy)]
struct HookPolicy {
    name: &'static str,
    ignore_failure: bool,
    requires_existing_workspace: bool,
}

async fn remove_artifact(path: PathBuf) -> Result<(), SymphonyError> {
    match tokio::fs::symlink_metadata(&path).await {
        Ok(metadata) => {
            if metadata.is_dir() {
                tokio::fs::remove_dir_all(&path).await?;
            } else {
                tokio::fs::remove_file(&path).await?;
            }
            Ok(())
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error.into()),
    }
}

#[derive(Debug, Clone, Default)]
pub struct FsWorkspaceStore;

impl FsWorkspaceStore {
    pub fn new() -> Self {
        Self
    }

    fn root_path(config: &ServiceConfig) -> PathBuf {
        let root = &config.workspace.root;
        if let Some(home) = std::env::var_os("HOME") {
            if root == "~" {
                return PathBuf::from(home);
            }
            if root.starts_with("~/") {
                return PathBuf::from(home).join(root.trim_start_matches("~/"));
            }
        }
        PathBuf::from(root)
    }

    fn workspace_path(config: &ServiceConfig, issue_identifier: &str) -> PathBuf {
        Self::root_path(config).join(sanitize_workspace_key(issue_identifier))
    }

    async fn cleanup_transient_artifacts(path: &Path) -> Result<(), SymphonyError> {
        for artifact in TRANSIENT_ARTIFACTS {
            remove_artifact(path.join(artifact)).await?;
        }
        Ok(())
    }

    async fn run_hook(
        script: &str,
        cwd: &Path,
        timeout_ms: u64,
        hook_name: &str,
    ) -> Result<(), SymphonyError> {
        let mut command = Command::new("bash");
        command.arg("-lc").arg(script);
        command.current_dir(cwd);
        command.stdout(Stdio::inherit());
        command.stderr(Stdio::inherit());

        let child = command.spawn().map_err(|error| SymphonyError::HookFailed {
            hook: hook_name.to_string(),
            message: error.to_string(),
        })?;

        let output =
            tokio::time::timeout(Duration::from_millis(timeout_ms), child.wait_with_output())
                .await
                .map_err(|_| SymphonyError::HookFailed {
                    hook: hook_name.to_string(),
                    message: "timeout".to_string(),
                })?
                .map_err(|error| SymphonyError::HookFailed {
                    hook: hook_name.to_string(),
                    message: error.to_string(),
                })?;

        if output.status.success() {
            Ok(())
        } else {
            Err(SymphonyError::HookFailed {
                hook: hook_name.to_string(),
                message: format!("exit status {:?}", output.status.code()),
            })
        }
    }

    fn hook_policy(stage: HookStage) -> HookPolicy {
        match stage {
            HookStage::AfterCreate => HookPolicy {
                name: "after_create",
                ignore_failure: false,
                requires_existing_workspace: false,
            },
            HookStage::BeforeRun => HookPolicy {
                name: "before_run",
                ignore_failure: false,
                requires_existing_workspace: false,
            },
            HookStage::AfterRun => HookPolicy {
                name: "after_run",
                ignore_failure: true,
                requires_existing_workspace: false,
            },
            HookStage::BeforeRemove => HookPolicy {
                name: "before_remove",
                ignore_failure: true,
                requires_existing_workspace: true,
            },
        }
    }

    fn hook_script(config: &ServiceConfig, stage: HookStage) -> Option<&str> {
        match stage {
            HookStage::AfterCreate => config.hooks.after_create.as_deref(),
            HookStage::BeforeRun => config.hooks.before_run.as_deref(),
            HookStage::AfterRun => config.hooks.after_run.as_deref(),
            HookStage::BeforeRemove => config.hooks.before_remove.as_deref(),
        }
    }

    async fn execute_hook_stage(
        config: &ServiceConfig,
        stage: HookStage,
        workspace_path: &Path,
    ) -> Result<(), SymphonyError> {
        let Some(script) = Self::hook_script(config, stage) else {
            return Ok(());
        };
        let policy = Self::hook_policy(stage);
        if policy.requires_existing_workspace
            && !tokio::fs::try_exists(workspace_path).await.unwrap_or(false)
        {
            return Ok(());
        }

        let result =
            Self::run_hook(script, workspace_path, config.hooks.timeout_ms, policy.name).await;
        if policy.ignore_failure {
            Ok(())
        } else {
            result
        }
    }
}

#[async_trait]
impl WorkspaceStore for FsWorkspaceStore {
    async fn prepare(
        &self,
        config: &ServiceConfig,
        issue: &Issue,
    ) -> Result<PreparedWorkspace, SymphonyError> {
        let root = Self::root_path(config);
        tokio::fs::create_dir_all(&root).await?;

        let path = Self::workspace_path(config, &issue.identifier);
        if !path.starts_with(&root) {
            return Err(SymphonyError::UnsafeWorkspacePath {
                path: path.display().to_string(),
            });
        }

        let existed = tokio::fs::try_exists(&path).await.unwrap_or(false);
        if existed {
            let metadata = tokio::fs::metadata(&path).await?;
            if !metadata.is_dir() {
                return Err(SymphonyError::WorkspacePathNotDirectory {
                    path: path.display().to_string(),
                });
            }
        } else {
            tokio::fs::create_dir_all(&path).await?;
            Self::execute_hook_stage(config, HookStage::AfterCreate, &path).await?;
        }

        Self::cleanup_transient_artifacts(&path).await?;

        Ok(PreparedWorkspace {
            path,
            created_now: !existed,
        })
    }

    async fn before_run(
        &self,
        config: &ServiceConfig,
        _issue: &Issue,
        workspace: &PreparedWorkspace,
    ) -> Result<(), SymphonyError> {
        Self::execute_hook_stage(config, HookStage::BeforeRun, &workspace.path).await?;
        Ok(())
    }

    async fn after_run(
        &self,
        config: &ServiceConfig,
        _issue: &Issue,
        workspace: &PreparedWorkspace,
    ) -> Result<(), SymphonyError> {
        Self::execute_hook_stage(config, HookStage::AfterRun, &workspace.path).await?;
        Ok(())
    }

    async fn remove_if_exists(
        &self,
        config: &ServiceConfig,
        issue_identifier: &str,
    ) -> Result<(), SymphonyError> {
        let path = Self::workspace_path(config, issue_identifier);
        Self::execute_hook_stage(config, HookStage::BeforeRemove, &path).await?;

        match tokio::fs::remove_dir_all(&path).await {
            Ok(()) => Ok(()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(e) => Err(e.into()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::sync::atomic::{AtomicUsize, Ordering};

    use serde_json::{Map, Value};

    static TEST_ROOT_SEQ: AtomicUsize = AtomicUsize::new(0);

    fn test_root() -> PathBuf {
        std::env::temp_dir().join(format!(
            "symphony-workspace-test-{}-{}",
            std::process::id(),
            TEST_ROOT_SEQ.fetch_add(1, Ordering::Relaxed)
        ))
    }

    fn test_config(root: &Path) -> ServiceConfig {
        let mut workflow_root = Map::new();
        workflow_root.insert(
            "workspace".to_string(),
            Value::Object(Map::from_iter([(
                "root".to_string(),
                Value::from(root.display().to_string()),
            )])),
        );
        ServiceConfig::from_workflow_config(&workflow_root).unwrap()
    }

    fn test_issue() -> Issue {
        Issue {
            id: "issue-1".to_string(),
            identifier: "SYM-1".to_string(),
            title: "Workspace".to_string(),
            description: None,
            priority: Some(1),
            state: "Todo".to_string(),
            branch_name: None,
            url: None,
            labels: Vec::new(),
            blocked_by: Vec::new(),
            created_at: None,
            updated_at: None,
        }
    }

    #[test]
    fn hook_policy_encodes_failure_and_existence_rules_by_stage() {
        let before_run = FsWorkspaceStore::hook_policy(HookStage::BeforeRun);
        assert_eq!(before_run.name, "before_run");
        assert!(!before_run.ignore_failure);
        assert!(!before_run.requires_existing_workspace);

        let after_run = FsWorkspaceStore::hook_policy(HookStage::AfterRun);
        assert_eq!(after_run.name, "after_run");
        assert!(after_run.ignore_failure);
        assert!(!after_run.requires_existing_workspace);

        let before_remove = FsWorkspaceStore::hook_policy(HookStage::BeforeRemove);
        assert_eq!(before_remove.name, "before_remove");
        assert!(before_remove.ignore_failure);
        assert!(before_remove.requires_existing_workspace);
    }

    #[tokio::test]
    async fn prepare_rejects_existing_non_directory_workspace_path() {
        let root = test_root();
        tokio::fs::create_dir_all(&root).await.unwrap();
        tokio::fs::write(root.join("SYM-1"), "not a dir")
            .await
            .unwrap();

        let store = FsWorkspaceStore::new();
        let error = store
            .prepare(&test_config(&root), &test_issue())
            .await
            .unwrap_err();

        assert!(matches!(
            error,
            SymphonyError::WorkspacePathNotDirectory { .. }
        ));
    }

    #[tokio::test]
    async fn prepare_removes_transient_workspace_artifacts() {
        let root = test_root();
        let workspace = root.join("SYM-1");
        tokio::fs::create_dir_all(workspace.join("tmp"))
            .await
            .unwrap();
        tokio::fs::create_dir_all(workspace.join(".elixir_ls"))
            .await
            .unwrap();
        tokio::fs::write(workspace.join("tmp").join("keep.txt"), "x")
            .await
            .unwrap();

        let store = FsWorkspaceStore::new();
        let prepared = store
            .prepare(&test_config(&root), &test_issue())
            .await
            .unwrap();

        assert!(!prepared.created_now);
        assert!(!tokio::fs::try_exists(workspace.join("tmp")).await.unwrap());
        assert!(!tokio::fs::try_exists(workspace.join(".elixir_ls"))
            .await
            .unwrap());
    }

    #[tokio::test]
    async fn before_run_hook_timeout_aborts_attempt() {
        let root = test_root();
        let mut workflow_root = Map::new();
        workflow_root.insert(
            "workspace".to_string(),
            Value::Object(Map::from_iter([(
                "root".to_string(),
                Value::from(root.display().to_string()),
            )])),
        );
        workflow_root.insert(
            "hooks".to_string(),
            Value::Object(Map::from_iter([
                ("before_run".to_string(), Value::from("sleep 1")),
                ("timeout_ms".to_string(), Value::from(10)),
            ])),
        );
        let config = ServiceConfig::from_workflow_config(&workflow_root).unwrap();
        let store = FsWorkspaceStore::new();
        let prepared = store.prepare(&config, &test_issue()).await.unwrap();

        let error = store
            .before_run(&config, &test_issue(), &prepared)
            .await
            .unwrap_err();

        assert!(matches!(error, SymphonyError::HookFailed { .. }));
    }

    #[tokio::test]
    async fn after_run_hook_failures_are_ignored() {
        let root = test_root();
        let mut workflow_root = Map::new();
        workflow_root.insert(
            "workspace".to_string(),
            Value::Object(Map::from_iter([(
                "root".to_string(),
                Value::from(root.display().to_string()),
            )])),
        );
        workflow_root.insert(
            "hooks".to_string(),
            Value::Object(Map::from_iter([(
                "after_run".to_string(),
                Value::from("exit 7"),
            )])),
        );
        let config = ServiceConfig::from_workflow_config(&workflow_root).unwrap();
        let store = FsWorkspaceStore::new();
        let prepared = store.prepare(&config, &test_issue()).await.unwrap();

        store
            .after_run(&config, &test_issue(), &prepared)
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn before_remove_hook_failures_do_not_block_cleanup() {
        let root = test_root();
        let workspace = root.join("SYM-1");
        tokio::fs::create_dir_all(&workspace).await.unwrap();

        let mut workflow_root = Map::new();
        workflow_root.insert(
            "workspace".to_string(),
            Value::Object(Map::from_iter([(
                "root".to_string(),
                Value::from(root.display().to_string()),
            )])),
        );
        workflow_root.insert(
            "hooks".to_string(),
            Value::Object(Map::from_iter([(
                "before_remove".to_string(),
                Value::from("exit 3"),
            )])),
        );
        let config = ServiceConfig::from_workflow_config(&workflow_root).unwrap();
        let store = FsWorkspaceStore::new();

        store.remove_if_exists(&config, "SYM-1").await.unwrap();

        assert!(!tokio::fs::try_exists(&workspace).await.unwrap());
    }

    #[tokio::test]
    async fn before_remove_skips_hook_when_workspace_is_missing() {
        let root = test_root();
        let mut workflow_root = Map::new();
        workflow_root.insert(
            "workspace".to_string(),
            Value::Object(Map::from_iter([(
                "root".to_string(),
                Value::from(root.display().to_string()),
            )])),
        );
        workflow_root.insert(
            "hooks".to_string(),
            Value::Object(Map::from_iter([(
                "before_remove".to_string(),
                Value::from("exit 1"),
            )])),
        );
        let config = ServiceConfig::from_workflow_config(&workflow_root).unwrap();
        let store = FsWorkspaceStore::new();

        store.remove_if_exists(&config, "SYM-1").await.unwrap();
    }
}
