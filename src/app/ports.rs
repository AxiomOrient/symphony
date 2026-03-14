use std::future::Future;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use tokio::sync::watch;

use crate::domain::{
    config::ServiceConfig, error::SymphonyError, event::AgentEvent, issue::Issue,
    workflow::WorkflowDefinition,
};

#[derive(Debug, Clone)]
pub struct LoadedWorkflow {
    pub path: std::path::PathBuf,
    pub definition: WorkflowDefinition,
    pub config: ServiceConfig,
    pub loaded_at: DateTime<Utc>,
}

#[derive(Debug, Clone)]
pub struct PreparedWorkspace {
    pub path: std::path::PathBuf,
    pub created_now: bool,
}

#[async_trait]
pub trait WorkflowSource: Send + Sync {
    async fn load(&self) -> Result<LoadedWorkflow, SymphonyError>;

    fn subscribe_reload(&self) -> Option<watch::Receiver<u64>> {
        None
    }
}

#[async_trait]
pub trait IssueTracker: Send + Sync {
    async fn fetch_candidate_issues(
        &self,
        config: &ServiceConfig,
    ) -> Result<Vec<Issue>, SymphonyError>;
    async fn fetch_issues_by_states(
        &self,
        config: &ServiceConfig,
        states: &[String],
    ) -> Result<Vec<Issue>, SymphonyError>;
    async fn fetch_issue_states_by_ids(
        &self,
        config: &ServiceConfig,
        issue_ids: &[String],
    ) -> Result<Vec<(String, String)>, SymphonyError>;
}

#[async_trait]
pub trait WorkspaceStore: Send + Sync {
    async fn prepare(
        &self,
        config: &ServiceConfig,
        issue: &Issue,
    ) -> Result<PreparedWorkspace, SymphonyError>;

    async fn before_run(
        &self,
        config: &ServiceConfig,
        issue: &Issue,
        workspace: &PreparedWorkspace,
    ) -> Result<(), SymphonyError>;

    async fn after_run(
        &self,
        config: &ServiceConfig,
        issue: &Issue,
        workspace: &PreparedWorkspace,
    ) -> Result<(), SymphonyError>;

    async fn remove_if_exists(
        &self,
        config: &ServiceConfig,
        issue_identifier: &str,
    ) -> Result<(), SymphonyError>;
}

#[allow(clippy::too_many_arguments)]
#[async_trait]
pub trait AgentRuntime: Send + Sync {
    async fn run_attempt<F, C, Fut>(
        &self,
        config: &ServiceConfig,
        workflow: &WorkflowDefinition,
        issue: &Issue,
        attempt: Option<u32>,
        workspace: &PreparedWorkspace,
        cancel_rx: watch::Receiver<bool>,
        should_continue: C,
        on_event: F,
    ) -> Result<(), SymphonyError>
    where
        F: FnMut(AgentEvent) + Send,
        C: FnMut() -> Fut + Send,
        Fut: Future<Output = Result<bool, SymphonyError>> + Send;
}
