use std::{collections::HashMap, sync::Arc, time::Duration};

use chrono::Utc;
use tokio::sync::{watch, Mutex};
use tracing::{error, info, warn};

use crate::{
    app::{
        ports::{AgentRuntime, IssueTracker, LoadedWorkflow, WorkflowSource, WorkspaceStore},
        snapshot::Snapshot,
    },
    domain::{
        config::ServiceConfig,
        error::SymphonyError,
        event::AgentEvent,
        issue::Issue,
        rules::{
            allowed_for_state, available_global_slots, is_active_state, is_blocked,
            is_terminal_state, retry_entry_due, sanitize_workspace_key, sort_candidates,
        },
        state::{LiveSession, OrchestratorState, RunningEntry},
    },
};

const RETRY_NO_AVAILABLE_SLOTS: &str = "no available orchestrator slots";

#[derive(Clone)]
pub struct Orchestrator<W, T, S, A>
where
    W: WorkflowSource,
    T: IssueTracker,
    S: WorkspaceStore,
    A: AgentRuntime,
{
    workflow_source: Arc<W>,
    tracker: Arc<T>,
    workspaces: Arc<S>,
    agent: Arc<A>,
    state: Arc<Mutex<OrchestratorState>>,
    loaded: Arc<Mutex<Option<LoadedWorkflow>>>,
    run_controls: Arc<Mutex<HashMap<String, watch::Sender<bool>>>>,
    stop_requests: Arc<Mutex<HashMap<String, StopRequest>>>,
}

#[derive(Debug, Clone, Copy)]
struct StopRequest {
    cleanup_workspace: bool,
}

impl<W, T, S, A> Orchestrator<W, T, S, A>
where
    W: WorkflowSource + 'static,
    T: IssueTracker + 'static,
    S: WorkspaceStore + 'static,
    A: AgentRuntime + 'static,
{
    pub fn new(workflow_source: W, tracker: T, workspaces: S, agent: A) -> Self {
        Self {
            workflow_source: Arc::new(workflow_source),
            tracker: Arc::new(tracker),
            workspaces: Arc::new(workspaces),
            agent: Arc::new(agent),
            state: Arc::new(Mutex::new(OrchestratorState::new(30_000, 10))),
            loaded: Arc::new(Mutex::new(None)),
            run_controls: Arc::new(Mutex::new(HashMap::new())),
            stop_requests: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    pub async fn bootstrap(&self) -> Result<(), SymphonyError> {
        let loaded = self.workflow_source.load().await?;
        loaded.config.validate_for_dispatch()?;

        {
            let mut locked = self.loaded.lock().await;
            *locked = Some(loaded.clone());
        }

        {
            let mut state = self.state.lock().await;
            state.poll_interval_ms = loaded.config.polling.interval_ms;
            state.max_concurrent_agents = loaded.config.agent.max_concurrent_agents;
        }

        self.cleanup_terminal_workspaces(&loaded.config).await?;
        Ok(())
    }

    pub async fn run_forever(&self) -> Result<(), SymphonyError> {
        self.bootstrap().await?;
        let mut reload_rx = self.workflow_source.subscribe_reload();
        loop {
            self.tick_once().await;
            let interval_ms = { self.state.lock().await.poll_interval_ms };
            match reload_rx.as_mut() {
                Some(rx) => {
                    tokio::select! {
                        _ = tokio::time::sleep(Duration::from_millis(interval_ms)) => {}
                        changed = rx.changed() => {
                            if changed.is_err() {
                                reload_rx = None;
                            }
                        }
                    }
                }
                None => tokio::time::sleep(Duration::from_millis(interval_ms)).await,
            }
        }
    }

    pub async fn snapshot(&self) -> Snapshot {
        let state = self.state.lock().await;
        Snapshot::from_state(&state)
    }

    async fn tick_once(&self) {
        self.reconcile_active_runs().await;
        self.reload_workflow().await;
        self.release_due_retries().await;
        self.dispatch_tick().await;
    }

    async fn reload_workflow(&self) {
        match self.workflow_source.load().await {
            Ok(loaded) => {
                if let Err(error) = loaded.config.validate_for_dispatch() {
                    warn!(error=%error, "workflow reload failed validation; keeping last known good");
                    return;
                }

                {
                    let mut state = self.state.lock().await;
                    state.poll_interval_ms = loaded.config.polling.interval_ms;
                    state.max_concurrent_agents = loaded.config.agent.max_concurrent_agents;
                }
                let mut slot = self.loaded.lock().await;
                *slot = Some(loaded);
            }
            Err(error) => {
                warn!(error=%error, "workflow reload failed; keeping last known good");
            }
        }
    }

    async fn cleanup_terminal_workspaces(
        &self,
        config: &ServiceConfig,
    ) -> Result<(), SymphonyError> {
        match self
            .tracker
            .fetch_issues_by_states(config, &config.tracker.terminal_states)
            .await
        {
            Ok(issues) => {
                for issue in issues {
                    if let Err(error) = self
                        .workspaces
                        .remove_if_exists(config, &issue.identifier)
                        .await
                    {
                        warn!(issue_id=%issue.id, issue_identifier=%issue.identifier, error=%error, "terminal workspace cleanup failed");
                    }
                }
                Ok(())
            }
            Err(error) => {
                warn!(error=%error, "startup terminal cleanup failed");
                Ok(())
            }
        }
    }

    async fn dispatch_tick(&self) {
        let loaded = match self.loaded.lock().await.clone() {
            Some(v) => v,
            None => return,
        };

        let issues = match self.tracker.fetch_candidate_issues(&loaded.config).await {
            Ok(issues) => issues,
            Err(error) => {
                warn!(error=%error, "candidate fetch failed");
                return;
            }
        };

        let sorted = sort_candidates(issues);
        if sorted.is_empty() {
            return;
        }

        let running_by_state: HashMap<String, usize> = {
            let state = self.state.lock().await;
            state
                .running
                .values()
                .fold(HashMap::new(), |mut map, entry| {
                    *map.entry(entry.issue_state.to_lowercase()).or_insert(0) += 1;
                    map
                })
        };

        for issue in sorted {
            if !is_active_state(&loaded.config, &issue.state)
                || is_terminal_state(&loaded.config, &issue.state)
            {
                continue;
            }

            if is_blocked(&issue, &loaded.config) {
                continue;
            }

            let should_dispatch = {
                let state = self.state.lock().await;
                if state.claimed.contains(&issue.id) {
                    false
                } else {
                    let slots = available_global_slots(
                        state.running.len(),
                        loaded.config.agent.max_concurrent_agents,
                    );
                    let in_state = *running_by_state
                        .get(&issue.state.to_lowercase())
                        .unwrap_or(&0usize);
                    slots > 0 && allowed_for_state(&loaded.config, in_state, &issue.state)
                }
            };

            if !should_dispatch {
                continue;
            }

            {
                let mut state = self.state.lock().await;
                state.claimed.insert(issue.id.clone());
            }

            self.spawn_attempt(loaded.clone(), issue, None).await;
        }
    }

    async fn spawn_attempt(&self, loaded: LoadedWorkflow, issue: Issue, attempt: Option<u32>) {
        let state = self.state.clone();
        let tracker = self.tracker.clone();
        let workspaces = self.workspaces.clone();
        let agent = self.agent.clone();
        let run_controls = self.run_controls.clone();
        let stop_requests = self.stop_requests.clone();
        let (cancel_tx, cancel_rx) = watch::channel(false);

        {
            let mut controls = run_controls.lock().await;
            controls.insert(issue.id.clone(), cancel_tx);
        }

        tokio::spawn(async move {
            let issue_id = issue.id.clone();
            let issue_identifier = issue.identifier.clone();
            let prepared = match workspaces.prepare(&loaded.config, &issue).await {
                Ok(p) => p,
                Err(error) => {
                    error!(issue_id=%issue.id, issue_identifier=%issue.identifier, error=%error, "workspace prepare failed");
                    let mut state = state.lock().await;
                    schedule_retry(
                        &mut state,
                        &loaded.config,
                        &issue,
                        attempt.unwrap_or(0) + 1,
                        Some(error.to_string()),
                    );
                    let mut controls = run_controls.lock().await;
                    controls.remove(&issue_id);
                    return;
                }
            };

            if *cancel_rx.borrow() {
                finalize_stop_request(
                    &state,
                    &run_controls,
                    &stop_requests,
                    &workspaces,
                    &loaded.config,
                    &issue_id,
                    &issue_identifier,
                )
                .await;
                return;
            }

            if let Err(error) = workspaces
                .before_run(&loaded.config, &issue, &prepared)
                .await
            {
                error!(issue_id=%issue.id, issue_identifier=%issue.identifier, error=%error, "before_run hook failed");
                let mut state = state.lock().await;
                schedule_retry(
                    &mut state,
                    &loaded.config,
                    &issue,
                    attempt.unwrap_or(0) + 1,
                    Some(error.to_string()),
                );
                let mut controls = run_controls.lock().await;
                controls.remove(&issue_id);
                return;
            }

            {
                let mut state = state.lock().await;
                state.running.insert(
                    issue.id.clone(),
                    RunningEntry {
                        issue_id: issue.id.clone(),
                        issue_identifier: issue.identifier.clone(),
                        issue_state: issue.state.clone(),
                        attempt,
                        workspace_path: prepared.path.display().to_string(),
                        started_at: Utc::now(),
                        session: LiveSession {
                            session_id: format!(
                                "pending-{}",
                                sanitize_workspace_key(&issue.identifier)
                            ),
                            ..LiveSession::default()
                        },
                    },
                );
            }

            let event_state = state.clone();
            let tracked_issue_id = issue.id.clone();
            let continue_tracker = tracker.clone();
            let continue_config = loaded.config.clone();
            let continue_issue_id = issue.id.clone();
            let run_result = agent
                .run_attempt(
                    &loaded.config,
                    &loaded.definition,
                    &issue,
                    attempt,
                    &prepared,
                    cancel_rx,
                    move || {
                        let tracker = continue_tracker.clone();
                        let config = continue_config.clone();
                        let issue_id = continue_issue_id.clone();
                        async move {
                            let states = tracker
                                .fetch_issue_states_by_ids(&config, std::slice::from_ref(&issue_id))
                                .await?;
                            Ok(states
                                .into_iter()
                                .find(|(candidate_id, _)| candidate_id == &issue_id)
                                .map(|(_, state)| {
                                    is_active_state(&config, &state)
                                        && !is_terminal_state(&config, &state)
                                })
                                .unwrap_or(false))
                        }
                    },
                    move |event: AgentEvent| {
                        let event_state = event_state.clone();
                        let issue_id = tracked_issue_id.clone();
                        tokio::spawn(async move {
                            let mut state = event_state.lock().await;
                            apply_event(&mut state, &issue_id, event);
                        });
                    },
                )
                .await;

            if let Err(error) = workspaces
                .after_run(&loaded.config, &issue, &prepared)
                .await
            {
                warn!(issue_id=%issue.id, issue_identifier=%issue.identifier, error=%error, "after_run hook failed");
            }

            let stop_request = {
                let mut pending_stops = stop_requests.lock().await;
                pending_stops.remove(&issue.id)
            };

            {
                let mut controls = run_controls.lock().await;
                controls.remove(&issue.id);
            }

            let cleanup_workspace = {
                let mut state = state.lock().await;
                state.running.remove(&issue.id);
                state.claimed.remove(&issue.id);
                match (run_result, stop_request) {
                    (_, Some(stop_request)) => stop_request.cleanup_workspace,
                    (Ok(_), None) => {
                        state.completed.insert(issue.id.clone());
                        schedule_retry(
                            &mut state,
                            &loaded.config,
                            &issue,
                            1,
                            Some("continuation retry after normal exit".to_string()),
                        );
                        false
                    }
                    (Err(error), None) => {
                        error!(issue_id=%issue.id, issue_identifier=%issue.identifier, error=%error, "attempt failed");
                        schedule_retry(
                            &mut state,
                            &loaded.config,
                            &issue,
                            attempt.unwrap_or(0) + 1,
                            Some(error.to_string()),
                        );
                        false
                    }
                }
            };

            if cleanup_workspace {
                if let Err(error) = workspaces
                    .remove_if_exists(&loaded.config, &issue.identifier)
                    .await
                {
                    warn!(issue_identifier=%issue.identifier, error=%error, "workspace cleanup after stop request failed");
                }
            }
        });
    }

    async fn reconcile_active_runs(&self) {
        let loaded = match self.loaded.lock().await.clone() {
            Some(v) => v,
            None => return,
        };

        let active_ids: Vec<String> = { self.state.lock().await.running.keys().cloned().collect() };

        if active_ids.is_empty() {
            return;
        }

        let states = match self
            .tracker
            .fetch_issue_states_by_ids(&loaded.config, &active_ids)
            .await
        {
            Ok(v) => v,
            Err(error) => {
                warn!(error=%error, "state refresh failed");
                return;
            }
        };

        let by_id: HashMap<String, String> = states.into_iter().collect();
        let running_entries: Vec<(String, String, String)> = {
            let state = self.state.lock().await;
            state
                .running
                .iter()
                .map(|(issue_id, entry)| {
                    (
                        issue_id.clone(),
                        entry.issue_identifier.clone(),
                        entry.session.session_id.clone(),
                    )
                })
                .collect()
        };

        for (issue_id, issue_identifier, session_id) in running_entries {
            match by_id.get(&issue_id) {
                Some(tracker_state)
                    if !is_active_state(&loaded.config, tracker_state)
                        || is_terminal_state(&loaded.config, tracker_state) =>
                {
                    let cleanup_workspace = is_terminal_state(&loaded.config, tracker_state);
                    info!(
                        issue_id=%issue_id,
                        issue_identifier=%issue_identifier,
                        session_id=%session_id,
                        tracker_state=%tracker_state,
                        "run made ineligible during reconciliation; requesting stop"
                    );
                    self.request_stop(&issue_id, cleanup_workspace).await;
                }
                None => {
                    info!(
                        issue_id=%issue_id,
                        issue_identifier=%issue_identifier,
                        session_id=%session_id,
                        "running issue missing from reconciliation state refresh; requesting stop"
                    );
                    self.request_stop(&issue_id, false).await;
                }
                Some(_) => {}
            }
        }
    }

    async fn release_due_retries(&self) {
        let loaded = match self.loaded.lock().await.clone() {
            Some(v) => v,
            None => return,
        };

        let now = Utc::now().timestamp_millis();
        let due_ids: Vec<String> = {
            let state = self.state.lock().await;
            state
                .retry_attempts
                .iter()
                .filter_map(|(issue_id, retry)| {
                    (retry.due_at_epoch_ms <= now).then_some(issue_id.clone())
                })
                .collect()
        };

        if due_ids.is_empty() {
            return;
        }

        let candidates = match self.tracker.fetch_candidate_issues(&loaded.config).await {
            Ok(v) => v,
            Err(error) => {
                warn!(error=%error, "candidate refetch for retries failed");
                return;
            }
        };

        let candidate_map: HashMap<String, Issue> = candidates
            .into_iter()
            .map(|issue| (issue.id.clone(), issue))
            .collect();
        let missing_due_ids: Vec<String> = due_ids
            .iter()
            .filter(|issue_id| !candidate_map.contains_key(issue_id.as_str()))
            .cloned()
            .collect();
        let missing_states = if missing_due_ids.is_empty() {
            HashMap::new()
        } else {
            match self
                .tracker
                .fetch_issue_states_by_ids(&loaded.config, &missing_due_ids)
                .await
            {
                Ok(states) => states.into_iter().collect::<HashMap<_, _>>(),
                Err(error) => {
                    warn!(error=%error, "state refetch for missing due retries failed");
                    HashMap::new()
                }
            }
        };

        for issue_id in due_ids {
            let action = {
                let mut state = self.state.lock().await;
                match state.retry_attempts.remove(&issue_id) {
                    None => None,
                    Some(retry) => {
                        let decision = due_retry_decision(
                            &state,
                            &loaded.config,
                            &candidate_map,
                            &missing_states,
                            &issue_id,
                            &retry,
                        );
                        apply_due_retry_decision(&mut state, &loaded.config, &issue_id, &decision)
                    }
                }
            };
            match action {
                Some(RetryAction::Dispatch(issue, attempt)) => {
                    self.spawn_attempt(loaded.clone(), *issue, Some(attempt))
                        .await;
                }
                Some(RetryAction::CleanupWorkspace(identifier)) => {
                    if let Err(error) = self
                        .workspaces
                        .remove_if_exists(&loaded.config, &identifier)
                        .await
                    {
                        warn!(issue_identifier=%identifier, error=%error, "workspace cleanup after retry release failed");
                    }
                }
                None => {}
            }
        }
    }

    async fn request_stop(&self, issue_id: &str, cleanup_workspace: bool) {
        {
            let mut stops = self.stop_requests.lock().await;
            stops.insert(issue_id.to_string(), StopRequest { cleanup_workspace });
        }

        let controls = self.run_controls.lock().await;
        if let Some(cancel_tx) = controls.get(issue_id) {
            let _ = cancel_tx.send(true);
        }
    }
}

#[allow(dead_code)]
enum RetryAction {
    Dispatch(Box<Issue>, u32),
    CleanupWorkspace(String),
}

#[derive(Debug, Clone)]
enum DueRetryDecision {
    Dispatch {
        issue: Issue,
        attempt: u32,
    },
    Reschedule {
        issue: Issue,
        attempt: u32,
        error: String,
    },
    ReleaseClaim {
        cleanup_identifier: Option<String>,
    },
}

fn apply_event(state: &mut OrchestratorState, issue_id: &str, event: AgentEvent) {
    if let Some(running) = state.running.get_mut(issue_id) {
        if let Some(session_id) = event.session_id.clone() {
            running.session.session_id = session_id;
        }
        running.session.thread_id = event
            .thread_id
            .clone()
            .or(running.session.thread_id.clone());
        running.session.turn_id = event.turn_id.clone().or(running.session.turn_id.clone());
        running.session.last_codex_event = Some(event.event.clone());
        running.session.last_codex_timestamp = Some(event.timestamp);
        running.session.last_codex_message = event.message.clone();
        running.session.codex_app_server_pid = event.codex_app_server_pid;
        if matches!(
            event.event.as_str(),
            "turn/completed" | "turn/completed_sync"
        ) {
            running.session.turn_count += 1;
        }
        if let Some(usage) = event.usage {
            running.session.codex_input_tokens = usage.input_tokens;
            running.session.codex_output_tokens = usage.output_tokens;
            running.session.codex_total_tokens = usage.total_tokens;
            state.codex_totals.input_tokens += usage.input_tokens;
            state.codex_totals.output_tokens += usage.output_tokens;
            state.codex_totals.total_tokens += usage.total_tokens;
        }
        if !event.rate_limits.is_empty() {
            state.codex_rate_limits = event.rate_limits;
        }
    }
}

fn schedule_retry(
    state: &mut OrchestratorState,
    config: &ServiceConfig,
    issue: &Issue,
    attempt: u32,
    error: Option<String>,
) {
    let now = Utc::now().timestamp_millis();
    let entry = retry_entry_due(
        now,
        &issue.id,
        &issue.identifier,
        attempt,
        error,
        config.agent.max_retry_backoff_ms,
    );
    state.retry_attempts.insert(issue.id.clone(), entry);
    state.claimed.insert(issue.id.clone());
}

fn due_retry_decision(
    state: &OrchestratorState,
    config: &ServiceConfig,
    candidate_map: &HashMap<String, Issue>,
    missing_states: &HashMap<String, String>,
    issue_id: &str,
    retry: &crate::domain::state::RetryEntry,
) -> DueRetryDecision {
    match candidate_map.get(issue_id).cloned() {
        Some(issue) => {
            let running_in_state = state
                .running
                .values()
                .filter(|entry| entry.issue_state.eq_ignore_ascii_case(&issue.state))
                .count();
            let slots =
                available_global_slots(state.running.len(), config.agent.max_concurrent_agents);

            if slots > 0 && allowed_for_state(config, running_in_state, &issue.state) {
                DueRetryDecision::Dispatch {
                    issue,
                    attempt: retry.attempt,
                }
            } else {
                DueRetryDecision::Reschedule {
                    issue,
                    attempt: retry.attempt + 1,
                    error: RETRY_NO_AVAILABLE_SLOTS.to_string(),
                }
            }
        }
        None => DueRetryDecision::ReleaseClaim {
            cleanup_identifier: missing_states
                .get(issue_id)
                .filter(|state| is_terminal_state(config, state))
                .map(|_| retry.identifier.clone()),
        },
    }
}

fn apply_due_retry_decision(
    state: &mut OrchestratorState,
    config: &ServiceConfig,
    issue_id: &str,
    decision: &DueRetryDecision,
) -> Option<RetryAction> {
    match decision {
        DueRetryDecision::Dispatch { issue, attempt } => {
            state.claimed.insert(issue.id.clone());
            Some(RetryAction::Dispatch(Box::new(issue.clone()), *attempt))
        }
        DueRetryDecision::Reschedule {
            issue,
            attempt,
            error,
        } => {
            schedule_retry(state, config, issue, *attempt, Some(error.clone()));
            None
        }
        DueRetryDecision::ReleaseClaim { cleanup_identifier } => {
            state.claimed.remove(issue_id);
            cleanup_identifier
                .clone()
                .map(RetryAction::CleanupWorkspace)
        }
    }
}

async fn finalize_stop_request<S>(
    state: &Arc<Mutex<OrchestratorState>>,
    run_controls: &Arc<Mutex<HashMap<String, watch::Sender<bool>>>>,
    stop_requests: &Arc<Mutex<HashMap<String, StopRequest>>>,
    workspaces: &Arc<S>,
    config: &ServiceConfig,
    issue_id: &str,
    issue_identifier: &str,
) where
    S: WorkspaceStore + 'static,
{
    {
        let mut controls = run_controls.lock().await;
        controls.remove(issue_id);
    }

    let stop_request = {
        let mut pending_stops = stop_requests.lock().await;
        pending_stops.remove(issue_id)
    };

    {
        let mut locked_state = state.lock().await;
        locked_state.running.remove(issue_id);
        locked_state.claimed.remove(issue_id);
    }

    if stop_request
        .map(|request| request.cleanup_workspace)
        .unwrap_or(false)
    {
        if let Err(error) = workspaces.remove_if_exists(config, issue_identifier).await {
            warn!(issue_identifier=%issue_identifier, error=%error, "workspace cleanup after pre-run stop failed");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::{
        path::{Path, PathBuf},
        sync::{
            atomic::{AtomicUsize, Ordering},
            Arc,
        },
    };

    use async_trait::async_trait;
    use serde_json::{Map, Value};
    use tokio::time::{sleep, timeout, Duration};

    use crate::{
        app::ports::{AgentRuntime, LoadedWorkflow, PreparedWorkspace, WorkflowSource},
        domain::workflow::WorkflowDefinition,
    };

    #[derive(Clone)]
    struct FakeWorkflowSource {
        responses: Arc<Mutex<Vec<Result<LoadedWorkflow, SymphonyError>>>>,
    }

    #[async_trait]
    impl WorkflowSource for FakeWorkflowSource {
        async fn load(&self) -> Result<LoadedWorkflow, SymphonyError> {
            let mut responses = self.responses.lock().await;
            responses.remove(0)
        }
    }

    #[derive(Clone, Default)]
    struct FakeTracker {
        candidates: Arc<Mutex<Vec<Issue>>>,
        issues_by_states: Arc<Mutex<Vec<Issue>>>,
        states: Arc<Mutex<Vec<(String, String)>>>,
        calls: Arc<Mutex<Vec<String>>>,
    }

    #[async_trait]
    impl IssueTracker for FakeTracker {
        async fn fetch_candidate_issues(
            &self,
            _config: &ServiceConfig,
        ) -> Result<Vec<Issue>, SymphonyError> {
            self.calls
                .lock()
                .await
                .push("fetch_candidate_issues".to_string());
            Ok(self.candidates.lock().await.clone())
        }

        async fn fetch_issues_by_states(
            &self,
            _config: &ServiceConfig,
            _states: &[String],
        ) -> Result<Vec<Issue>, SymphonyError> {
            self.calls
                .lock()
                .await
                .push("fetch_issues_by_states".to_string());
            Ok(self.issues_by_states.lock().await.clone())
        }

        async fn fetch_issue_states_by_ids(
            &self,
            _config: &ServiceConfig,
            issue_ids: &[String],
        ) -> Result<Vec<(String, String)>, SymphonyError> {
            self.calls
                .lock()
                .await
                .push("fetch_issue_states_by_ids".to_string());
            let states = self.states.lock().await.clone();
            Ok(states
                .into_iter()
                .filter(|(issue_id, _)| issue_ids.contains(issue_id))
                .collect())
        }
    }

    #[derive(Clone, Default)]
    struct FakeWorkspaceStore {
        root: Arc<PathBuf>,
        removed: Arc<Mutex<Vec<String>>>,
    }

    #[async_trait]
    impl WorkspaceStore for FakeWorkspaceStore {
        async fn prepare(
            &self,
            _config: &ServiceConfig,
            issue: &Issue,
        ) -> Result<PreparedWorkspace, SymphonyError> {
            let path = self.root.join(&issue.identifier);
            tokio::fs::create_dir_all(&path).await?;
            Ok(PreparedWorkspace {
                path,
                created_now: true,
            })
        }

        async fn before_run(
            &self,
            _config: &ServiceConfig,
            _issue: &Issue,
            _workspace: &PreparedWorkspace,
        ) -> Result<(), SymphonyError> {
            Ok(())
        }

        async fn after_run(
            &self,
            _config: &ServiceConfig,
            _issue: &Issue,
            _workspace: &PreparedWorkspace,
        ) -> Result<(), SymphonyError> {
            Ok(())
        }

        async fn remove_if_exists(
            &self,
            _config: &ServiceConfig,
            issue_identifier: &str,
        ) -> Result<(), SymphonyError> {
            self.removed.lock().await.push(issue_identifier.to_string());
            Ok(())
        }
    }

    #[derive(Clone)]
    struct FakeAgentRuntime {
        succeed: bool,
        wait_for_cancel: bool,
        continue_calls: Arc<AtomicUsize>,
    }

    #[async_trait]
    impl AgentRuntime for FakeAgentRuntime {
        async fn run_attempt<F, C, Fut>(
            &self,
            _config: &ServiceConfig,
            _workflow: &WorkflowDefinition,
            _issue: &Issue,
            _attempt: Option<u32>,
            _workspace: &PreparedWorkspace,
            mut cancel_rx: watch::Receiver<bool>,
            mut should_continue: C,
            mut on_event: F,
        ) -> Result<(), SymphonyError>
        where
            F: FnMut(AgentEvent) + Send,
            C: FnMut() -> Fut + Send,
            Fut: std::future::Future<Output = Result<bool, SymphonyError>> + Send,
        {
            on_event(AgentEvent {
                event: "turn/completed".to_string(),
                timestamp: Utc::now(),
                codex_app_server_pid: Some(42),
                usage: None,
                session_id: Some("thread-turn".to_string()),
                thread_id: Some("thread".to_string()),
                turn_id: Some("turn".to_string()),
                message: Some("completed".to_string()),
                payload: None,
                rate_limits: Vec::new(),
            });

            if self.wait_for_cancel {
                let _ = cancel_rx.changed().await;
                return Err(SymphonyError::TurnCancelled);
            }

            self.continue_calls.fetch_add(1, Ordering::SeqCst);
            let _ = should_continue().await?;
            if self.succeed {
                Ok(())
            } else {
                Err(SymphonyError::Internal {
                    message: "fake agent failure".to_string(),
                })
            }
        }
    }

    fn test_issue(state: &str) -> Issue {
        Issue {
            id: "issue-1".to_string(),
            identifier: "SYM-1".to_string(),
            title: "Test issue".to_string(),
            description: None,
            priority: Some(1),
            state: state.to_string(),
            branch_name: None,
            url: None,
            labels: Vec::new(),
            blocked_by: Vec::new(),
            created_at: None,
            updated_at: None,
        }
    }

    fn test_config(root: &Path) -> ServiceConfig {
        let mut workflow_root = Map::new();
        workflow_root.insert(
            "tracker".to_string(),
            Value::Object(Map::from_iter([
                ("kind".to_string(), Value::from("linear")),
                ("api_key".to_string(), Value::from("token")),
                ("project_slug".to_string(), Value::from("proj")),
                (
                    "active_states".to_string(),
                    Value::Array(vec![Value::from("Todo"), Value::from("In Progress")]),
                ),
                (
                    "terminal_states".to_string(),
                    Value::Array(vec![Value::from("Done"), Value::from("Cancelled")]),
                ),
            ])),
        );
        workflow_root.insert(
            "workspace".to_string(),
            Value::Object(Map::from_iter([(
                "root".to_string(),
                Value::from(root.display().to_string()),
            )])),
        );
        workflow_root.insert(
            "agent".to_string(),
            Value::Object(Map::from_iter([
                ("max_concurrent_agents".to_string(), Value::from(2)),
                ("max_turns".to_string(), Value::from(2)),
                ("max_retry_backoff_ms".to_string(), Value::from(300_000)),
            ])),
        );
        workflow_root.insert(
            "codex".to_string(),
            Value::Object(Map::from_iter([
                ("command".to_string(), Value::from("codex app-server")),
                ("read_timeout_ms".to_string(), Value::from(100)),
                ("turn_timeout_ms".to_string(), Value::from(1_000)),
                ("stall_timeout_ms".to_string(), Value::from(1_000)),
            ])),
        );
        ServiceConfig::from_workflow_config(&workflow_root).unwrap()
    }

    fn test_loaded_workflow(root: &Path) -> LoadedWorkflow {
        LoadedWorkflow {
            path: root.join("WORKFLOW.md"),
            definition: WorkflowDefinition {
                config: Map::new(),
                prompt_template: "hello".to_string(),
            },
            config: test_config(root),
            loaded_at: Utc::now(),
        }
    }

    async fn wait_for<F>(mut check: F)
    where
        F: FnMut() -> bool,
    {
        timeout(Duration::from_secs(2), async move {
            loop {
                if check() {
                    break;
                }
                sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn normal_exit_schedules_continuation_retry_attempt_one() {
        let root = Arc::new(std::env::temp_dir().join(format!(
            "symphony-test-{}",
            Utc::now().timestamp_nanos_opt().unwrap()
        )));
        let loaded = test_loaded_workflow(&root);
        let tracker = FakeTracker::default();
        let workspaces = FakeWorkspaceStore {
            root: root.clone(),
            removed: Arc::new(Mutex::new(Vec::new())),
        };
        let agent = FakeAgentRuntime {
            succeed: true,
            wait_for_cancel: false,
            continue_calls: Arc::new(AtomicUsize::new(0)),
        };
        let orchestrator = Orchestrator::new(
            FakeWorkflowSource {
                responses: Arc::new(Mutex::new(vec![Ok(loaded.clone())])),
            },
            tracker,
            workspaces,
            agent,
        );

        {
            let mut slot = orchestrator.loaded.lock().await;
            *slot = Some(loaded.clone());
        }

        orchestrator
            .spawn_attempt(loaded.clone(), test_issue("Todo"), Some(4))
            .await;

        wait_for(|| {
            orchestrator
                .state
                .try_lock()
                .map(|state| {
                    state
                        .retry_attempts
                        .get("issue-1")
                        .map(|entry| entry.attempt == 1)
                        .unwrap_or(false)
                })
                .unwrap_or(false)
        })
        .await;
    }

    #[tokio::test]
    async fn missing_due_retry_candidate_releases_claim() {
        let root = Arc::new(std::env::temp_dir().join(format!(
            "symphony-test-{}",
            Utc::now().timestamp_nanos_opt().unwrap()
        )));
        let loaded = test_loaded_workflow(&root);
        let tracker = FakeTracker::default();
        let orchestrator = Orchestrator::new(
            FakeWorkflowSource {
                responses: Arc::new(Mutex::new(vec![Ok(loaded.clone())])),
            },
            tracker.clone(),
            FakeWorkspaceStore {
                root: root.clone(),
                removed: Arc::new(Mutex::new(Vec::new())),
            },
            FakeAgentRuntime {
                succeed: true,
                wait_for_cancel: false,
                continue_calls: Arc::new(AtomicUsize::new(0)),
            },
        );

        {
            let mut slot = orchestrator.loaded.lock().await;
            *slot = Some(loaded.clone());
        }
        {
            let mut state = orchestrator.state.lock().await;
            state.claimed.insert("issue-1".to_string());
            state.retry_attempts.insert(
                "issue-1".to_string(),
                retry_entry_due(
                    Utc::now().timestamp_millis() - 5_000,
                    "issue-1",
                    "SYM-1",
                    2,
                    Some("boom".to_string()),
                    loaded.config.agent.max_retry_backoff_ms,
                ),
            );
        }

        orchestrator.release_due_retries().await;

        let state = orchestrator.state.lock().await;
        assert!(!state.claimed.contains("issue-1"));
        assert!(!state.retry_attempts.contains_key("issue-1"));
    }

    #[tokio::test]
    async fn reload_keeps_last_known_good_workflow_on_error() {
        let root = Arc::new(std::env::temp_dir().join(format!(
            "symphony-test-{}",
            Utc::now().timestamp_nanos_opt().unwrap()
        )));
        let loaded = test_loaded_workflow(&root);
        let updated = LoadedWorkflow {
            path: root.join("UPDATED_WORKFLOW.md"),
            ..loaded.clone()
        };
        let source = FakeWorkflowSource {
            responses: Arc::new(Mutex::new(vec![
                Ok(loaded.clone()),
                Err(SymphonyError::WorkflowParseError {
                    message: "bad workflow".to_string(),
                }),
                Ok(updated),
            ])),
        };
        let orchestrator = Orchestrator::new(
            source,
            FakeTracker::default(),
            FakeWorkspaceStore {
                root: root.clone(),
                removed: Arc::new(Mutex::new(Vec::new())),
            },
            FakeAgentRuntime {
                succeed: true,
                wait_for_cancel: false,
                continue_calls: Arc::new(AtomicUsize::new(0)),
            },
        );

        orchestrator.bootstrap().await.unwrap();
        orchestrator.reload_workflow().await;
        let first_loaded_path = orchestrator.loaded.lock().await.clone().unwrap().path;
        assert_eq!(first_loaded_path, loaded.path);

        orchestrator.reload_workflow().await;
        let second_loaded_path = orchestrator.loaded.lock().await.clone().unwrap().path;
        assert_eq!(second_loaded_path, root.join("UPDATED_WORKFLOW.md"));
    }

    #[tokio::test]
    async fn bootstrap_cleans_up_terminal_issue_workspaces() {
        let root = Arc::new(std::env::temp_dir().join(format!(
            "symphony-test-{}",
            Utc::now().timestamp_nanos_opt().unwrap()
        )));
        let loaded = test_loaded_workflow(&root);
        let tracker = FakeTracker::default();
        *tracker.issues_by_states.lock().await = vec![Issue {
            state: "Done".to_string(),
            ..test_issue("Done")
        }];
        let workspaces = FakeWorkspaceStore {
            root: root.clone(),
            removed: Arc::new(Mutex::new(Vec::new())),
        };
        let workspaces_for_assert = workspaces.clone();
        let orchestrator = Orchestrator::new(
            FakeWorkflowSource {
                responses: Arc::new(Mutex::new(vec![Ok(loaded.clone())])),
            },
            tracker,
            workspaces,
            FakeAgentRuntime {
                succeed: true,
                wait_for_cancel: false,
                continue_calls: Arc::new(AtomicUsize::new(0)),
            },
        );

        orchestrator.bootstrap().await.unwrap();

        let removed = workspaces_for_assert.removed.lock().await.clone();
        assert!(removed.contains(&"SYM-1".to_string()));
    }

    #[tokio::test]
    async fn reconciliation_requests_stop_without_dropping_running_entry() {
        let root = Arc::new(std::env::temp_dir().join(format!(
            "symphony-test-{}",
            Utc::now().timestamp_nanos_opt().unwrap()
        )));
        let loaded = test_loaded_workflow(&root);
        let tracker = FakeTracker::default();
        *tracker.states.lock().await = vec![("issue-1".to_string(), "Done".to_string())];

        let orchestrator = Orchestrator::new(
            FakeWorkflowSource {
                responses: Arc::new(Mutex::new(vec![Ok(loaded.clone())])),
            },
            tracker,
            FakeWorkspaceStore {
                root: root.clone(),
                removed: Arc::new(Mutex::new(Vec::new())),
            },
            FakeAgentRuntime {
                succeed: true,
                wait_for_cancel: false,
                continue_calls: Arc::new(AtomicUsize::new(0)),
            },
        );

        {
            let mut slot = orchestrator.loaded.lock().await;
            *slot = Some(loaded.clone());
        }
        {
            let mut state = orchestrator.state.lock().await;
            state.running.insert(
                "issue-1".to_string(),
                RunningEntry {
                    issue_id: "issue-1".to_string(),
                    issue_identifier: "SYM-1".to_string(),
                    issue_state: "Todo".to_string(),
                    attempt: None,
                    workspace_path: root.join("SYM-1").display().to_string(),
                    started_at: Utc::now(),
                    session: LiveSession {
                        session_id: "session-1".to_string(),
                        ..LiveSession::default()
                    },
                },
            );
            state.claimed.insert("issue-1".to_string());
        }

        let (cancel_tx, cancel_rx) = watch::channel(false);
        {
            let mut controls = orchestrator.run_controls.lock().await;
            controls.insert("issue-1".to_string(), cancel_tx);
        }

        orchestrator.reconcile_active_runs().await;

        let state = orchestrator.state.lock().await;
        assert!(state.running.contains_key("issue-1"));
        assert!(state.claimed.contains("issue-1"));
        drop(state);

        assert!(*cancel_rx.borrow());
        assert!(orchestrator
            .stop_requests
            .lock()
            .await
            .get("issue-1")
            .map(|request| request.cleanup_workspace)
            .unwrap_or(false));
    }

    #[tokio::test]
    async fn tick_reconciles_before_dispatching_candidates() {
        let root = Arc::new(std::env::temp_dir().join(format!(
            "symphony-test-{}",
            Utc::now().timestamp_nanos_opt().unwrap()
        )));
        let loaded = test_loaded_workflow(&root);
        let tracker = FakeTracker::default();
        *tracker.candidates.lock().await = vec![test_issue("Todo")];

        let orchestrator = Orchestrator::new(
            FakeWorkflowSource {
                responses: Arc::new(Mutex::new(vec![Ok(loaded.clone()), Ok(loaded.clone())])),
            },
            tracker.clone(),
            FakeWorkspaceStore {
                root: root.clone(),
                removed: Arc::new(Mutex::new(Vec::new())),
            },
            FakeAgentRuntime {
                succeed: true,
                wait_for_cancel: false,
                continue_calls: Arc::new(AtomicUsize::new(0)),
            },
        );

        orchestrator.bootstrap().await.unwrap();
        {
            let mut state = orchestrator.state.lock().await;
            state.running.insert(
                "issue-running".to_string(),
                RunningEntry {
                    issue_id: "issue-running".to_string(),
                    issue_identifier: "SYM-RUN".to_string(),
                    issue_state: "Todo".to_string(),
                    attempt: None,
                    workspace_path: root.join("SYM-RUN").display().to_string(),
                    started_at: Utc::now(),
                    session: LiveSession::default(),
                },
            );
        }
        *tracker.states.lock().await = vec![("issue-running".to_string(), "Todo".to_string())];
        orchestrator.tick_once().await;

        let calls = tracker.calls.lock().await.clone();
        let reconcile_index = calls
            .iter()
            .position(|call| call == "fetch_issue_states_by_ids")
            .unwrap_or(usize::MAX);
        let dispatch_index = calls
            .iter()
            .position(|call| call == "fetch_candidate_issues")
            .unwrap_or(usize::MAX);

        assert!(reconcile_index < dispatch_index, "{calls:?}");
    }

    #[tokio::test]
    async fn in_progress_issue_with_blockers_still_dispatches() {
        let root = Arc::new(std::env::temp_dir().join(format!(
            "symphony-test-{}",
            Utc::now().timestamp_nanos_opt().unwrap()
        )));
        let loaded = test_loaded_workflow(&root);
        let tracker = FakeTracker::default();
        *tracker.candidates.lock().await = vec![Issue {
            blocked_by: vec![crate::domain::issue::BlockerRef {
                id: Some("blocker-1".to_string()),
                identifier: Some("SYM-2".to_string()),
                state: Some("Todo".to_string()),
            }],
            state: "In Progress".to_string(),
            ..test_issue("In Progress")
        }];
        let continue_calls = Arc::new(AtomicUsize::new(0));

        let orchestrator = Orchestrator::new(
            FakeWorkflowSource {
                responses: Arc::new(Mutex::new(vec![Ok(loaded.clone())])),
            },
            tracker,
            FakeWorkspaceStore {
                root: root.clone(),
                removed: Arc::new(Mutex::new(Vec::new())),
            },
            FakeAgentRuntime {
                succeed: true,
                wait_for_cancel: false,
                continue_calls: continue_calls.clone(),
            },
        );

        {
            let mut slot = orchestrator.loaded.lock().await;
            *slot = Some(loaded);
        }

        orchestrator.dispatch_tick().await;

        wait_for(|| continue_calls.load(Ordering::SeqCst) > 0).await;
    }

    #[test]
    fn due_retry_decision_reschedules_when_no_slots_are_available() {
        let root = std::env::temp_dir().join(format!(
            "symphony-test-{}",
            Utc::now().timestamp_nanos_opt().unwrap()
        ));
        let config = test_config(&root);
        let issue = test_issue("Todo");
        let retry = retry_entry_due(
            Utc::now().timestamp_millis(),
            &issue.id,
            &issue.identifier,
            2,
            Some("boom".to_string()),
            config.agent.max_retry_backoff_ms,
        );
        let mut state = OrchestratorState::new(30_000, 1);
        state.running.insert(
            "issue-running".to_string(),
            RunningEntry {
                issue_id: "issue-running".to_string(),
                issue_identifier: "SYM-RUN".to_string(),
                issue_state: "Todo".to_string(),
                attempt: None,
                workspace_path: root.join("SYM-RUN").display().to_string(),
                started_at: Utc::now(),
                session: LiveSession::default(),
            },
        );
        state.running.insert(
            "issue-running-2".to_string(),
            RunningEntry {
                issue_id: "issue-running-2".to_string(),
                issue_identifier: "SYM-RUN-2".to_string(),
                issue_state: "In Progress".to_string(),
                attempt: None,
                workspace_path: root.join("SYM-RUN-2").display().to_string(),
                started_at: Utc::now(),
                session: LiveSession::default(),
            },
        );

        let decision = due_retry_decision(
            &state,
            &config,
            &HashMap::from([(issue.id.clone(), issue.clone())]),
            &HashMap::new(),
            &issue.id,
            &retry,
        );

        match decision {
            DueRetryDecision::Reschedule {
                issue: scheduled_issue,
                attempt,
                error,
            } => {
                assert_eq!(scheduled_issue.id, issue.id);
                assert_eq!(attempt, 3);
                assert_eq!(error, RETRY_NO_AVAILABLE_SLOTS);
            }
            other => panic!("unexpected decision: {other:?}"),
        }
    }

    #[test]
    fn due_retry_decision_requests_cleanup_for_terminal_missing_issue() {
        let root = std::env::temp_dir().join(format!(
            "symphony-test-{}",
            Utc::now().timestamp_nanos_opt().unwrap()
        ));
        let config = test_config(&root);
        let retry = retry_entry_due(
            Utc::now().timestamp_millis(),
            "issue-1",
            "SYM-1",
            2,
            Some("boom".to_string()),
            config.agent.max_retry_backoff_ms,
        );

        let decision = due_retry_decision(
            &OrchestratorState::new(30_000, 1),
            &config,
            &HashMap::new(),
            &HashMap::from([("issue-1".to_string(), "Done".to_string())]),
            "issue-1",
            &retry,
        );

        assert!(matches!(
            decision,
            DueRetryDecision::ReleaseClaim {
                cleanup_identifier: Some(ref identifier)
            } if identifier == "SYM-1"
        ));
    }
}
