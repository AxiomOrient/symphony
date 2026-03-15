use std::future::Future;
use std::process::Stdio;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use serde_json::Value;
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    process::Command,
    sync::watch,
};

use crate::{
    app::ports::{AgentRuntime, PreparedWorkspace},
    domain::{
        config::ServiceConfig, error::SymphonyError, event::AgentEvent, issue::Issue,
        workflow::WorkflowDefinition,
    },
    infra::{
        agent::{
            dynamic_tool,
            protocol::{
                approval_decision_response, approval_response, dynamic_tool_call,
                extract_thread_id, extract_turn_id, initialize_request, initialized_notification,
                is_turn_cancelled, is_turn_completed, is_turn_failed, requires_user_input,
                response_id, summarize_protocol_message, thread_start_request,
                tool_result_response, tool_user_input_response, turn_start_request,
            },
        },
        workflow_fs::FsWorkflowSource,
    },
};

#[derive(Debug, Clone, Default)]
pub struct CodexAgentRuntime;

impl CodexAgentRuntime {
    pub fn new() -> Self {
        Self
    }
}

#[async_trait]
impl AgentRuntime for CodexAgentRuntime {
    async fn run_attempt<F, C, Fut>(
        &self,
        config: &ServiceConfig,
        workflow: &WorkflowDefinition,
        issue: &Issue,
        attempt: Option<u32>,
        workspace: &PreparedWorkspace,
        mut cancel_rx: watch::Receiver<bool>,
        mut should_continue: C,
        mut on_event: F,
    ) -> Result<(), SymphonyError>
    where
        F: FnMut(AgentEvent) + Send,
        C: FnMut() -> Fut + Send,
        Fut: Future<Output = Result<bool, SymphonyError>> + Send,
    {
        let cwd = workspace.path.display().to_string();

        let mut child = Command::new("bash");
        child.arg("-lc").arg(&config.codex.command);
        child.current_dir(&workspace.path);
        child.stdin(Stdio::piped());
        child.stdout(Stdio::piped());
        child.stderr(Stdio::inherit());

        let mut child = child.spawn().map_err(|error| {
            if error.kind() == std::io::ErrorKind::NotFound {
                SymphonyError::CodexNotFound
            } else {
                SymphonyError::ResponseError {
                    message: error.to_string(),
                }
            }
        })?;

        let pid = child.id();

        let mut stdin = child.stdin.take().ok_or(SymphonyError::PortExit)?;
        let stdout = child.stdout.take().ok_or(SymphonyError::PortExit)?;
        let mut reader = BufReader::new(stdout).lines();

        send_json(&mut stdin, &initialize_request(1)).await?;
        let _ = read_json_line(&mut reader, config.codex.read_timeout_ms).await?;
        send_json(&mut stdin, &initialized_notification()).await?;

        send_json(
            &mut stdin,
            &thread_start_request(
                2,
                config.codex.approval_policy.clone(),
                config.codex.thread_sandbox.clone(),
                &cwd,
                &dynamic_tool::tool_specs(),
            ),
        )
        .await?;
        let thread_response = wait_for_thread_start_response(
            &mut reader,
            &mut stdin,
            &mut on_event,
            &mut cancel_rx,
            config,
            None,
            None,
            child.id(),
            2,
        )
        .await?;
        let thread_id =
            extract_thread_id(&thread_response).ok_or_else(|| SymphonyError::ResponseError {
                message: "missing thread id".to_string(),
            })?;

        let started = Instant::now();
        let mut last_event = started;
        let max_turns = config.agent.max_turns.max(1);

        for turn_number in 1..=max_turns {
            let prompt = build_turn_prompt(workflow, issue, attempt, turn_number, max_turns)?;
            let turn_request_id = 3 + turn_number;
            send_json(
                &mut stdin,
                &turn_start_request(
                    turn_request_id,
                    &thread_id,
                    &cwd,
                    &format!("{}: {}", issue.identifier, issue.title),
                    &prompt,
                    config.codex.approval_policy.clone(),
                    config.codex.turn_sandbox_policy.clone(),
                ),
            )
            .await?;

            let turn_response = wait_for_turn_start_response(
                &mut reader,
                &mut stdin,
                &mut on_event,
                &mut cancel_rx,
                config,
                &thread_id,
                pid,
                turn_request_id,
            )
            .await?;
            let turn_id =
                extract_turn_id(&turn_response).ok_or_else(|| SymphonyError::ResponseError {
                    message: "missing turn id".to_string(),
                })?;

            on_event(AgentEvent {
                event: if turn_number == 1 {
                    "session_started".to_string()
                } else {
                    "continuation_started".to_string()
                },
                timestamp: chrono::Utc::now(),
                codex_app_server_pid: pid,
                usage: None,
                session_id: Some(format!("{thread_id}-{turn_id}")),
                thread_id: Some(thread_id.clone()),
                turn_id: Some(turn_id.clone()),
                message: Some(format!("turn {turn_number} started")),
                payload: Some(turn_response.clone()),
                rate_limits: Vec::new(),
            });

            loop {
                if *cancel_rx.borrow() {
                    let _ = child.kill().await;
                    return Err(SymphonyError::TurnCancelled);
                }

                if config.codex.turn_timeout_ms > 0
                    && started.elapsed() > Duration::from_millis(config.codex.turn_timeout_ms)
                {
                    let _ = child.kill().await;
                    return Err(SymphonyError::TurnTimeout);
                }

                if config.codex.stall_timeout_ms > 0
                    && last_event.elapsed()
                        > Duration::from_millis(config.codex.stall_timeout_ms as u64)
                {
                    let _ = child.kill().await;
                    return Err(SymphonyError::TurnTimeout);
                }

                let line = tokio::time::timeout(
                    Duration::from_millis(config.codex.read_timeout_ms.max(100)),
                    reader.next_line(),
                )
                .await;

                let maybe_line = match line {
                    Ok(Ok(value)) => value,
                    Ok(Err(error)) => {
                        let _ = child.kill().await;
                        return Err(SymphonyError::ResponseError {
                            message: error.to_string(),
                        });
                    }
                    Err(_) => {
                        if let Some(status) =
                            child
                                .try_wait()
                                .map_err(|error| SymphonyError::ResponseError {
                                    message: error.to_string(),
                                })?
                        {
                            if !status.success() {
                                return Err(SymphonyError::PortExit);
                            }
                        }
                        continue;
                    }
                };

                let Some(line) = maybe_line else {
                    let status =
                        child
                            .wait()
                            .await
                            .map_err(|error| SymphonyError::ResponseError {
                                message: error.to_string(),
                            })?;
                    if status.success() {
                        return Ok(());
                    }
                    return Err(SymphonyError::PortExit);
                };

                last_event = Instant::now();

                let parsed: Value = match serde_json::from_str(&line) {
                    Ok(v) => v,
                    Err(_) => {
                        on_event(AgentEvent {
                            event: "malformed".to_string(),
                            timestamp: chrono::Utc::now(),
                            codex_app_server_pid: pid,
                            usage: None,
                            session_id: Some(format!("{thread_id}-{turn_id}")),
                            thread_id: Some(thread_id.clone()),
                            turn_id: Some(turn_id.clone()),
                            message: Some(line),
                            payload: None,
                            rate_limits: Vec::new(),
                        });
                        continue;
                    }
                };

                let outcome = process_runtime_message(
                    &parsed,
                    &mut stdin,
                    &mut on_event,
                    config,
                    &thread_id,
                    &turn_id,
                    pid,
                )
                .await?;

                match outcome {
                    RuntimeMessageOutcome::Continue => continue,
                    RuntimeMessageOutcome::TurnCompleted => {
                        let should_continue_running = should_continue().await?;
                        if should_continue_running && turn_number < max_turns {
                            break;
                        }
                        let _ = child.kill().await;
                        return Ok(());
                    }
                    RuntimeMessageOutcome::TurnFailed => {
                        let _ = child.kill().await;
                        return Err(SymphonyError::TurnFailed {
                            message: parsed.to_string(),
                        });
                    }
                    RuntimeMessageOutcome::TurnCancelled => {
                        let _ = child.kill().await;
                        return Err(SymphonyError::TurnCancelled);
                    }
                }
            }
        }

        let _ = child.kill().await;
        Ok(())
    }
}

enum RuntimeMessageOutcome {
    Continue,
    TurnCompleted,
    TurnFailed,
    TurnCancelled,
}

enum RuntimeMessageDecision {
    Respond(Value),
    DynamicToolCall {
        tool_name: String,
        request_id: Value,
        arguments: Value,
    },
    OperatorInputRequired,
    Outcome(RuntimeMessageOutcome),
}

#[derive(Clone, Copy)]
enum AutomaticResponseKind {
    Approval(bool),
    ApprovalDecision(&'static str),
    ToolUserInput(&'static str),
}

const APPROVAL_ACCEPT_FOR_SESSION: &str = "acceptForSession";
const APPROVAL_APPROVED_FOR_SESSION: &str = "approved_for_session";
const NON_INTERACTIVE_USER_INPUT_RESPONSE: &str =
    "This is a non-interactive session. Operator input is unavailable.";
const AUTOMATIC_RESPONSE_RULES: &[(&str, AutomaticResponseKind)] = &[
    (
        "item/approval/request",
        AutomaticResponseKind::Approval(true),
    ),
    (
        "item/commandExecution/requestApproval",
        AutomaticResponseKind::ApprovalDecision(APPROVAL_ACCEPT_FOR_SESSION),
    ),
    (
        "item/fileChange/requestApproval",
        AutomaticResponseKind::ApprovalDecision(APPROVAL_ACCEPT_FOR_SESSION),
    ),
    (
        "execCommandApproval",
        AutomaticResponseKind::ApprovalDecision(APPROVAL_APPROVED_FOR_SESSION),
    ),
    (
        "applyPatchApproval",
        AutomaticResponseKind::ApprovalDecision(APPROVAL_APPROVED_FOR_SESSION),
    ),
    (
        "item/tool/requestUserInput",
        AutomaticResponseKind::ToolUserInput(NON_INTERACTIVE_USER_INPUT_RESPONSE),
    ),
];

fn build_turn_prompt(
    workflow: &WorkflowDefinition,
    issue: &Issue,
    attempt: Option<u32>,
    turn_number: u64,
    max_turns: u64,
) -> Result<String, SymphonyError> {
    if turn_number == 1 {
        FsWorkflowSource::strict_render(workflow, issue, attempt)
    } else {
        Ok(format!(
            "Continuation guidance:\n\n- The previous Codex turn completed normally, but the Linear issue is still in an active state.\n- This is continuation turn #{turn_number} of {max_turns} for the current agent run.\n- Resume from the current workspace and thread state instead of restarting from scratch.\n- The original task instructions and prior turn context are already present in this thread, so do not restate them before acting.\n- Focus on the remaining ticket work and do not end the turn while the issue stays active unless you are truly blocked."
        ))
    }
}

#[allow(clippy::too_many_arguments)]
async fn wait_for_thread_start_response<F>(
    reader: &mut tokio::io::Lines<BufReader<tokio::process::ChildStdout>>,
    stdin: &mut tokio::process::ChildStdin,
    on_event: &mut F,
    cancel_rx: &mut watch::Receiver<bool>,
    config: &ServiceConfig,
    thread_id: Option<&str>,
    turn_id: Option<&str>,
    pid: Option<u32>,
    request_id: u64,
) -> Result<Value, SymphonyError>
where
    F: FnMut(AgentEvent) + Send,
{
    wait_for_response(
        reader,
        stdin,
        on_event,
        cancel_rx,
        config,
        |value| response_id(value) == Some(request_id) && extract_thread_id(value).is_some(),
        thread_id,
        turn_id,
        pid,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn wait_for_turn_start_response<F>(
    reader: &mut tokio::io::Lines<BufReader<tokio::process::ChildStdout>>,
    stdin: &mut tokio::process::ChildStdin,
    on_event: &mut F,
    cancel_rx: &mut watch::Receiver<bool>,
    config: &ServiceConfig,
    thread_id: &str,
    pid: Option<u32>,
    request_id: u64,
) -> Result<Value, SymphonyError>
where
    F: FnMut(AgentEvent) + Send,
{
    wait_for_response(
        reader,
        stdin,
        on_event,
        cancel_rx,
        config,
        |value| response_id(value) == Some(request_id) && extract_turn_id(value).is_some(),
        Some(thread_id),
        None,
        pid,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn wait_for_response<F, M>(
    reader: &mut tokio::io::Lines<BufReader<tokio::process::ChildStdout>>,
    stdin: &mut tokio::process::ChildStdin,
    on_event: &mut F,
    cancel_rx: &mut watch::Receiver<bool>,
    config: &ServiceConfig,
    matcher: M,
    thread_id: Option<&str>,
    turn_id: Option<&str>,
    pid: Option<u32>,
) -> Result<Value, SymphonyError>
where
    F: FnMut(AgentEvent) + Send,
    M: Fn(&Value) -> bool,
{
    loop {
        if *cancel_rx.borrow() {
            return Err(SymphonyError::TurnCancelled);
        }

        let parsed = read_json_line(reader, config.codex.read_timeout_ms).await?;
        if matcher(&parsed) {
            return Ok(parsed);
        }

        process_runtime_message(
            &parsed,
            stdin,
            on_event,
            config,
            thread_id.unwrap_or_default(),
            turn_id.unwrap_or_default(),
            pid,
        )
        .await?;

        if is_turn_failed(&parsed) {
            return Err(SymphonyError::TurnFailed {
                message: parsed.to_string(),
            });
        }

        if is_turn_cancelled(&parsed) {
            return Err(SymphonyError::TurnCancelled);
        }

        if is_turn_completed(&parsed) {
            return Err(SymphonyError::ResponseError {
                message: "unexpected turn completion while waiting for start response".to_string(),
            });
        }
    }
}

async fn process_runtime_message<F>(
    parsed: &Value,
    stdin: &mut tokio::process::ChildStdin,
    on_event: &mut F,
    config: &ServiceConfig,
    thread_id: &str,
    turn_id: &str,
    pid: Option<u32>,
) -> Result<RuntimeMessageOutcome, SymphonyError>
where
    F: FnMut(AgentEvent) + Send,
{
    on_event(build_runtime_event(parsed, thread_id, turn_id, pid));

    match classify_runtime_message(parsed) {
        RuntimeMessageDecision::Respond(response) => {
            send_json(stdin, &response).await?;
            Ok(RuntimeMessageOutcome::Continue)
        }
        RuntimeMessageDecision::DynamicToolCall {
            tool_name,
            request_id,
            arguments,
        } => {
            let result = dynamic_tool::execute(&tool_name, arguments, config).await;
            let response = tool_result_response(request_id, result);
            send_json(stdin, &response).await?;
            Ok(RuntimeMessageOutcome::Continue)
        }
        RuntimeMessageDecision::OperatorInputRequired => Err(SymphonyError::TurnInputRequired),
        RuntimeMessageDecision::Outcome(outcome) => Ok(outcome),
    }
}

fn build_runtime_event(
    parsed: &Value,
    thread_id: &str,
    turn_id: &str,
    pid: Option<u32>,
) -> AgentEvent {
    let mut event = summarize_protocol_message(parsed);
    event.codex_app_server_pid = pid;
    if event.session_id.is_none() && !thread_id.is_empty() && !turn_id.is_empty() {
        event.session_id = Some(format!("{thread_id}-{turn_id}"));
    }
    if event.thread_id.is_none() && !thread_id.is_empty() {
        event.thread_id = Some(thread_id.to_string());
    }
    if event.turn_id.is_none() && !turn_id.is_empty() {
        event.turn_id = Some(turn_id.to_string());
    }
    event
}

fn classify_runtime_message(parsed: &Value) -> RuntimeMessageDecision {
    if let Some((tool_name, request_id, arguments)) = dynamic_tool_call(parsed) {
        return RuntimeMessageDecision::DynamicToolCall {
            tool_name,
            request_id,
            arguments,
        };
    }

    let request_id = parsed.get("id").cloned().unwrap_or(Value::Null);
    if let Some(response) =
        automatic_runtime_response(parsed.get("method").and_then(Value::as_str), request_id)
    {
        return RuntimeMessageDecision::Respond(response);
    }

    if requires_user_input(parsed) {
        return RuntimeMessageDecision::OperatorInputRequired;
    }
    if is_turn_completed(parsed) {
        return RuntimeMessageDecision::Outcome(RuntimeMessageOutcome::TurnCompleted);
    }
    if is_turn_failed(parsed) {
        return RuntimeMessageDecision::Outcome(RuntimeMessageOutcome::TurnFailed);
    }
    if is_turn_cancelled(parsed) {
        return RuntimeMessageDecision::Outcome(RuntimeMessageOutcome::TurnCancelled);
    }

    RuntimeMessageDecision::Outcome(RuntimeMessageOutcome::Continue)
}

fn automatic_runtime_response(method: Option<&str>, request_id: Value) -> Option<Value> {
    let response_kind = AUTOMATIC_RESPONSE_RULES
        .iter()
        .find_map(|(name, response_kind)| (*name == method?).then_some(*response_kind))?;

    Some(match response_kind {
        AutomaticResponseKind::Approval(approved) => approval_response(request_id, approved),
        AutomaticResponseKind::ApprovalDecision(decision) => {
            approval_decision_response(request_id, decision)
        }
        AutomaticResponseKind::ToolUserInput(text) => tool_user_input_response(request_id, text),
    })
}

async fn send_json(
    stdin: &mut tokio::process::ChildStdin,
    value: &Value,
) -> Result<(), SymphonyError> {
    let text = serde_json::to_string(value).map_err(|error| SymphonyError::ResponseError {
        message: error.to_string(),
    })?;
    stdin.write_all(text.as_bytes()).await?;
    stdin.write_all(b"\n").await?;
    stdin.flush().await?;
    Ok(())
}

async fn read_json_line(
    reader: &mut tokio::io::Lines<BufReader<tokio::process::ChildStdout>>,
    timeout_ms: u64,
) -> Result<Value, SymphonyError> {
    let line = tokio::time::timeout(Duration::from_millis(timeout_ms), reader.next_line())
        .await
        .map_err(|_| SymphonyError::ResponseTimeout)?
        .map_err(|error| SymphonyError::ResponseError {
            message: error.to_string(),
        })?
        .ok_or(SymphonyError::PortExit)?;

    serde_json::from_str(&line).map_err(|error| SymphonyError::ResponseError {
        message: error.to_string(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::{
        fs,
        os::unix::fs::PermissionsExt,
        path::{Path, PathBuf},
        sync::{Arc, Mutex as StdMutex},
    };

    use chrono::Utc;
    use serde_json::{json, Map};

    fn write_fake_app_server_script(root: &Path) -> PathBuf {
        let script_path = root.join("fake-codex.sh");
        fs::write(
            &script_path,
            r#"#!/bin/bash
set -euo pipefail
turn_count=0
while IFS= read -r line; do
  if [[ "$line" == *'"method":"initialize"'* ]]; then
    echo '{"id":1,"result":{"serverInfo":{"name":"fake"}}}'
  elif [[ "$line" == *'"method":"thread/start"'* ]]; then
    echo '{"id":2,"result":{"thread":{"id":"thread-1"}}}'
  elif [[ "$line" == *'"method":"turn/start"'* ]]; then
    turn_count=$((turn_count + 1))
    response_id=$((3 + turn_count))
    echo "{\"id\":$response_id,\"result\":{\"turn\":{\"id\":\"turn-$turn_count\"}}}"
    echo "{\"method\":\"turn/completed\",\"params\":{\"threadId\":\"thread-1\",\"turnId\":\"turn-$turn_count\"}}"
    if [[ "$turn_count" -ge 2 ]]; then
      exit 0
    fi
  fi
done
"#,
        )
        .unwrap();
        let mut permissions = fs::metadata(&script_path).unwrap().permissions();
        permissions.set_mode(0o755);
        fs::set_permissions(&script_path, permissions).unwrap();
        script_path
    }

    fn write_tool_call_app_server_script(root: &Path) -> PathBuf {
        let script_path = root.join("fake-codex-tool.sh");
        fs::write(
            &script_path,
            r#"#!/bin/bash
set -euo pipefail
while IFS= read -r line; do
  if [[ "$line" == *'"method":"initialize"'* ]]; then
    echo '{"id":1,"result":{"serverInfo":{"name":"fake"}}}'
  elif [[ "$line" == *'"method":"thread/start"'* ]]; then
    if [[ "$line" != *'"dynamicTools"'* ]] || [[ "$line" != *'linear_graphql'* ]]; then
      exit 91
    fi
    echo '{"method":"log","params":{"message":"before thread response"}}'
    echo '{"id":2,"result":{"thread":{"id":"thread-1"}}}'
  elif [[ "$line" == *'"method":"turn/start"'* ]]; then
    echo '{"method":"rate_limits","params":{"message":"before turn response"}}'
    echo '{"id":4,"result":{"turn":{"id":"turn-1"}}}'
    echo '{"id":"tool-1","method":"item/tool/call","params":{"tool":"linear_graphql","arguments":{"query":"query Viewer { viewer { id } }"}}}'
  elif [[ "$line" == *'"id":"tool-1"'* ]]; then
    if [[ "$line" != *'"success":'* ]]; then
      exit 92
    fi
    echo '{"method":"turn/completed","params":{"threadId":"thread-1","turnId":"turn-1"}}'
    exit 0
  fi
done
"#,
        )
        .unwrap();
        let mut permissions = fs::metadata(&script_path).unwrap().permissions();
        permissions.set_mode(0o755);
        fs::set_permissions(&script_path, permissions).unwrap();
        script_path
    }

    fn write_user_input_app_server_script(root: &Path) -> PathBuf {
        let script_path = root.join("fake-codex-user-input.sh");
        fs::write(
            &script_path,
            r#"#!/bin/bash
set -euo pipefail
while IFS= read -r line; do
  if [[ "$line" == *'"method":"initialize"'* ]]; then
    echo '{"id":1,"result":{"serverInfo":{"name":"fake"}}}'
  elif [[ "$line" == *'"method":"thread/start"'* ]]; then
    echo '{"id":2,"result":{"thread":{"id":"thread-1"}}}'
  elif [[ "$line" == *'"method":"turn/start"'* ]]; then
    echo '{"id":4,"result":{"turn":{"id":"turn-1"}}}'
    echo '{"id":"input-1","method":"item/tool/requestUserInput","params":{"prompt":"Need operator input"}}'
  elif [[ "$line" == *'"id":"input-1"'* ]]; then
    if [[ "$line" != *'non-interactive session'* ]]; then
      exit 93
    fi
    echo '{"method":"turn/completed","params":{"threadId":"thread-1","turnId":"turn-1"}}'
    exit 0
  fi
done
"#,
        )
        .unwrap();
        let mut permissions = fs::metadata(&script_path).unwrap().permissions();
        permissions.set_mode(0o755);
        fs::set_permissions(&script_path, permissions).unwrap();
        script_path
    }

    fn write_startup_user_input_app_server_script(root: &Path) -> PathBuf {
        let script_path = root.join("fake-codex-startup-user-input.sh");
        fs::write(
            &script_path,
            r#"#!/bin/bash
set -euo pipefail
while IFS= read -r line; do
  if [[ "$line" == *'"method":"initialize"'* ]]; then
    echo '{"id":1,"result":{"serverInfo":{"name":"fake"}}}'
  elif [[ "$line" == *'"method":"thread/start"'* ]]; then
    echo '{"id":"input-1","method":"item/tool/requestUserInput","params":{"prompt":"Need operator input before thread"}}'
    echo '{"id":2,"result":{"thread":{"id":"thread-1"}}}'
  elif [[ "$line" == *'"id":"input-1"'* ]]; then
    if [[ "$line" != *'non-interactive session'* ]]; then
      exit 94
    fi
  elif [[ "$line" == *'"method":"turn/start"'* ]]; then
    echo '{"id":4,"result":{"turn":{"id":"turn-1"}}}'
    echo '{"method":"turn/completed","params":{"threadId":"thread-1","turnId":"turn-1"}}'
    exit 0
  fi
done
"#,
        )
        .unwrap();
        let mut permissions = fs::metadata(&script_path).unwrap().permissions();
        permissions.set_mode(0o755);
        fs::set_permissions(&script_path, permissions).unwrap();
        script_path
    }

    fn test_config(script_path: &Path) -> ServiceConfig {
        ServiceConfig {
            tracker: crate::domain::config::TrackerConfig {
                kind: "linear".to_string(),
                endpoint: "https://api.linear.app/graphql".to_string(),
                api_key: Some("token".to_string()),
                project_slug: Some("proj".to_string()),
                active_states: vec!["Todo".to_string(), "In Progress".to_string()],
                terminal_states: vec!["Done".to_string()],
            },
            polling: crate::domain::config::PollingConfig {
                interval_ms: 30_000,
            },
            workspace: crate::domain::config::WorkspaceConfig {
                root: script_path.parent().unwrap().display().to_string(),
            },
            hooks: crate::domain::config::HooksConfig::default(),
            agent: crate::domain::config::AgentConfig {
                max_concurrent_agents: 1,
                max_turns: 2,
                max_retry_backoff_ms: 300_000,
                max_concurrent_agents_by_state: std::collections::HashMap::new(),
            },
            codex: crate::domain::config::CodexConfig {
                command: script_path.display().to_string(),
                approval_policy: None,
                thread_sandbox: None,
                turn_sandbox_policy: None,
                turn_timeout_ms: 5_000,
                read_timeout_ms: 5_000,
                stall_timeout_ms: 5_000,
            },
        }
    }

    #[tokio::test]
    async fn run_attempt_reuses_session_for_bounded_continuation_turns() {
        let root = std::env::temp_dir().join(format!(
            "symphony-client-test-{}",
            Utc::now().timestamp_nanos_opt().unwrap()
        ));
        fs::create_dir_all(&root).unwrap();
        let script_path = write_fake_app_server_script(&root);
        let config = test_config(&script_path);
        let workflow = WorkflowDefinition {
            config: Map::new(),
            prompt_template: "hello {{ issue.identifier }}".to_string(),
        };
        let issue = Issue {
            id: "issue-1".to_string(),
            identifier: "SYM-1".to_string(),
            title: "Continuation".to_string(),
            description: None,
            priority: Some(1),
            state: "Todo".to_string(),
            branch_name: None,
            url: None,
            labels: Vec::new(),
            blocked_by: Vec::new(),
            created_at: None,
            updated_at: None,
        };
        let workspace = PreparedWorkspace {
            path: root.join("workspace"),
            created_now: true,
        };
        fs::create_dir_all(&workspace.path).unwrap();

        let runtime = CodexAgentRuntime::new();
        let (cancel_tx, cancel_rx) = watch::channel(false);
        let events = Arc::new(StdMutex::new(Vec::new()));
        let captured_events = events.clone();

        runtime
            .run_attempt(
                &config,
                &workflow,
                &issue,
                None,
                &workspace,
                cancel_rx,
                || async { Ok(true) },
                move |event| {
                    captured_events.lock().unwrap().push(event.event);
                },
            )
            .await
            .unwrap();

        drop(cancel_tx);

        let events = events.lock().unwrap().clone();
        assert!(
            events
                .iter()
                .filter(|event| event.as_str() == "turn/completed")
                .count()
                >= 2
        );
        assert!(events.iter().any(|event| event == "continuation_started"));
    }

    #[tokio::test]
    async fn process_runtime_message_executes_supported_dynamic_tool() {
        let response = dynamic_tool::execute(
            "linear_graphql",
            json!({ "query": "query Viewer { viewer { id } }" }),
            &test_config(&std::env::temp_dir().join("noop")),
        )
        .await;
        assert_eq!(response["success"], Value::Bool(false));
        assert!(response["output"].as_str().unwrap().contains("Linear"));
    }

    #[test]
    fn classify_runtime_message_prioritizes_tool_user_input_response() {
        let parsed = json!({
            "id": "input-1",
            "method": "item/tool/requestUserInput",
            "params": { "prompt": "Need operator input" }
        });

        match classify_runtime_message(&parsed) {
            RuntimeMessageDecision::Respond(response) => {
                assert_eq!(response["id"], Value::String("input-1".to_string()));
                assert_eq!(
                    response["result"]["text"],
                    Value::String(
                        "This is a non-interactive session. Operator input is unavailable."
                            .to_string()
                    )
                );
            }
            _ => panic!("tool user input should be answered, not escalated"),
        }
    }

    #[test]
    fn automatic_runtime_response_maps_approval_variants_from_rule_table() {
        let cases = [
            (
                "item/approval/request",
                approval_response(json!("approval-0"), true),
            ),
            (
                "item/commandExecution/requestApproval",
                approval_decision_response(json!("approval-1"), APPROVAL_ACCEPT_FOR_SESSION),
            ),
            (
                "execCommandApproval",
                approval_decision_response(json!("approval-2"), APPROVAL_APPROVED_FOR_SESSION),
            ),
        ];

        for (index, (method, expected)) in cases.into_iter().enumerate() {
            let response =
                automatic_runtime_response(Some(method), json!(format!("approval-{index}")))
                    .expect("response should exist");
            assert_eq!(response, expected);
        }
    }

    #[tokio::test]
    async fn run_attempt_handles_interleaved_notifications_and_dynamic_tool_calls() {
        let root = std::env::temp_dir().join(format!(
            "symphony-client-test-{}",
            Utc::now().timestamp_nanos_opt().unwrap()
        ));
        fs::create_dir_all(&root).unwrap();
        let script_path = write_tool_call_app_server_script(&root);
        let config = test_config(&script_path);
        let workflow = WorkflowDefinition {
            config: Map::new(),
            prompt_template: "hello {{ issue.identifier }}".to_string(),
        };
        let issue = Issue {
            id: "issue-1".to_string(),
            identifier: "SYM-1".to_string(),
            title: "Tool call".to_string(),
            description: None,
            priority: Some(1),
            state: "Todo".to_string(),
            branch_name: None,
            url: None,
            labels: Vec::new(),
            blocked_by: Vec::new(),
            created_at: None,
            updated_at: None,
        };
        let workspace = PreparedWorkspace {
            path: root.join("workspace-tool"),
            created_now: true,
        };
        fs::create_dir_all(&workspace.path).unwrap();

        let runtime = CodexAgentRuntime::new();
        let (_cancel_tx, cancel_rx) = watch::channel(false);

        runtime
            .run_attempt(
                &config,
                &workflow,
                &issue,
                None,
                &workspace,
                cancel_rx,
                || async { Ok(false) },
                |_| {},
            )
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn run_attempt_answers_tool_user_input_requests_without_operator_input() {
        let root = std::env::temp_dir().join(format!(
            "symphony-client-test-{}",
            Utc::now().timestamp_nanos_opt().unwrap()
        ));
        fs::create_dir_all(&root).unwrap();
        let script_path = write_user_input_app_server_script(&root);
        let config = test_config(&script_path);
        let workflow = WorkflowDefinition {
            config: Map::new(),
            prompt_template: "hello {{ issue.identifier }}".to_string(),
        };
        let issue = Issue {
            id: "issue-1".to_string(),
            identifier: "SYM-1".to_string(),
            title: "Tool input".to_string(),
            description: None,
            priority: Some(1),
            state: "Todo".to_string(),
            branch_name: None,
            url: None,
            labels: Vec::new(),
            blocked_by: Vec::new(),
            created_at: None,
            updated_at: None,
        };
        let workspace = PreparedWorkspace {
            path: root.join("workspace-user-input"),
            created_now: true,
        };
        fs::create_dir_all(&workspace.path).unwrap();

        let runtime = CodexAgentRuntime::new();
        let (_cancel_tx, cancel_rx) = watch::channel(false);

        runtime
            .run_attempt(
                &config,
                &workflow,
                &issue,
                None,
                &workspace,
                cancel_rx,
                || async { Ok(false) },
                |_| {},
            )
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn run_attempt_handles_tool_user_input_during_startup_wait() {
        let root = std::env::temp_dir().join(format!(
            "symphony-client-test-{}",
            Utc::now().timestamp_nanos_opt().unwrap()
        ));
        fs::create_dir_all(&root).unwrap();
        let script_path = write_startup_user_input_app_server_script(&root);
        let config = test_config(&script_path);
        let workflow = WorkflowDefinition {
            config: Map::new(),
            prompt_template: "hello {{ issue.identifier }}".to_string(),
        };
        let issue = Issue {
            id: "issue-1".to_string(),
            identifier: "SYM-1".to_string(),
            title: "Startup tool input".to_string(),
            description: None,
            priority: Some(1),
            state: "Todo".to_string(),
            branch_name: None,
            url: None,
            labels: Vec::new(),
            blocked_by: Vec::new(),
            created_at: None,
            updated_at: None,
        };
        let workspace = PreparedWorkspace {
            path: root.join("workspace-startup-user-input"),
            created_now: true,
        };
        fs::create_dir_all(&workspace.path).unwrap();

        let runtime = CodexAgentRuntime::new();
        let (_cancel_tx, cancel_rx) = watch::channel(false);

        runtime
            .run_attempt(
                &config,
                &workflow,
                &issue,
                None,
                &workspace,
                cancel_rx,
                || async { Ok(false) },
                |_| {},
            )
            .await
            .unwrap();
    }

    #[tokio::test]
    #[ignore = "requires a locally authenticated codex app-server and network access"]
    async fn real_codex_app_server_smoke() {
        if std::env::var("CODEX_REAL_SMOKE").ok().as_deref() != Some("1") {
            return;
        }

        let root = std::env::temp_dir().join(format!(
            "symphony-codex-smoke-{}",
            Utc::now().timestamp_nanos_opt().unwrap()
        ));
        fs::create_dir_all(&root).unwrap();
        let config = ServiceConfig {
            tracker: crate::domain::config::TrackerConfig {
                kind: "linear".to_string(),
                endpoint: "https://api.linear.app/graphql".to_string(),
                api_key: Some("token".to_string()),
                project_slug: Some("proj".to_string()),
                active_states: vec!["Todo".to_string()],
                terminal_states: vec!["Done".to_string()],
            },
            polling: crate::domain::config::PollingConfig {
                interval_ms: 30_000,
            },
            workspace: crate::domain::config::WorkspaceConfig {
                root: root.display().to_string(),
            },
            hooks: crate::domain::config::HooksConfig::default(),
            agent: crate::domain::config::AgentConfig {
                max_concurrent_agents: 1,
                max_turns: 1,
                max_retry_backoff_ms: 300_000,
                max_concurrent_agents_by_state: std::collections::HashMap::new(),
            },
            codex: crate::domain::config::CodexConfig {
                command: "codex app-server".to_string(),
                approval_policy: None,
                thread_sandbox: None,
                turn_sandbox_policy: None,
                turn_timeout_ms: 120_000,
                read_timeout_ms: 5_000,
                stall_timeout_ms: 30_000,
            },
        };
        let workflow = WorkflowDefinition {
            config: Map::new(),
            prompt_template: "Return the single word OK, perform no tool calls, then stop."
                .to_string(),
        };
        let issue = Issue {
            id: "issue-1".to_string(),
            identifier: "SYM-1".to_string(),
            title: "Smoke".to_string(),
            description: None,
            priority: Some(1),
            state: "Todo".to_string(),
            branch_name: None,
            url: None,
            labels: Vec::new(),
            blocked_by: Vec::new(),
            created_at: None,
            updated_at: None,
        };
        let workspace = PreparedWorkspace {
            path: root.join("workspace"),
            created_now: true,
        };
        fs::create_dir_all(&workspace.path).unwrap();

        let runtime = CodexAgentRuntime::new();
        let (_cancel_tx, cancel_rx) = watch::channel(false);

        runtime
            .run_attempt(
                &config,
                &workflow,
                &issue,
                None,
                &workspace,
                cancel_rx,
                || async { Ok(false) },
                |_| {},
            )
            .await
            .unwrap();
    }
}
