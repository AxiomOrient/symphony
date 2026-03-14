# Conformance matrix

Legend:
- ✅ implemented in code
- ⚠️ implemented but not runtime-validated in this environment
- ⛔ not implemented / deferred

| Spec requirement | Status | Module(s) | Notes |
|---|---:|---|---|
| Workflow path selection | ✅ | `infra::workflow_fs`, `infra::cli` | explicit path or cwd default |
| Workflow loader with front matter | ✅ | `infra::workflow_fs` | YAML map validation included |
| Typed config + defaults + `$VAR` | ✅ | `domain::config`, `infra::workflow_fs` | |
| Dynamic reload/re-apply | ✅ | `infra::workflow_fs`, `app::orchestrator` | file watcher wakes the loop early; poll-time reload remains as fallback |
| Polling orchestrator | ✅ | `app::orchestrator` | local compile/runtime verification passed |
| Tracker client ops | ✅ | `app::ports`, `infra::linear` | fixture coverage added for pagination, normalization, and error mapping |
| Sanitized workspaces | ✅ | `domain::rules`, `infra::workspace_fs` | |
| Workspace hooks + timeout | ✅ | `infra::workspace_fs` | local shell-based tests cover timeout and ignore semantics |
| App-server JSON line subprocess client | ⚠️ | `infra::agent::*` | fixture coverage is green; ignored real Codex smoke path exists for target-host validation |
| `codex.command` via `bash -lc` | ✅ | `infra::agent::client` | |
| Strict prompt rendering | ✅ | `infra::workflow_fs` | unknown variable/filter regression tests added |
| Retry backoff | ✅ | `domain::rules`, `app::orchestrator` | |
| Reconciliation stops ineligible runs | ✅ | `app::orchestrator` | reconciliation order and stop-request behavior covered by tests |
| Terminal workspace cleanup | ✅ | `app::orchestrator`, `infra::workspace_fs` | startup cleanup and workspace removal are covered by tests |
| Structured logs with identifiers | ✅ | `app::orchestrator`, `infra::logging` | via tracing fields |
| Operator-visible observability | ✅ | `infra::logging`, `app::snapshot` | structured JSON logs are primary; snapshot remains available in-process |

## Known validation gap

Local verification now passes for:

- `cargo fmt --all`
- `cargo clippy --all-targets --all-features -- -D warnings`
- `cargo test --all-features`

The remaining validation gap is live integration against:

- Linear
- Codex app-server
