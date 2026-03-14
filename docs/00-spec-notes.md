# Symphony spec notes

Source baseline: `openai/symphony/SPEC.md` as fetched on 2026-03-14.

## Non-negotiable conformance items

Taken from Section 18.1 of the upstream spec:

1. workflow path selection with explicit runtime override and cwd default
2. `WORKFLOW.md` loading with YAML front matter + prompt split
3. typed config with defaults and `$VAR` env resolution
4. dynamic reload/re-apply
5. polling orchestrator with single authoritative mutable state
6. tracker client with:
   - candidate fetch
   - refresh states by ids
   - terminal-state fetch
7. sanitized per-issue workspaces
8. hooks:
   - `after_create`
   - `before_run`
   - `after_run`
   - `before_remove`
9. hook timeout handling
10. app-server JSON line subprocess client
11. `codex.command` launch via `bash -lc`
12. strict prompt rendering
13. retry backoff with continuation retries
14. reconciliation that stops ineligible runs
15. workspace cleanup
16. structured logs with `issue_id`, `issue_identifier`, `session_id`
17. operator-visible observability

## Design translation into Rust

- **Domain**:
  - normalized issue model
  - workflow definition
  - typed service config
  - runtime state
  - eligibility and backoff rules
  - prompt rendering input model
- **App**:
  - orchestrator state machine
  - worker attempt orchestration
  - dynamic config reload wiring
  - ports:
    - tracker
    - workflow source
    - workspace
    - agent
    - clock / status sink
- **Infra**:
  - filesystem workflow loader + watcher
  - filesystem workspace manager
  - hook runner
  - Linear GraphQL client
  - Codex subprocess client
  - CLI + tracing setup
  - optional HTTP snapshot endpoint (future)

## Explicit trust/safety posture for this implementation

- high-trust local execution model
- `codex` approval values are passed through from workflow config
- unsupported dynamic tool calls are rejected to avoid deadlock
- explicit user-input-required signals fail the run
- workspaces are isolated by per-issue directories under configured root
