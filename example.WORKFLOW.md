---
tracker:
  kind: linear
  api_key: $LINEAR_API_KEY
  project_slug: abc
  active_states: ["Todo", "In Progress"]
  terminal_states: ["Closed", "Cancelled", "Canceled", "Duplicate", "Done"]
polling:
  interval_ms: 30000
workspace:
  root: .symphony_workspaces
hooks:
  timeout_ms: 60000
  after_create: |
    git clone . .
  before_run: |
    git status --short
agent:
  max_concurrent_agents: 4
  max_retry_backoff_ms: 300000
codex:
  command: codex app-server
  approval_policy: auto
  thread_sandbox: workspace-write
  turn_sandbox_policy:
    type: workspace_write
  turn_timeout_ms: 3600000
  read_timeout_ms: 5000
  stall_timeout_ms: 300000
---

You are working on the following issue.

- Identifier: {{ issue.identifier }}
- Title: {{ issue.title }}
- State: {{ issue.state }}
- URL: {{ issue.url }}
- Attempt: {{ attempt }}

Description:

{{ issue.description }}
