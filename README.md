# symphony-rs

A Rust, data-oriented, hexagonal-monolith implementation of the
[OpenAI Symphony specification](https://github.com/openai/symphony/blob/main/SPEC.md).

## Status

This repository is a **best-effort conformance-oriented implementation**.
It includes:

- precise design docs first
- a stepwise implementation plan with task breakdown
- a Rust codebase structured as `domain -> app -> infra`
- a Linear-compatible tracker adapter
- a filesystem workflow/workspace implementation
- a Codex app-server JSON-lines client
- orchestrator retry/reconciliation logic
- tests for core pure logic

Local verification now passes for formatting, tests, and clippy. The remaining validation gap is
empirical target-host smoke coverage against a real Linear workspace and a real Codex app-server.

## Architecture

```text
src/
  domain/   # pure types, normalization, rules
  app/      # orchestration and port traits
  infra/    # CLI, fs, HTTP, tracker, subprocess integration
```

## Quick start

```bash
cp example.WORKFLOW.md WORKFLOW.md
export LINEAR_API_KEY=...
cargo run -- --workflow ./WORKFLOW.md run
```

## Verification

```bash
cargo fmt --all
cargo clippy --all-targets --all-features -- -D warnings
cargo test --all-features
CODEX_REAL_SMOKE=1 cargo test real_codex_app_server_smoke -- --ignored
```
