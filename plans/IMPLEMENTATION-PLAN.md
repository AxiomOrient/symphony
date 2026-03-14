# Productization Follow-Up Plan

## Goal
Drive the local Symphony implementation to product-level conformance against the upstream
`openai/symphony` specification, with proof from code, regression tests, and documented residual
blockers.

## Scope
- In scope: `/Users/axient/repository/symphony/src`, `docs`, `plans`
- Primary areas:
  - orchestrator tick order and dispatch eligibility
  - workspace preparation safety
  - workflow reload/watch behavior
  - prompt-render strictness and regression coverage
- Out of scope:
  - tracker write APIs
  - optional HTTP dashboard/server
  - persistent retry/session storage across restarts

## Completion Contract
1. Core code-level spec gaps found in the current implementation are fixed.
2. `cargo fmt --all` passes.
3. `cargo clippy --all-targets --all-features -- -D warnings` passes.
4. `cargo test --all-features` passes.
5. Residual blockers to empirical 100% conformance are documented explicitly.

## Residual Blockers
- Real Linear integration cannot be executed here because `LINEAR_API_KEY` is not present.
- Real Codex app-server smoke coverage is still recommended before claiming empirical end-to-end
  parity on the target host.
