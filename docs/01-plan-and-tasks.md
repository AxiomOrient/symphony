# Detailed implementation plan and task breakdown

## Phase 0 — document integrity

### Goal
Freeze the spec-derived contract before code.

### Tasks
1. Extract required conformance list from upstream spec.
2. Partition into `domain / app / infra`.
3. Define stability boundaries:
   - issue normalization
   - workflow config parsing
   - retry/backoff semantics
   - app-server event normalization
4. Define explicit non-goals for v0.1:
   - optional HTTP dashboard is not required for conformance
   - no persistent DB
   - no tracker writes inside orchestrator
5. Write conformance matrix.

### Self-review criteria
- every required item maps to code module(s)
- optional items are clearly marked optional
- any unverifiable item is flagged explicitly

## Phase 1 — pure domain

### Goal
Make the rules testable without I/O.

### Tasks
1. Define issue/workflow/config/runtime-state structs.
2. Define:
   - workspace key sanitization
   - state normalization
   - active/terminal checks
   - candidate sorting
   - concurrency gating
   - exponential backoff
3. Define error enums with domain meaning.
4. Define prompt rendering input shape.

### Self-review criteria
- no filesystem/network/subprocess code in this phase
- functions have deterministic inputs/outputs
- enough types exist to make infra code thin

## Phase 2 — workflow + config loader

### Goal
Implement `WORKFLOW.md` parsing and typed config resolution.

### Tasks
1. Read workflow file from explicit path or cwd default.
2. Split YAML front matter and prompt.
3. Validate YAML root is a map.
4. Resolve `$VAR_NAME` indirection.
5. Apply defaults.
6. Expose typed getters.
7. Add watcher-based reload stream.

### Self-review criteria
- malformed files fail early
- unknown front matter keys remain forward-compatible
- prompt rendering can fail strictly on unknown variables

## Phase 3 — workspace manager

### Goal
Implement deterministic workspaces and hooks.

### Tasks
1. Map `issue.identifier` -> sanitized workspace dir.
2. Ensure root exists.
3. Create/reuse workspace.
4. Execute hooks with timeout and cwd control.
5. Preserve workspaces between attempts.
6. Cleanup terminal issue workspaces.

### Self-review criteria
- root escape is impossible by construction
- `after_create` runs once per workspace creation
- cleanup is safe and idempotent

## Phase 4 — tracker adapter

### Goal
Implement Linear-compatible reader adapter.

### Tasks
1. Build GraphQL queries for:
   - candidate issues
   - issues by states
   - state refresh by ids
2. Normalize payloads.
3. Parse pagination.
4. Map transport/schema errors into stable categories.

### Self-review criteria
- tracker payload shape is isolated to infra
- normalized domain model is stable
- labels/state normalization is correct

## Phase 5 — agent runner

### Goal
Implement app-server subprocess integration.

### Tasks
1. Launch `bash -lc <codex.command>` in workspace cwd.
2. Send startup handshake:
   - initialize
   - initialized
   - thread/start
   - turn/start
3. Read stdout JSON lines.
4. Parse tolerant event variants.
5. fail on user-input-required
6. reject unsupported tool calls
7. collect usage/rate-limit/session metadata
8. stop process on cancellation/timeout

### Self-review criteria
- stderr is diagnostics only
- line buffering is safe
- handshake ordering is explicit and testable

## Phase 6 — orchestrator

### Goal
Implement the long-running scheduler.

### Tasks
1. Keep single authoritative state.
2. Startup cleanup for terminal issues.
3. Poll tracker on cadence.
4. Sort/select candidates.
5. Enforce global and per-state concurrency.
6. Spawn worker attempts.
7. Schedule retries with capped backoff.
8. Reconcile running issues.
9. Stop runs made ineligible by tracker state changes.
10. expose snapshots for operators.

### Self-review criteria
- dispatch gating is deterministic
- retries do not double-dispatch
- restart recovery works without DB via tracker/workspace reconciliation

## Phase 7 — CLI, docs, tests

### Goal
Make the project operable.

### Tasks
1. Add CLI flags.
2. Add local verification commands.
3. Add tests for pure logic and parsing.
4. Add conformance matrix.

### Self-review criteria
- user can run one binary
- missing prerequisites fail with specific errors
- docs point out exactly what still needs validation in a live environment
