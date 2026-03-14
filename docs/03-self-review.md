# Self-review and immediate improvements

## What was completed

1. Created spec-derived design notes before implementation.
2. Built a strict domain/app/infra folder split.
3. Implemented pure rules for:
   - workspace sanitization
   - state normalization
   - active/terminal checks
   - candidate sorting
   - backoff
4. Implemented:
   - workflow parsing
   - typed config
   - Linear tracker adapter
   - workspace manager and hooks
   - Codex app-server subprocess client
   - orchestrator loop and retry/reconciliation logic
5. Added tests for core parsing/rules.

## Critical review

### Good decisions
- Data-first structs keep the domain legible.
- Trait boundaries exist only at ports.
- Most business rules are free functions, not methods.
- Tracker, filesystem, and subprocess logic are kept in infra.

### Remaining risks
- App-server protocol field variants may still require widening after testing against a real Codex version.
- Linear adapter behavior is still not exercised against a live workspace in this environment.
- Workspace hooks and terminal cleanup are covered in code but still need host-shell smoke validation.
- Observability surface is logs + in-process snapshot only; optional HTTP endpoint can be added later.

## Improvement sequence

1. Run `cargo check` and fix type/signature issues.
2. Add integration tests with fixture JSON for Codex protocol.
3. Add Linear payload fixtures from a real workspace.
4. Add opt-in live smoke tests for Linear and Codex app-server.
5. Add explicit cancellation token routing from reconciler to worker subprocess if live testing exposes a gap.
