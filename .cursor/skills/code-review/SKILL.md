---
name: code-review
description: >-
  Reviews VectorNNTP/.NET changes for correctness, concurrency, resource lifetime,
  cancellation, shutdown, security, performance, and architecture consistency with
  evidence-backed findings. Use when reviewing pull requests, diffs, or when the
  user asks for a code review. Does not automatically modify code on review-only tasks.
---

# Code review

## Purpose

Review changed code as a senior .NET systems engineer. Prefer defects and operational risks over style.

## When to use

- User asks for a review, PR review, or “look at this change”
- Diff may affect lifecycle, concurrency, networking, config, or protocol

## Companion material

- [review-checklist.md](review-checklist.md) is the full review skill derived from `.github/skills/code-review/SKILL.md` and restated for the whole solution: work admission and settlement invariants per component, cancellation and shutdown drain, NNTP correctness, network I/O, memory, retry, resource lifetime, logging, security, dependency changes, severity definitions, false-positive checks, and the twelve review invariants. Read it for every review; all of its requirements apply.
- The `component-*.mdc` rules in `.cursor/rules/` hold each project's contracts. Read the rule for every project the diff touches.
- `/code-review` (`.cursor/commands/code-review.md`) is the full review workflow and report format.
- Where this file and the checklist differ, apply the stricter requirement. Severity: use Critical/High/Medium/Low, plus Informational (checklist) or Observation (command) for non-defects.

## Mandatory workflow

1. Identify every changed file and the projects it belongs to; read **complete** changed files (not only the hunk).
2. Inspect callers, consumers, interfaces, ownership, lifecycle, and failure paths. For Common types and RabbitMQ wire contracts, include consumers in other services.
3. Inspect existing tests covering the behavior, in every affected test project.
4. Compare against the owning component's documented architecture (see the project table in `vectornntp-core.mdc`) and current contracts.
5. Classify each finding as **Defect**, **Risk**, or **Improvement**.
6. Report with severity, location, impact, evidence, and practical remediation.
7. Do **not** auto-edit on review-only tasks unless the user asked for fixes.

## Priority order

1. Correctness  
2. Data / session / connection integrity  
3. Concurrency and thread safety  
4. Resource lifetime and disposal  
5. Cancellation and shutdown  
6. Reliability and failure handling  
7. Security / trust boundaries  
8. Performance (material impact only)  
9. Observability  
10. Maintainability  

## Project constraints

- This repository contains BackFiller, Storage, Reader, Transit, and Common. Apply each component's contracts from its `component-*.mdc` rule. Examples: BackFiller Article Work ACK/NACK settlement (`docs/architecture.md`, `ArticleWorkDispositionPlanner`, `ArticleWorkSettlementLease`); Storage TAKETHIS `239` as queue admission (`docs/storage-nntp-feed.md`); Reader/Transit role gating and duplicated session trees (`docs/nntpd-reader-transit.md`); Common's cross-service blast radius (`docs/common/`).
- Lifecycle differs by component: BackFiller uses its own `Core/ApplicationServiceManager`, `BackFillerApplicationHostedService`, and `SystemdLifecycleNotifier`; Storage, Reader, and Transit use the Common `ApplicationLifecycle` / `ApplicationServiceManager` via `StorageServerHostedService` or `NntpdHostedService`. Verify against code, not memory.
- A Reader/Transit fix in a duplicated session file must be applied to both trees; flag a diff that changes only one.
- Cross-service wire contracts (Article Work, `cache.broadcast`, `cache.requests`, OverviewDB) must change on both producer and consumer sides.
- Protocol claims require `docs/standards/rfcs/` (see `nntp-protocol` skill).
- Protocol **representation** is byte-oriented (`docs/architecture.md` § Byte-Oriented Protocol Data Plane). A silent `bytes → string → bytes` conversion is a defect unless an explicit boundary is justified.
- Application logging prefers source-generated structured methods (`docs/architecture.md` § Source-Generated Structured Logging). Preformatted interpolated log messages and extra protocol-byte conversions solely for logging are defects unless the logging API cannot consume the original representation.
- Config claims require `docs/configuration.md` (see `configuration-and-security` skill).

## Protocol data-plane checklist

When the diff touches parse, dispatch, responses, framing, or other protocol bytes:

- [ ] Does protocol data remain bytes?
- [ ] Is there a bytes→string conversion?
- [ ] If yes, what explicit boundary requires it?
- [ ] Is the conversion on a hot path?
- [ ] Does the string immediately become bytes again?
- [ ] Is static protocol text pre-encoded?
- [ ] Are dynamic protocol fields kept byte-oriented where practical?
- [ ] Is there an unnecessary allocation caused by representation conversion?
- [ ] Is the conversion documented/obvious enough that a future reviewer understands why it exists?

“The API currently takes a string” is not automatically sufficient justification.

## Look for

- Incorrect state transitions; partial init; swallowed exceptions; lost background failures
- Races on shared state; double-complete; abandoned tasks; premature dispose
- Blocking `.Wait()` / `.Result` on async paths; fire-and-forget without observation
- Unbounded queues, buffers, task fan-out, or connection growth
- Secret leakage in logs/exceptions/tests
- Tests that cannot fail when the production contract breaks

## Avoid

- Style preferences presented as defects
- Unrelated refactoring recommendations
- Findings without inspecting surrounding code
- Speculative micro-optimizations without evidence

## Report format

For each finding:

```markdown
### [Defect|Risk|Improvement] — short title
- **Severity:** Critical | High | Medium | Low
- **Location:** path + symbol
- **Impact:** what breaks in production
- **Evidence:** what you read / traced
- **Remediation:** smallest practical fix
```

End with: files reviewed, residual unknowns, tests **not** run (unless you ran them).

## Validation checklist

- [ ] Complete changed files read
- [ ] Callers/consumers/lifecycle inspected where relevant
- [ ] Findings classified and evidenced
- [ ] No auto-edit on review-only request
- [ ] Component rules read for every touched project; no invariant from one component asserted against another without repo evidence
