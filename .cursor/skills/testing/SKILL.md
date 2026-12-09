---
name: testing
description: >-
  Designs and implements meaningful deterministic regression tests for every VectorNNTPD
  project using xunit.v3, explicit synchronization, and observable contracts. Use when
  writing, fixing, or reviewing tests, concurrency/lifecycle tests, or when the user asks
  for regression coverage.
---

# Testing

## Purpose

Protect real production contracts with deterministic, failure-sensitive tests.

## When to use

- Adding or changing tests in any test project
- Lifecycle, concurrency, config validation, or protocol conformance work
- Reviewing whether coverage is meaningful

## Mandatory workflow

1. Read the **production contract** (implementation + docs + callers) before asserting. Read the `component-*.mdc` rule for the project under test.
2. State the regression: which failure mode must this test catch?
3. Prefer testing observable behavior/invariants over private implementation details.
4. Use deterministic coordination (`TaskCompletionSource`, channels, semaphores, barriers, lifecycle signals).
5. Use timeouts only as **safety bounds**, never as the mechanism that makes the test pass.
6. Observe background exceptions; do not leave abandoned tasks.
7. Run the **relevant** tests; report exact pass/fail counts and command used.

## Project constraints

| Test project | Namespaces | Shared helpers | Opt-in variables |
|---|---|---|---|
| `tests/VectorNNTPD.BackFillerService.Tests` | block-scoped | `Fixtures/`, `TestDoubles/` | `VECTORNNTP_BACKFILLER_STARTUP_SMOKE[_CONFIG]` |
| `tests/VectorNNTPD.StorageService.Tests` | block-scoped | `Fixtures/`, `Support/`, `TestDoubles/` | spool/index bench variables, `VECTORNNTP_STORAGESERVICE_STARTUP_SMOKE[_CONFIG]` |
| `tests/VectorNNTPD.ReaderService.Tests` | file-scoped (no `.editorconfig`) | `Fixtures/`, `TestDoubles/` | `VECTORNNTP_NNTPDB_INTEGRATION`, `VECTORNNTP_REDIS_INTEGRATION`, `VECTORNNTP_SPAMD_INTEGRATION`, `VECTORNNTP_READER_STARTUP_SMOKE[_CONFIG]` |
| `tests/VectorNNTPD.TransitService.Tests` | file-scoped (no `.editorconfig`) | `Fixtures/`, `TestDoubles/` | as Reader, with `VECTORNNTP_TRANSIT_STARTUP_SMOKE[_CONFIG]` |
| `tests/VectorNNTPD.Common.Tests` | block-scoped | `Fixtures/`, `TestDoubles/` | none |

- Shared article fixtures live in `tests/fixtures/` (`articles/`, `SabctoolsYEnc/`).
- Framework: xunit.v3 on the VSTest runner (`IsTestingPlatformApplication=false`). Full rule text: `.cursor/rules/testing-standards.mdc`; review workflow: `/test-review`.
- Established patterns: fakes in `TestDoubles/`, harnesses in `Fixtures/`, injectable `ILocalIpAddressAssignee`, host builders without live sockets.
- Do not require internet, live Cloudflare, DNS mutation, live MySQL/Redis/SPAMD/RabbitMQ, or bound listeners unless the task explicitly demands it. Opt-in live tests must keep skipping by default.
- Analyzer and nullable rules apply to test code. The four service test projects set `GenerateDocumentationFile` false and suppress `CS1591` (Reader and Transit also `CS0067`). `VectorNNTPD.Common.Tests` does not. All five suppress `xUnit1051` (see `.cursor/rules/csharp-conventions.mdc`). Do not add further `NoWarn` entries to hide failures.
- A fix to a duplicated Reader/Transit session file needs matching tests in both test projects. A Common change needs Common tests plus tests in each consuming service where the behaviour is observable.

## Cover when relevant

- Happy path **and** meaningful failure paths
- Cancellation, disposal, repeated stop, concurrent stop/dispose
- Startup failure / partial start rollback
- Ordering: start registration order; stop reverse order
- Config validation boundaries (missing required, invalid ranges)
- Protocol framing / malformed input, and Reader/Transit role-filtered CAPABILITIES
- Producer and consumer sides of cross-service wire contracts

## Avoid

- `Thread.Sleep` / timing-based synchronization as the primary wait
- Mocks/fixtures that **guarantee** the asserted outcome
- Tests added only to inflate coverage
- Disabling, skipping, or weakening tests to get a green build
- Broad parallel-disable to hide races (narrow serialization only with justification)
- Settlement assertions that disagree with the owning component's implementation (BackFiller: `ArticleWorkDispositionPlanner` and `ArticleWorkSettlementLease`; Storage: TAKETHIS `239` is queue admission)

## Failure classification

Before changing production or tests: production regression, intentional contract change, stale test, test defect, race, environment/tooling, or unknown — with evidence.

## Validation checklist

- [ ] Contract understood before assertions
- [ ] Test can fail if the bug returns
- [ ] Deterministic sync; no sleep-as-sync
- [ ] Background failures observed
- [ ] Relevant tests executed in every affected test project; exact results reported
- [ ] No secret values asserted or logged
