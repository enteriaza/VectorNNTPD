---
name: implementation-and-verification
description: >-
  Guides complete VectorNNTPD implementation tasks in any project from investigation through
  focused change, tests, build/format/analysis, and evidence-based reporting.
  Use for feature work, bug fixes, or multi-step engineering tasks that should
  run continuously without pausing for routine approvals.
---

# Implementation and verification

## Purpose

Execute a complete engineering task continuously, safely, and with verified results.

## When to use

- Feature implementation or bugfix spanning multiple steps
- User expects inspect → implement → test → report in one pass

## Mandatory workflow

1. **Restate** the task and acceptance criteria.
2. **Inspect** repo state and relevant implementation (`git status` / key files).
3. Identify affected projects and dependencies, read the `component-*.mdc` rule for each, and choose other skills as needed. For Common types and RabbitMQ wire contracts, include consumers in other services.
4. Inspect applicable RFCs (`nntp-protocol`) and accepted `docs/` when relevant. `.artifacts/` is gitignored local evidence, not current architecture.
5. Plan a **focused** implementation (smallest correct change). Command work implements only the requested command.
6. Implement service changes under the owning `src/VectorNNTPD.<Service>/` project (BackFillerService, StorageService, ReaderService, TransitService) and shared-library changes under `src/VectorNNTPD.Common/`. Put experiments, benches, and generated reports under `.artifacts/` (not `docs/` or `tools/` unless explicitly promoted).
7. Add or update meaningful tests under the matching `tests/<Project>.Tests/` project (`testing`). A duplicated Reader/Transit session fix is applied, and tested, in both trees.
8. Run relevant verification for this repo. Platform is x64 only. An unset platform defaults to x64 in `Directory.Build.props`, and any other platform fails the build. Output is `bin/x64/<Configuration>/`. Pass the same `-p:Platform=x64` on build and on `--no-build` test. Typical local commands:
   - `dotnet restore VectorNNTPD.slnx -p:Platform=x64`
   - `dotnet build VectorNNTPD.slnx --configuration Release -p:Platform=x64 --no-restore`
   - `dotnet test tests/<Project>.Tests/<Project>.Tests.csproj --configuration Release -p:Platform=x64 --no-build` for every project whose code changed
   - A `VectorNNTPD.Common` change: `VectorNNTPD.Common.Tests` plus the test project of each service that consumes the changed type
   - `dotnet format VectorNNTPD.slnx --verify-no-changes` (local check; CI does not run it)
   - Treat warnings as errors / analyzers already enforced by `Directory.Build.props`
9. Inspect the final diff for unintended changes.
10. Report actual commands, results, and remaining limitations.

## Continuity

Execute investigation, implementation, testing, and verification continuously.

**Stop and ask only when:**

- Essential information is missing
- Action is destructive or externally consequential (force push, production DNS, secret rotation without authorization)
- Permissions are unavailable
- A genuine product decision cannot be safely inferred

Do not stop for approval between routine steps.

## Honesty gates

- Never claim completion if a required verification step did not run or failed.
- Never claim RFC conformance, throughput targets, or live integrations without evidence.
- Preserve unrelated user changes.

## Related skills

Load as applicable: `nntp-protocol`, `lifecycle-and-concurrency`, `configuration-and-security`, `performance-engineering`, `testing`, `documentation`, `code-review`.

## Report template

1. Acceptance criteria vs outcome  
2. Files changed  
3. Tests/build/format/analysis — exact results  
4. Unverified assumptions / follow-ups  
5. Confirmation of untouched out-of-scope areas  

## Validation checklist

- [ ] Criteria restated
- [ ] Implementation inspected before editing
- [ ] Relevant skills/RFCs consulted
- [ ] Tests added for real contracts
- [ ] Build/test/format (as applicable) actually run
- [ ] Diff reviewed; report evidence-based
