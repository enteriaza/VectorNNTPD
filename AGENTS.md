# VectorNNTPD agent instructions

Concise routing for Cursor agents (including JetBrains Rider ACP). This file is an entry point; it does not prove that Rider ACP automatically loads it.

This repository is **VectorNNTPD**: BackFillerService, StorageService, NNTP ReaderService, NNTP TransitService, and `VectorNNTPD.Common` (Reader/Transit embed duplicated NNTP server code; there is no `VectorNNTPD.NntpServer` library). It was extracted from VectorNNTP.NNTPD. NNTPD names that remain in code comments or shared configuration are provenance or shared-domain context. Reader/Transit hosting is documented in [`docs/nntpd-reader-transit.md`](docs/nntpd-reader-transit.md); storage in [`docs/storage.md`](docs/storage.md).

## Before substantive work

1. Read the engineering skill index: [`.cursor/skills/README.md`](.cursor/skills/README.md).
2. Identify the task domain and **explicitly read** the relevant [`.cursor/skills/<skill-name>/SKILL.md`](.cursor/skills/) file(s), and any reference file a skill names, before implementing, reviewing, testing, or documenting.
3. Combine skills when appropriate (do not default to a single skill when several apply).
4. Follow the solution-wide core rules in [`.cursor/rules/vectornntp-core.mdc`](.cursor/rules/vectornntp-core.mdc) and the cross-cutting standards beside it (`csharp-conventions.mdc`, `testing-standards.mdc`, `documentation-standards.mdc`, `performance-standards.mdc`). Protocol data remains byte-oriented throughout the data plane in every service ([`docs/architecture.md`](docs/architecture.md#byte-oriented-protocol-data-plane)). Application logging prefers source-generated structured methods ([`docs/architecture.md`](docs/architecture.md#source-generated-structured-logging)).
5. Identify every project the task touches and read its component rule. Components do not share every invariant; apply each contract only where it belongs.

   | Project | Component rule | Primary docs |
   |---|---|---|
   | BackFillerService | [`component-backfiller.mdc`](.cursor/rules/component-backfiller.mdc) | [`docs/architecture.md`](docs/architecture.md), [`docs/configuration.md`](docs/configuration.md) |
   | StorageService | [`component-storage.mdc`](.cursor/rules/component-storage.mdc) | [`docs/storage.md`](docs/storage.md), [`docs/storage-nntp-feed.md`](docs/storage-nntp-feed.md) |
   | ReaderService, TransitService | [`component-reader-transit.mdc`](.cursor/rules/component-reader-transit.mdc) | [`docs/nntpd-reader-transit.md`](docs/nntpd-reader-transit.md) |
   | Common | [`component-common.mdc`](.cursor/rules/component-common.mdc) | [`docs/common/`](docs/common/) |

6. Follow the placement policy in [`.cursor/rules/repository-artifacts.mdc`](.cursor/rules/repository-artifacts.mdc): production code under `src/<Project>/`; tests under `tests/<Project>.Tests/`; permanent docs only in `docs/`; local evidence, release staging, and CI publish output in `.artifacts/`. That directory is gitignored. Do not treat it as a committed index. Builds are x64 only (`-p:Platform=x64`); output is `bin/x64/<Configuration>/`.

## Discovery honesty

- Treat the skill index as a **routing guide**, not proof that Cursor automatically loaded or invoked a skill.
- Never claim a rule or skill was automatically loaded unless that was **directly verified in the current session**.
- If a required instruction or skill file is missing or unreadable, state that and continue only where safe.

## Skill map (see index for detail)

| Skill | Path |
|-------|------|
| `code-review` | `.cursor/skills/code-review/SKILL.md` (+ `review-checklist.md`) |
| `testing` | `.cursor/skills/testing/SKILL.md` |
| `documentation` | `.cursor/skills/documentation/SKILL.md` (+ `documentation-methodology.md`) |
| `performance-engineering` | `.cursor/skills/performance-engineering/SKILL.md` |
| `nntp-protocol` | `.cursor/skills/nntp-protocol/SKILL.md` |
| `lifecycle-and-concurrency` | `.cursor/skills/lifecycle-and-concurrency/SKILL.md` |
| `configuration-and-security` | `.cursor/skills/configuration-and-security/SKILL.md` |
| `implementation-and-verification` | `.cursor/skills/implementation-and-verification/SKILL.md` |

## Commands and subagents

Each workflow applies to any project in the solution.

| Workflow | Path | Origin |
|---|---|---|
| `/code-review` | `.cursor/commands/code-review.md` | `.github/prompts/code-review.prompt.md` |
| `/performance-review` | `.cursor/commands/performance-review.md` | `.github/prompts/performance-review.prompt.md` |
| `/test-review` | `.cursor/commands/test-review.md` | `.github/prompts/test-review.prompt.md` |
| `/documentation <file>` | `.cursor/commands/documentation.md` | `.github/prompts/documentation.prompt.md` |
| `/project-documentation <project>` | `.cursor/commands/project-documentation.md` | `.github/prompts/project-documentation.prompt.md` |
| `performance-engineer` subagent | `.cursor/agents/performance-engineer.md` | `.github/agents/performance-engineer.agent.md` |

## Legacy Copilot guidance

`.github/copilot-instructions.md`, `.github/instructions/`, `.github/prompts/`, `.github/agents/`, and `.github/skills/` are the Copilot originals of the Cursor guidance above. They are retained until the Cursor replacement is accepted. Cursor guidance is authoritative where the two differ; do not edit only the Copilot copy.
