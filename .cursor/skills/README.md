# VectorNNTPD Cursor skills index

Project-local Agent Skills for Cursor (including JetBrains Rider). Location: `.cursor/skills/<skill-name>/SKILL.md`. Every skill applies to the whole `VectorNNTPD.slnx` solution: BackFillerService, StorageService, ReaderService, TransitService, and Common.

- Core engineering rules: [`.cursor/rules/vectornntp-core.mdc`](../rules/vectornntp-core.mdc)
- Component contracts: [`component-backfiller.mdc`](../rules/component-backfiller.mdc), [`component-storage.mdc`](../rules/component-storage.mdc), [`component-reader-transit.mdc`](../rules/component-reader-transit.mdc), [`component-common.mdc`](../rules/component-common.mdc)
- Protocol data plane (byte-oriented): [`docs/architecture.md`](../../docs/architecture.md#byte-oriented-protocol-data-plane), [`docs/common/architecture.md`](../../docs/common/architecture.md#byte-oriented-protocol-data)
- Source-generated structured logging: [`docs/architecture.md`](../../docs/architecture.md#source-generated-structured-logging)
- Artifact placement: [`.cursor/rules/repository-artifacts.mdc`](../rules/repository-artifacts.mdc) — experiments and generated reports go under `.artifacts/`, not `docs/` or `tools/`
- Local evidence directory: `.artifacts/` (gitignored; not a committed index)
- Project entry point: [`AGENTS.md`](../../AGENTS.md) (routing only; honor by Rider ACP is **not** assumed)

## Reliable discovery (Rider ACP)

Project skills **may not** appear in Rider ACP’s injected skill list.

**Reliable fallback:** match the task to rows below, then **explicitly read** each relevant `SKILL.md` before substantive work.

- Presence of these files does **not** prove automatic invocation.
- Distinguish **inferred** skill selection (chose from this index) from **observed** skill invocation (the platform injected or auto-opened the skill in this session).
- Never claim automatic loading or invocation unless verified in the current session.
- If a skill file is missing or unreadable, say so and continue only where safe.

## How to select skills

1. Read this index before substantive repository work.
2. Identify which projects the task touches and read their component rules.
3. Match the user request and affected code to one or more skills below.
4. **Read** the matching `SKILL.md` file(s) before implementing, reviewing, testing, or documenting.
5. Follow each skill’s mandatory workflow and validation checklist.
6. **Combine** skills when needed (e.g. protocol feature → `nntp-protocol` + `testing` + `implementation-and-verification`). Do not default to a single skill when several apply.

Components do not share every invariant. Skills name component-specific examples (BackFiller Article Work settlement, Storage TAKETHIS queue admission, Reader/Transit role gating, Common blast radius); apply each only to the component that has it, and verify the equivalent contract in the target project before relying on it. Do not invent NNTPD server, transit-publisher, or benchmark behavior that this tree does not contain. Shared NNTPD context that the code still documents (for example `nntpsharedconfig` and `ConnectionStrings__NntpDB`) stays shared-domain context.

Reusable workflows migrated from Copilot prompts are in `.cursor/commands/`; the performance-engineer agent is `.cursor/agents/performance-engineer.md`. `code-review` and `documentation` each include a reference file derived from `.github/skills/`.

## Skills

| Skill | Path | Use when |
|-------|------|----------|
| `code-review` | [code-review/SKILL.md](code-review/SKILL.md) | Reviewing diffs/PRs for defects, risks, and evidence-backed findings without auto-editing |
| `testing` | [testing/SKILL.md](testing/SKILL.md) | Designing or fixing deterministic regression tests |
| `documentation` | [documentation/SKILL.md](documentation/SKILL.md) | XML/docs-only passes that must not change behavior |
| `performance-engineering` | [performance-engineering/SKILL.md](performance-engineering/SKILL.md) | Hot-path, allocation, networking, or throughput work with evidence |
| `nntp-protocol` | [nntp-protocol/SKILL.md](nntp-protocol/SKILL.md) | Implementing or reviewing NNTP behavior against local RFCs, on any NNTP surface |
| `lifecycle-and-concurrency` | [lifecycle-and-concurrency/SKILL.md](lifecycle-and-concurrency/SKILL.md) | Startup/shutdown, cancellation, ownership, races, hosted services (both lifecycle stacks) |
| `configuration-and-security` | [configuration-and-security/SKILL.md](configuration-and-security/SKILL.md) | Options, validation, secrets, bind addresses, shared ACME/Cloudflare/RabbitMQ/NntpDB settings |
| `implementation-and-verification` | [implementation-and-verification/SKILL.md](implementation-and-verification/SKILL.md) | End-to-end feature/bugfix tasks from inspect → verify → report |

## Relation to core instructions

The core rule establishes identity, inspection-first discipline, and honesty about verification. Component rules hold each project's contracts. Skills add **focused procedures**. Prefer the core rule for every task; explicitly read skills for depth.

## Out of scope for this skill set

- Inventing CI pipelines
- Claiming 40+ Gbps (or any throughput target) without measured evidence
- Treating any component's settlement or acknowledgement contract (for example BackFiller Article Work ACK/NACK) as out of scope for this repository
