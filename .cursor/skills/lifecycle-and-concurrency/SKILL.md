---
name: lifecycle-and-concurrency
description: >-
  Protects VectorNNTPD application lifecycle, service orchestration, cancellation,
  disposal, and concurrency safety in every service: BackFiller's ApplicationServiceManager
  and the Common ApplicationLifecycle stack used by Storage, Reader, and Transit.
  Use when changing startup/shutdown, IApplicationService, hosted services, systemd
  notify/watchdog, async ownership, or diagnosing races, abandoned tasks, or shutdown bugs.
---

# Lifecycle and concurrency

## Purpose

Keep startup, running, and shutdown correct under concurrency and failure in every service.

## When to use

- Changes to either lifecycle stack, hosted services, or systemd integration
- Cancellation, disposal, or concurrent stop/start work
- Lifecycle or concurrency bugs and their tests

## Two lifecycle stacks

Identify which one the code uses before changing it. Do not carry one stack's guarantees to the other.

| | BackFiller | Storage, Reader, Transit |
|---|---|---|
| Manager | `VectorNNTPD.BackFillerService.Core.ApplicationServiceManager` | `VectorNNTPD.Common.Core.ApplicationLifecycle` / `ApplicationServiceManager` (`ApplicationState`) |
| Generic Host adapter | `BackFillerApplicationHostedService` | `StorageServerHostedService`; `NntpdHostedService` + `NntpdHostLifetime` |
| systemd | `SystemdLifecycleNotifier` (READY once after `ApplicationStarted`), `SystemdWatchdogService`, `BackFillerApplicationHealth` | per-host `SystemdLifecycleNotifier` (READY once on `ApplicationState.Running`; startup failure never reports ready), per-host `ApplicationHealth` |
| Docs | `docs/architecture.md` § Host lifecycle, `docs/systemd.md` | `docs/storage.md` § Startup order / systemd, `docs/systemd.md`, `docs/nntpd-reader-transit.md` |

Do **not** invent readiness or ordering guarantees. Prefer verified code comments and tests.

## Mandatory workflow

1. Identify the stack and restate the lifecycle contract under change (states, ordering, idempotency).
2. Trace ownership of tasks, CTS, sockets/streams, files, and disposables.
3. Map cancellation: who owns the token; expected vs exceptional cancel.
4. Check concurrent stop/dispose/start interactions.
5. Ensure exceptions on background work are observed and classified.
6. Add deterministic lifecycle regression tests (see `testing` skill) in the owning test project; for a Common lifecycle change, also in each consuming service's tests where the behaviour is observable.
7. Run relevant tests; report exact results.

## Invariants to verify (when present in code)

- Valid state transitions only; invalid transitions throw as documented
- Services start in registration order and stop in reverse order
- Startup failure rolls back partially started services
- Repeated stop is safe (await in-flight stop)
- Concurrent lifecycle ops are serialized where the implementation requires it
- systemd `READY=1` is sent at most once per process, from the stack's documented trigger
- Unexpected service termination stops the host where configured (BackFiller: unexpected `IApplicationService.Execution` completion marks `BackFillerApplicationHealth` unhealthy and calls `IHostApplicationLifetime.StopApplication`; Storage and Reader/Transit: `StopHostOnUnexpectedServiceTermination`)
- No custom competing SIGTERM/SIGINT handlers unless architecture changes intentionally

## Component shutdown models to preserve

- **BackFiller**: Article Work drain and settlement (`DrainQueuedWork`, `FinishActiveArticles`, NACK requeue on cancellation).
- **Storage**: advertisement stops first, then the NNTP listener drains before `AcceptedArticleWorker` stops; best-effort Draining announcement within 2 s.
- **Reader / Transit**: `NntpdServiceCollectionExtensions` registers NntpDB, shared config, Cloudflare, Redis, RabbitMQ, catalogues, history, and ingestion services before the plain and TLS listeners, so reverse-order stop closes the listeners before the services their sessions depend on. Keep new services in that dependency order.

Do not replace one component's drain model with another's.

## Avoid

- Blocking waits / sleeps to “wait for shutdown”
- Fire-and-forget without observation
- Assuming DI construction order equals readiness
- Premature dispose of resources still used by async work
- Changing a Common lifecycle type without checking Storage, Reader, and Transit

## Validation checklist

- [ ] Stack identified; contract traced in real lifecycle types
- [ ] Ownership and cancellation paths explicit
- [ ] Concurrent stop/dispose considered
- [ ] Background exceptions observed
- [ ] Deterministic tests added/updated and run
- [ ] No invented lifecycle guarantees in docs/comments
