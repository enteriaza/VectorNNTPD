---
name: performance-engineering
description: >-
  Engineers and reviews high-performance .NET networking code in every VectorNNTPD project with
  evidence-based measurement of allocations, throughput, latency, and resource
  lifetime. Use when optimizing hot paths, profiling, benchmarking, reducing
  allocations, or reviewing performance-sensitive networking changes.
---

# Performance engineering

## Purpose

Improve real workload performance without sacrificing correctness or operational safety.

## When to use

- Hot-path / networking / buffering changes
- Allocation or GC concerns under load
- Benchmark or profiling tasks
- Performance reviews of diffs

## Mandatory workflow

1. State the **actual objective and workload** (what is being optimized, for whom).
2. Inspect the full data-flow hot path before changing it.
3. Establish a reproducible baseline when measurements exist or can be run.
4. Change one meaningful factor at a time where practical.
5. Preserve protocol correctness, lifecycle, cancellation, disposal, and backpressure.
6. Distinguish **measured results** from **hypotheses**.
7. Report methodology, workload, environment, and numbers actually obtained.

## Consider

- Allocations, copies, boxing, closures, LINQ, temporary collections
- Buffering, pooling ownership, LOH, retained growth vs transient pressure
- Backpressure and bounded queues — do not remove them to inflate throughput
- Async overhead, task fan-out, lock contention, syscalls
- Throughput, latency (median + tails), CPU per work unit, memory, error rate under sustained load
- Network attribution: app CPU vs TCP/TLS vs remote limits vs RTT

## Project constraints

- Every service is performance-sensitive, and the Common transport is on every listener's path. **Do not claim** any throughput target without evidence from this environment. There is no in-repo benchmark project and no `TransitPublisherTests` baseline. `PERFORMANCE.md` is historical evidence for specific machines and dates (much of it from the predecessor NNTPD tree); Storage `*Bench*` tests and Reader/Transit `VECTORNNTP_*` diagnostics are opt-in local harnesses. See `.cursor/rules/performance-standards.mdc`.
- Protocol data stays bytes (`docs/architecture.md` § Byte-Oriented Protocol Data Plane). That is a **representation** rule first; allocation and encode savings are consequences. Do not treat “measure fewer allocations” as a license to keep `bytes → string → bytes` in the data plane.
- Hot-path logging uses source-generated methods (`docs/architecture.md` § Source-Generated Structured Logging). Do not construct expensive logging arguments (including protocol-byte `GetString`) before `IsEnabled` is false.
- No established allocation budget in-repo ⇒ do not invent one; measure first.
- Preserve each component's settlement contract and resource bounds. Do not remove them to inflate throughput. Examples: BackFiller Article Work settlement and bounded session establishment (`BackFillerNntpOptions.MaxConcurrentSessionEstablishments`, per-provider `MaxSessions`); Storage `SpoolPersistence:MaxQueuedBytes`, `Listener:MaxActiveConnections`, and the meaning of TAKETHIS `239`; Reader/Transit `TransitQueueMemoryLimit`.

## Avoid

- Speculative micro-optimizations without path/frequency evidence
- Unbounded queues, buffers, tasks, or connection creation
- Unsafe pooling (use-after-return, double-return)
- Blocking waits on high-concurrency paths
- Optimizing production to satisfy an unrealistic harness
- Trading correctness for a prettier number

## Report

- Objective and workload
- Baseline vs after (or “not measured”)
- Correctness/lifecycle impact
- Residual risks and next measurement steps

## Validation checklist

- [ ] Objective/workload stated
- [ ] Hot path understood
- [ ] Hypotheses labeled vs measured
- [ ] Correctness and shutdown preserved
- [ ] No unverified throughput claims
