# OverviewDB ingestion

**Date:** 2026-12-24
**Status:** Single-copy local ingestion contract.

## Acknowledgement

A successful `OverviewPartition.IngestAsync` means:

1. Every non-duplicate expansion is durable on the local log.
2. Producer-sequence state is durable.
3. Exact duplicates were recognised.

The acknowledgement does not wait for another machine.

## Producer sequences

- A new producer must start at sequence 1.
- The next accepted batch must start at `last_seq + 1`.
- A gap is rejected.
- A regression, including a retry of an earlier range after a later range was accepted, is rejected.
- Sequence overflow is rejected.
- Retry of the last accepted range is idempotent when the encoded batch CRC matches.
- Retry of the last accepted range with a different payload is rejected.

Duplicate delivery is expected. Exact duplicates are recognised by `(group_id, Message-ID octets)`.

## Expansion and deduplication

One ingestion record becomes one log frame per distinct canonical newsgroup. Duplicate names inside one record are already rejected by the ingestion codec.

If `(group_id, Message-ID)` is already present, that expansion is not appended again. The fingerprint may select candidates; the full Message-ID octets decide identity.

## Live and historical records

Live and historical records use the same batch contract and the same local writer. Historical Date octets are preserved when Date mode is Raw. Live records use the canonical timestamp.

This work does not implement historical provider connectivity or the complete historical import workflow.

## Cancellation

- Cancellation before the batch is accepted leaves it unwritten.
- After acceptance, cancellation does not cancel the durable commit. The caller still observes the durable outcome.

## Backpressure

Each partition admits a bounded number of unfinished batches and encoded bytes. Additional producers wait. Backpressure is preferred to data loss.

## Group commit

Production defaults are `CommitIntervalMs = 5` and `MaxPendingRecords = 20000`. The partition writer owns linger. It opens the append log with a zero commit interval so one partition group produces one durable commit.

Lifecycle:

1. `IngestAsync` admits the batch against the pending-batch and pending-byte limits, then writes it to the writer queue.
2. The writer accepts the first queued batch and drains batches that are already queued.
3. If the group is still below `MaxPendingRecords` and `CommitInterval` is greater than zero, the writer starts one `CommitInterval` wait.
4. Further accepted batches may join while that fill loop remains open and the group is still below the close threshold.
5. The interval is not restarted or extended when another batch arrives. The wait starts after the first accept and the initial drain.
6. The writer then commits the group. Sequence checks and expansion run at commit time. Each successful batch is acknowledged only after the required durable state is persisted.

If `MaxPendingRecords` is 1, or `CommitInterval` is zero or negative, the writer commits without waiting.

`MaxPendingRecords` is a close threshold, not a hard cap. The writer adds a whole admitted submission while the group is still below the threshold. That submission can take the group past `MaxPendingRecords`.

If the linger wait completes, the writer closes the group. Batches that are already queued but not yet accepted do not join that closed group.

One group writes one prepare sidecar, appends every new expansion, performs one covering log flush, then persists producer-sequence state and the catalogue watermark once. Every successful batch in the group is acknowledged only after that durable commit.

The log writer still assigns `log_seq` locally. When the partition submits a group's appends together, those appends share one covering flush.

## Timing terms

These terms describe one group. They are not interchangeable.

- **Group-fill duration** is the time from first-batch acceptance until the writer closes the group.
- **Timer wait duration** is the linger wait inside that fill, when the group did not already reach the close threshold.
- **Durable commit duration** is the later persist of prepare, log, producer state, and catalogue watermark.
- **End-to-end ingestion latency** is the producer's `IngestAsync` elapsed time. For a linger-bound group it includes fill, commit, and queueing.

Measured platform linger, commit cost, and the operational recommendation are in [`OVERVIEWDB-LINGER.md`](OVERVIEWDB-LINGER.md). Those measurements used `MaxPendingRecords = 32`. That measurement setting is not the production default.

## Article numbering during ingestion

Before publication, ingested records are stored without article numbers. After `FinaliseAsync`, later records receive the next article number for their newsgroup in durable log order.
