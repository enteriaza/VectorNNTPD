# OverviewDB D2 — Placement catalogue and allocation authority

**Date:** 2026-12-24
**Status:** Implemented on the accepted D0 baseline after D1. D3 multi-group publication and D4 publisher-journal redesign are recorded separately.

This document records the D2 placement catalogue, grant authority, and generation fencing implemented in `VectorNNTPD.OverviewDbService`. It does not change accepted D0 decisions.

## Authority

The MySQL primary is the placement and grant authority. Catalogue writes and fencing reads use that primary. Last-known-good ownership caches are forbidden. The existing `OverviewDbSharedConfigurationService` last-known-good snapshot remains limited to RabbitMQ connectivity.

There is no replication, replica promotion, Raft, etcd, or other consensus service.

## Schema

Operator DDL is [`../schema/overviewdb-placement-catalogue.sql`](../schema/overviewdb-placement-catalogue.sql). Schema version 2 adds `overviewdb_partitions.drain_state` and `overviewdb_producer_streams`. Schema version 3 adds `overviewdb_partition_allocator` and `overviewdb_tail_successors` for replacement-tail identity and idempotent publication. D6 Stage 3 raised the required schema version to 4 and added the locator shard map. D6 Stage 7 raised the required schema version to 5 and added durable locator-shard movement state. Current startup verifies `overviewdb_schema.schema_version = 5` and fails closed on a missing or unsupported version. The process does not apply migrations.

| Entity | Identity | Notes |
|---|---|---|
| Server | `server_id` 1–255 | Independent of partition identity. One server may host many partitions. |
| Logical newsgroup | `newsgroup_id` | Owns `tail_partition_id`, `next_unallocated`, and `grant_size`. |
| Partition | `partition_id` | Belongs to one newsgroup. Records owner, generation, state, interval, and current grant. |
| Grant | `grant_id` | Inclusive `[grant_low, grant_high]` issued to one partition at one generation. |

`BIGINT UNSIGNED` stores article numbers, grants, generations, partition identities, and watermarks. Live verification on MySQL 8.0.41 with MySqlConnector 3.0.0 showed that `CAST(... AS UNSIGNED)` and `BIGINT UNSIGNED` columns round-trip as CLR `ulong`, including `long.MaxValue + 1` and `ulong.MaxValue`. Signed `long` mapping is not used.

## Grants

The writable tail is the allocation authority for its newsgroup. MySQL issues contiguous blocks.

- A grant is reused after a lost response or restart while `next_article_number` remains inside the current grant.
- Unused numbers may become gaps. They are never reissued.
- `next_unallocated = 0` with `allocation_exhausted = 1` means the unsigned range is exhausted.
- Concurrent grant requests serialize on the newsgroup and partition rows. Unique `(newsgroup_id, grant_low)` prevents overlapping grants.

D2 issues further grants on the same tail. A sealed partition may consume only its remaining grant and never receives a newly issued grant. After drain completion, replacement-tail publication issues the replacement's initial grant from the same authority. That grant is contiguous with `next_unallocated`, associated with the new partition and generation 1, and durable in the same transaction that marks the replacement Open.

## Fencing

Accepted Decision 4 is implemented as follows:

1. Catalogue writes and fencing reads use the MySQL primary.
2. Durable ingest acquires a primary `GET_LOCK` for the partition, then re-reads live owner, generation, and writable state. An Open partition requires the frozen generation. A Sealed partition may drain only an already assigned producer sequence and adopts the post-seal generation for fencing. The lock is held until the local durable append completes. Ownership transitions and producer-sequence assignment acquire the same named lock and therefore wait for an in-flight append.
3. Catalogue unavailability rejects writes. There is no last-known-good ownership cache.
4. Copy-then-switch pause is represented by the named fence: generation cannot increment while an append holds the fence. Full copy-then-switch movement remains later work.
5. A destination cannot open or append until it is the recorded owner at the new generation.

A check followed by an unlocked append would be racy. The named fence closes that race because the generation transition cannot commit until the append fence is released.

`GET_LOCK` is connection-scoped and is held only across one durable append. It serialises appends and generation switches. It is not a process lease. Two processes that share the same `OverviewDb:ServerId` and generation can both pass the live catalogue owner check.

## Process writer ownership

Only one process may open a given partition directory as an active writer. Server identity is not process identity.

Before log recovery or sidecar mutation, open acquires an exclusive operating-system lock on a stable `writer.ovlk` file in the partition directory. The log directory takes the same lock on `log/writer.ovlk` so a log opened without the partition is also exclusive. The lock file is created if absent and is not deleted on shutdown. The lock is held until the partition or log is disposed. Process termination closes the handle and releases the lock.

A second process that cannot take the lock fails closed and does not recover, truncate, or append the partition log. Different partition directories lock independently.

This process exclusion complements the MySQL generation fence. It does not replace it. Durable ingest still:

1. Confirms the local process writer lock is held.
2. Acquires the MySQL primary named fence.
3. Re-reads live owner, generation, and Open or Sealed-draining state.
4. Performs the local durable append while holding the fence.
5. Confirms the fencing connection still holds the named lock.
6. Releases the fence.

A lost writer lock, a lost fencing connection, an unreadable catalogue, a stale owner or generation, a completed drain, or a Sealed partition that is asked to accept a sequence that was not assigned before seal rejects the append. Acknowledgement is not issued after an uncertain fence.

Windows exclusive opens use mandatory share modes. Linux uses exclusive `flock` through .NET `FileShare.None`. Partition directories are assumed to live on a local filesystem that honours those locks. Operators must not delete `writer.ovlk` while a writer may still be alive.

Local D1 serving indexes remain the local lookup path. D1 unit tests that open a partition without a placement catalogue keep local numbering. Those local opens still take the process writer lock.

## Failure behaviour

| Event | Result |
|---|---|
| MySQL unavailable at startup | Catalogue service fails. The host does not reach Running. |
| MySQL unavailable during grant or append validation | The write fails closed. |
| Connection loss after grant commit | Retry returns the committed grant. `next_unallocated` is not rewound. |
| Crash after grant issuance | Restart reloads the current grant. Unused numbers stay on that grant. |
| Generation or owner change | Stale generation or non-owner is rejected. The destination is not writable before the recorded transition. |
| Second process opens the same partition directory | Exclusive writer lock acquisition fails. The second process does not recover or modify the log. |
| Writer process exits or crashes | The operating system releases the writer lock. A replacement process may recover after it acquires the lock. |
| MySQL fencing connection lost during append | The named lock is released by MySQL. Fence confirmation fails. The append is not acknowledged. |
| Schema version mismatch | Startup fails closed. |

## Out of scope

Replacement Open tail publication is part of accepted Decision 3 and is recorded in [`OVERVIEWDB-D0-DECISION-REGISTER.md`](OVERVIEWDB-D0-DECISION-REGISTER.md). D6 locator, D9 partition movement, and later Reader aggregation are not implemented. Earlier D2 text named partition movement as D7. The current roadmap assigns that work to D9. D3 multi-group publication is documented in [`OVERVIEWDB-D3-MULTI-GROUP-PUBLICATION.md`](OVERVIEWDB-D3-MULTI-GROUP-PUBLICATION.md). D4 publisher-journal redesign is documented in [`OVERVIEWDB-D4-PUBLISHER-JOURNAL.md`](OVERVIEWDB-D4-PUBLISHER-JOURNAL.md).
