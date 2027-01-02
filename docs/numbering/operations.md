# NumberingService operations

NumberingService is a .NET Generic Host worker. It uses the Common `ApplicationLifecycle` stack. Start the service only after MySQL, RabbitMQ, and Redis are reachable.

Production install, systemd, and Redis site override are in [deployment.md](deployment.md).

Allocator coordination is local SQLite under the NumberingService data directory. MySQL remains authoritative for `nntpgroups` and `nntpsharedconfig`.

**Deploy exactly one NumberingService host, on one local durable filesystem, with one authoritative data directory.** SQLite locking and `allocator.lock` fence a second process on that same directory. They do **not** fence a second host, a second data directory, or a network filesystem. A second NumberingService with an independent SQLite database can reuse article numbers. Network filesystems are not supported for `allocator.sqlite`.

## First startup

1. Provide `ConnectionStrings__NntpDB`.
2. Confirm `nntpgroups` and `nntpsharedconfig` exist. NumberingService creates `{DataDirectory}/allocator.sqlite` and `{DataDirectory}/membership.sqlite` if they are absent. It does not create `nntpgroups` rows. Allocator reservation and ownership state live in `allocator.sqlite`. Membership and replay identity live in `membership.sqlite`.
3. Confirm Redis is reachable at `Redis:Host`/`Redis:Port`. The shipped JSON host `198.18.0.70` is the development/lab endpoint. Site deployments must override `Redis:Host` and `Redis:Port` in JSON, with `Redis__Host__0` / `Redis__Port`, or with `VECTOR__REDIS__HOST__0` / `VECTOR__REDIS__PORT`.
4. Start `VectorNNTPD.NumberingService`. Add `--console` for console logs. Without `--console`, logs go to the file sink only.
5. Success is ownership acquisition, checkpoint recovery, topology declaration, consumer start, and a Healthy heartbeat.

Startup fails closed when:

- numbering options, logging options, or the bound `OverviewDbSimulator` section fail validation
- the checkpoint directory is unwritable
- the SQLite allocator database cannot be opened, has an unexpected schema version, or is incomplete
- MySQL is unreachable or `nntpgroups` cannot be read
- another instance still holds the process lock or an unexpired owner lease
- RabbitMQ cannot declare topology or start consumers

## Retired MySQL coordination tables

SQLite is the only NumberingService coordination authority. The previous MySQL tables `numbering_allocator_state`, `numbering_owner`, and `numbering_schema` have been retired. [retire-mysql-numbering-coordination.sql](retire-mysql-numbering-coordination.sql) is the historical drop script for those three tables. `--initialize-allocator-sqlite` is no longer implemented and fails closed if invoked. `nntpgroups` remains required.

Do not delete `allocator.sqlite`, `membership.sqlite`, or checkpoint files to “start clean” on a host that has already allocated numbers.

## Normal startup

The process:

1. Creates a bootstrap Serilog logger, builds the host, then writes a logging-initialized event.
2. Starts NntpDB, loads `nntpsharedconfig`, connects RabbitMQ and Redis.
3. Acquires `allocator.lock`, verifies SQLite schema version 1, takes ownership, and increments owner generation.
4. Loads SQLite allocator rows and checkpoint files. A trustworthy checkpoint resumes the cursor. An unprovable range is abandoned and allocation resumes at `reserved_high + 1`. If membership stores a higher article number than the recovered cursor, the cursor is raised so those exposed numbers are not reused.
5. Declares numbering topology, starts consumers, requests group snapshots, then publishes Healthy after recovery and readiness are complete.

Only one process may own allocation on that data directory. Owner generation is the fencing token for reservation and watermark writes.

## SQLite durability

`allocator.sqlite` uses WAL and `synchronous=FULL`. Reservation commits are durable before allocated numbers from the new range can become externally visible. `busy_timeout` is 5,000 ms. Article numbers and owner generations are stored as 8-byte big-endian BLOBs because SQLite INTEGER is signed.

`membership.sqlite` uses WAL and `synchronous=FULL`. Membership schema version 2 stores exact identities and durable `article_operations` completion remainders. A fresh allocation that reuses a completed producer identity and sequence starts a new remainder. Reuse of an incomplete producer identity and sequence for a different Message-ID is rejected; the original remainder and remaining memberships stay intact. Input acknowledgement follows membership publication, and callback acknowledgement follows the confirmation commit, so each membership commit is fsynced before that acknowledgement. A process crash and a power loss retain committed membership WAL pages. Startup rebuilds the Bloom filter from unexpired membership rows and restores the unsettled article count from incomplete `article_operations` before Healthy is advertised. WAL autocheckpoint copies committed pages into the main database; PASSIVE checkpointing does not shrink the WAL file length. Permanent retention does not scan the membership table every cleanup second: a full-table count is a long-lived reader and prevents checkpoint progress as the catalogue grows.

Reservation commits also update `{DataDirectory}/allocator.hwm`. On open, SQLite `reserved_high` must be at least the sidecar watermark for every recorded group. The sidecar is a rewind detector. It is not reconstructed from MySQL `count_high`.

Do not copy an active `allocator.sqlite` or `membership.sqlite` file by itself. WAL pages may hold committed reservations or memberships that are not yet in the main database file.

### Backup

```text
VectorNNTPD.NumberingService --backup-allocator --backup-destination <empty-directory>
```

The backup command:

1. Copies `checkpoints/` first.
2. Uses SQLite online backup to write a consistent `allocator.sqlite`, including committed WAL pages.
3. Uses SQLite online backup to write a consistent `membership.sqlite`, including committed WAL pages.
4. Verifies both snapshots, membership schema, and that every membership article number is within the matching group's `reserved_high`.
5. Writes `allocator.hwm` and `backup.manifest` from that snapshot.
6. Fails closed if a checkpoint record claims a reservation watermark ahead of the SQLite snapshot, or if the membership snapshot is inconsistent with allocator reservations.

A backup is incomplete without `allocator.sqlite`, `membership.sqlite`, and `backup.manifest`. Restore refuses an incomplete set. Do not copy an active `allocator.sqlite` or `membership.sqlite` file by itself.

The command can run while NumberingService is allocating. Checkpoint files copied before the SQLite snapshot may lag `reserved_high`. Recovery then abandons the unprovable range rather than reusing a number. `allocator.lock` is a process lock and is not part of the backup set.

Keep backups off the NumberingService data disk. Retain enough generations to recover from operator error. A backup is authoritative only when it is the latest known numbering state.

### Restore

Restore into a separate data directory:

```text
VectorNNTPD.NumberingService --restore-allocator --restore-source <backup-directory> --restore-destination <empty-or-older-directory>
```

Restore verifies allocator and membership SQLite integrity, schema versions, owner generation, reservation high-water marks, membership article numbers against those reservations, checkpoint consistency, the sidecar, and the backup manifest. It never invents `reserved_high` from `nntpgroups.count_high`.

- If the destination already records a higher `reserved_high` or sidecar watermark, restore fails closed.
- If the destination has no independent high-water evidence, restore fails closed unless the operator adds `--confirm-latest-backup` after confirming this is the latest known numbering backup.
- After restore, start NumberingService against the restored directory. Recovery rebuilds in-memory allocator state from `allocator.sqlite` and checkpoints, and rebuilds the Bloom filter from unexpired `membership.sqlite` rows. A missing or untrusted checkpoint abandons the unprovable range and resumes at `reserved_high + 1`.

Restoring an older backup after newer reservations may have been exposed is forbidden unless recency can be proved.

## Graceful shutdown

Stop the process with Ctrl+C or the host stop signal. NumberingService:

1. Stops accepting allocations.
2. Cancels consumers and drains work queues.
3. Flushes outbound batches and writes a final checkpoint set.
4. Releases ownership by expiring the lease for the matching instance and generation.
5. Publishes heartbeat `Unavailable`, or deletes `nntpd:numbering:hb` if that write fails.
6. Flushes Serilog (`Log.CloseAndFlushAsync`).

A stale release is rejected when instance or generation no longer matches. The next owner increments generation.

## Immediate restart

After a graceful stop, the lease is already expired, so the next start can take ownership immediately and increment generation.

After a crash, the process lock is released by the operating system. The previous lease remains until `LeaseSeconds` elapses. A start during that window fails with an ownership conflict. Wait for lease expiry, or confirm the previous process is gone, then start again.

## Crash recovery

On restart after a crash:

- SQLite `reserved_high` is the durable reservation high-water mark.
- Checkpoint files restore `NextArticle` and allocation counters only when the record matches group identity, `ReservedHigh`, and a contiguous cursor.
- If durable membership stores a higher article number than the recovered checkpoint, recovery raises the cursor to that membership high-water. A checkpoint that lags membership is not treated as proof that later numbers were never exposed.
- Corrupt partitions contribute no records. Recovery then abandons the unprovable remainder of that reservation.
- Article numbers that might have been exposed are never reused. Gaps are acceptable.
- Recovery fails closed when a membership article number exceeds `reserved_high`, or when membership exists for a group without a recovered reservation.

## Ownership conflicts

`NumberingService ownership is held by another instance` means either `allocator.lock` is held or the SQLite owner lease is still unexpired for a different instance. Do not delete the owner row. Wait for expiry, or stop the current owner gracefully.

Lease renewal failure stops allocation, marks ownership lost, and fails the runtime. The process does not continue allocating under a lost fence.

A second NumberingService on another machine is an unsupported deployment. Local SQLite cannot provide the previous MySQL cross-host fence.

## Checkpoint recovery

Checkpoint files:

```text
{application base}/{DataDirectory}/checkpoints/MANIFEST
{application base}/{DataDirectory}/checkpoints/part-000 ... part-255
```

`MANIFEST` is `NMKM` version 1 and stores the partition count. A missing or mismatched manifest makes every partition untrusted.

Checkpoint writes flush file contents and directory metadata to stable storage. On Windows this uses `FlushFileBuffers` with backup semantics. On Linux this opens the directory with `open(O_RDONLY|O_DIRECTORY)` and calls `fsync`.

## Host or disk failure

| Failure | Automatic recovery | Operator action |
|---|---|---|
| Process crash | Yes, after lease expiry if the previous process is gone. SQLite `reserved_high` and checkpoints recover without reusing exposed numbers. | Restart the single service. Wait `LeaseSeconds` after an unclean stop. |
| Host reboot | Yes, same as process crash, provided the local data directory is intact. | Confirm the data directory mounted and start the one service. |
| SQLite database corruption | No. Startup fails closed. | Restore the latest coordinated backup. Do not create an empty database. |
| Checkpoint corruption | Yes for allocation safety. Corrupt partitions are untrusted; unprovable ranges are abandoned. | Investigate disk health. Gaps are acceptable. |
| Complete disk loss | No. SQLite, sidecar, and checkpoints are gone. | Restore the latest backup with `--confirm-latest-backup`. If no trustworthy backup exists, keep the service stopped. |
| Restore from a backup that may be stale | No. Restore fails closed unless destination high-water evidence proves the backup is not a rewind, or the operator confirms it is the latest backup after disk loss. | Do not start allocation from an unproven older backup. |

If the local data directory is lost, both SQLite reservation state and checkpoints are gone. Do not recreate an empty allocator on that host if article numbers from the lost state may already have been exposed.

MySQL `nntpgroups.count_high` is an availability watermark, not a reservation watermark. It must not be used to invent a new `reserved_high`.

## SQLite and MySQL watermark consistency

SQLite is authoritative for `reserved_high`. Availability writes commit SQLite first, then update MySQL `nntpgroups.count_high` from `available_high` when availability evidence exists. The two stores are not one atomic transaction.

If the MySQL write fails after the SQLite commit, SQLite is not rolled back. The next successful availability write or startup recovery rewrites `count_high` from SQLite `available_high`. Repeated rewrites are idempotent. Catalogue unavailability does not lower SQLite reservation watermarks. No recovery path reads `count_high` to reconstruct `reserved_high`.

## RabbitMQ reconnection

NumberingService uses Common `RabbitMqService`. Connection replacement or a faulted consumer channel requests recovery. Recovery retires publisher-channel generations, settles outstanding confirms as uncertain, disposes consumers, redeclares topology, and starts consumers on the new connection generation. Input that cannot be settled is requeued.

Publisher-confirm timeout is 5,000 ms. Tombstone limit is 256. Uncertain publications are not treated as successful.

## Redis heartbeat inspection

```text
GET nntpd:numbering:hb
TTL nntpd:numbering:hb
```

The value is 42 bytes: magic `NMHB`, version 1, instance id, owner generation, readiness, accepting flag, Unix milliseconds, TTL seconds `2`.

The service publishes at least once per second. Producers treat a missing, expired, malformed, or unreadable heartbeat as Unavailable.

Readiness values: Starting, Healthy, Degraded, Unavailable, Stopping.

Healthy requires ownership, recovery, open RabbitMQ input and callback channels, a writable checkpoint directory, a callback backlog below the configured limit, a healthy membership store, and no reservation-blocked or exhausted active group. A membership insert I/O failure marks the membership store unhealthy. The next readiness evaluation then leaves Healthy.

## Membership retention and replay

Membership identity is the exact `(newsgroup, Message-ID)` octet pair. Production `IdentityRetention` is `00:00:00`, which retains every committed identity. A live hit returns the original article number. NumberingService is the sole allocation and membership authority.

Replay is unbounded: Numbering RabbitMQ queues have no `x-message-ttl`; Transit journal work retries until OverviewDB catalogue confirmation; OverviewDB catalogue memberships have no matching expiry. Finite membership expiry can allocate a different article number for an identity that catalogue state or outstanding work still relies on. HistoryDB remains independent and is not the numbering authority.

Permanent retention is therefore required while the catalogue and outstanding work can still reference the original allocation.

Local measurement stored about 450–488 bytes per identity. The 480-byte figure is an estimate. At that estimate:

| Unique identities/sec | Population after 1 day | Estimated `membership.sqlite` | Bloom 512 MiB | Estimated rebuild at 420,000 ids/sec |
|---|---|---|---|---|
| 100 | 8.64 million | 3.9 GiB | shipped | 21 s |
| 1,000 | 86.4 million | 38.6 GiB | shipped | 206 s |
| 8,000 | 691.2 million | 309 GiB | shipped FPR rises | 1,646 s |

Permanent retention replaces the daily window with catalogue lifetime. One year at 100 unique identities/sec is about 3.15 billion identities and about 1.4 TiB at 480 bytes. That exceeds a practical single-host SQLite membership database, the shipped 180-second start timeout, and the 512 MiB Bloom budget. Backup size tracks the membership database plus allocator and checkpoints. WAL can add extra space until checkpoint. Keep a disk reserve at least as large as the live membership database. A single local SQLite membership database becomes operationally impractical when retained identities push rebuild past `TimeoutStartSec`, Bloom false positives dominate lookups, or backup duration exceeds the maintenance window. Solving that requires an explicit architecture decision. This service does not introduce a distributed membership store.

## Membership disk and SQLite failure

On an isolated full filesystem, membership insertion failed closed, the store became unhealthy, later allocation returned unsettled, and cleanup and Bloom rebuild also failed. After space returned, restart replayed the originally committed article number. A membership database that cannot be opened for write fails closed on startup. `membership.sqlite` uses WAL and `synchronous=FULL`; a process crash retains committed membership WAL pages, and a successful commit is fsynced before acknowledgement. MembershipStore leaves SQLite `wal_autocheckpoint` at the default 1000 frames and does not issue a checkpoint on the allocation path. PASSIVE checkpointing copies committed frames into the main database and does not truncate the WAL file, so a constant WAL file length is not by itself evidence that checkpointing has stalled. Dispose runs `PRAGMA wal_checkpoint(TRUNCATE)`. An isolated copy of the main database file without the WAL is not a valid recovery source while WAL pages still hold committed rows. Recovery does not invent a missing membership.

`--backup-allocator` includes `membership.sqlite`. Restore of allocator state without the matching membership database is refused.

## Observability

NumberingService exports membership, allocation, publication, callback, heartbeat, reservation, checkpoint, and readiness metrics through the same MySQL `prometheusurl` Pushgateway convention used by BackFiller and Storage. Exported series include retained membership count, membership and allocator database/WAL size, data-volume free space, Bloom memory and completeness, Bloom positives/negatives/false-positive candidates, SQLite lookups, duplicate hits, membership inserts, cleanup rows and failures, rebuild duration and result, membership store health, ownership, allocator recovery, RabbitMQ readiness, allocation readiness, checkpoint writability, accepting-batches, heartbeat publication success and failure, input ACK, input NACK with requeue, malformed input reject without requeue, allocation request/fresh/reuse/unsettled/reject/failure, publication success and failure, callback ACK, callback NACK with requeue, callback NACK without requeue, callback apply/confirm/unmatched/backlog, reservation remaining/blocked/exhausted capacity, outstanding publisher confirms, queue depths, process memory, article operations received/completed/failed/rejected, inflight and unsettled article operations, rolling completed and received operations/sec, and duration histograms for allocation, reservation, publication wait, membership lookup/insert, callback apply, callback-queue wait, checkpoint, input-queue wait, linger, and allocation-to-confirm. `numbering_input_acks_total` counts input deliveries acknowledged after NMRB/NMOB publication settlement. `numbering_input_nacks_total` counts input deliveries NACKed with requeue after a retryable allocation, persist, publication, ownership, or callback-stall failure. `numbering_dead_letters_total` counts malformed input envelopes rejected without requeue and routed to `numbering.dlq`. `numbering_callback_acks_total` counts callback deliveries acknowledged after durable confirmation apply. `numbering_callback_nack_requeues_total` counts callback deliveries NACKed with requeue after apply or settlement failure. `numbering_callback_nack_no_requeues_total` counts invalid callback envelopes NACKed without requeue. `numbering_callback_nacks_total` is the sum of those two callback NACK outcomes. Metric labels are limited to `instance` and histogram `le`. They do not include Message-ID, newsgroup, or producer identity. Filesystem sizes are sampled by the exporter, not on membership insert. The Redis heartbeat remains the producer admission signal: missing, expired, malformed, or non-Healthy heartbeat fails closed. Input ACK is counted after NMRB/NMOB publication settlement and is not catalogue confirmation. A completed article operation is one decoded NMIB record whose allocated memberships have all received a first matching catalogue confirmation. Durable `article_operations` state in `membership.sqlite` is authoritative for that remainder, including after process restart. `numbering_operations_completed_total` counts that boundary once. `numbering_callbacks_confirmed_total` still counts matching callbacks, including redelivery of an already confirmed identity. Stage rates such as allocation, membership insert, publication confirm, and callback confirmation are derived with Prometheus `rate()` from the existing cumulative counters. Rolling `numbering_operations_completed_per_second` and `numbering_operations_received_per_second` are sampled from those cumulative counters. The five-second exporter period is the intended sampling cadence. Each rate divides the counter delta by the actual monotonic elapsed time between samples, so a delayed sample does not inflate throughput. The first sample, a non-positive elapsed interval, or a counter reset reports zero.

Startup Bloom rebuild is included in `TimeoutStartSec`. At the measured rebuild rate of about 420,000 identities/sec, 86 million retained identities need about 206 seconds and exceed the shipped 180-second start timeout.

## Diagnosing startup failures

| Symptom | Check |
|---|---|
| Configuration validation failure | Numbering JSON required limits, logging section, Redis host |
| Ownership conflict | `allocator.lock` and the SQLite `numbering_owner` lease |
| Checkpoint directory unwritable | Application-local `numbering/checkpoints` permissions |
| SQLite open or schema failure | `{DataDirectory}/allocator.sqlite` and `{DataDirectory}/membership.sqlite` permissions, corruption, and schema version |
| Linux `DllNotFoundException` for `e_sqlite3` | `libe_sqlite3.so` installed beside the Native AOT executable |
| RabbitMQ not ready | `nntpsharedconfig` or the dedicated override variables |
| Redis heartbeat absent | Redis connectivity and `NumberingHeartbeat` logs |
| Logging did not initialise | `Numbering:Logging:File:LogDir` and write permission on the log directory |

Never log the MySQL connection string, RabbitMQ password, or dedicated override password.

## Log locations and archives

Default directory: `{application base}/logs`.

- Active file: `VectorNNTPD.NumberingService-yyyyMMdd.log`
- Completed day: `VectorNNTPD.NumberingService-yyyyMMdd.log.gz`
- Retention: `Numbering:Logging:LogRetentionDays` daily files

If compression of a completed day fails, the active file continues to receive events. Compression failure is reported through Serilog self-log / failure listener behaviour in Common `GzipRollingFileSink`; it does not stop the process.

High-throughput allocation and publication paths log at Debug. Information logs cover lifecycle, ownership, topology, recovery, heartbeat transitions, and shutdown.
