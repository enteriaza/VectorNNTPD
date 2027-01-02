# NumberingService configuration

Entry-assembly JSON is `VectorNNTPD.NumberingService.json`, loaded from the application base directory. Environment variables use the `VECTOR__` prefix through Common `AddVectorEnvironmentVariables`, plus `ConnectionStrings__NntpDB`.

RabbitMQ connectivity is **not** taken from this JSON. It is published from MySQL `nntpsharedconfig`. An optional dedicated development broker can override that snapshot when `VECTORNNTP_NUMBERING_RABBITMQ_HOST` and its companion variables are set. Credentials are never logged.

Heartbeat interval, TTL, Redis key, and NMHB version are codec constants and cannot be changed from JSON.

## Numbering section

| Setting | Purpose | Default | Units | Valid range | Operational consequence |
|---|---|---|---|---|---|
| `DataDirectory` | Local numbering data root. Allocator SQLite lives at `{DataDirectory}/allocator.sqlite`. Membership SQLite lives at `{DataDirectory}/membership.sqlite`. The process lock is `{DataDirectory}/allocator.lock`. The reservation sidecar is `{DataDirectory}/allocator.hwm`. Checkpoints live under `{DataDirectory}/checkpoints`. | `numbering` | Relative path | Must resolve inside the application base through Common `ApplicationLocalPath` | Unwritable directory fails startup. The directory must be on a local durable filesystem owned by the service user. |
| `RangeSizeOrdinary` | Reservation size for a quiet group. | `10000` | Article numbers | `>= 1` and `<= RangeSizeModerate` | First allocation of a group waits for this reservation. |
| `RangeSizeModerate` | Reservation size after moderate activity. | `25000` | Article numbers | `>= RangeSizeOrdinary` | Larger reservations reduce durable reservation frequency. |
| `RangeSizeBusy` | Reservation size after busy activity. | `50000` | Article numbers | `>= RangeSizeModerate` | Same as above. |
| `RangeSizeVeryBusy` | Reservation size after very busy activity. | `100000` | Article numbers | `>= RangeSizeBusy` | Same as above. |
| `RangeReplenishThreshold` | Remaining numbers that start asynchronous replenishment. | `2000` | Article numbers | `>= 1` and `< RangeSizeOrdinary` | Too high wastes reserved range; too low risks exhaustion pauses. |
| `AllocatorPartitionCount` | In-memory allocator partition count. | `256` | Partitions | `1..4096` | One group stays serial; different partitions allocate concurrently. |
| `CheckpointPartitionCount` | Checkpoint file partition count. | `256` | Partitions | `1..4096` | Must match the on-disk `MANIFEST`. Mismatch treats every partition as untrusted. |
| `CheckpointIntervalMs` | Interval between durable checkpoint flushes of every active group. | `1000` | Milliseconds | `>= 1` | Shorter intervals shrink the crash-loss window and increase disk I/O. |
| `CheckpointCompactionIntervalMs` | Interval between partition compaction. | `10000` | Milliseconds | `>= 1` | Compaction rewrites each partition to the latest record per group. |
| `IdentityRetention` | Membership-index retention window. Independent of Redis HistoryDB. | `00:00:00` | `TimeSpan` | `00:00:00` | Zero retains every committed identity for the lifetime of the OverviewDB catalogue. Finite expiry is rejected because replay, journal retry, and catalogue membership have no proven bound. Local measurement stored about 480 bytes per identity. See [operations.md](operations.md#membership-retention-and-replay). |
| `BloomFilterMemoryBytes` | Fixed Bloom-filter memory budget. | `536870912` | Bytes | `>= 8` and small enough to allocate as a 64-bit-word bit array | The filter does not grow with identity count. A positive is verified in SQLite. With the shipped 1% probe count, 512 MiB is expected to produce about 1.7% false positives at 500 million identities and about 22% at 1 billion. Defaults were not changed by that calculation. |
| `BloomFilterFalsePositiveRate` | Target Bloom false-positive probability. | `0.01` | Probability | `> 0` and `< 1` | The implementation uses this value only to choose the hash count. It does not resize the filter from population. |
| `MembershipCleanupBatchSize` | Maximum membership rows deleted by one expiry batch. | `10000` | Rows | `>= 1` | Cleanup is incremental and does not load identities into memory. Deletion does not by itself return file space to the filesystem. |
| `Prefetch` | RabbitMQ consumer prefetch for input and callback queues. | `256` | Messages | `>= 1` | Caps unacked deliveries. |
| `PublishConfirmWindow` | Outstanding confirms per publisher session. | `64` | Confirms | `1..128` | Larger windows increase concurrency and broker confirm pressure. |
| `PublishConfirmTimeout` | Time after which an unconfirmed publish becomes uncertain. | required; shipped `00:00:05` | `TimeSpan` | `> 0` | Approved operational value is 5,000 ms. |
| `PublicationTombstoneLimit` | Tombstones retained on one live publisher-channel generation. | required; shipped `256` | Tombstones | `>= 1` | Approved operational value is 256. Reaching the bound retires the channel. |
| `MaxInFlight` | Input-queue bound used with prefetch. | `1024` | Batches | `>= 1` | Input workers wait when the bounded channel is full. |
| `MaxNmibBodyBytes` | Maximum inbound NMIB body size. | required; shipped `2097152` | Bytes | at least batch header + CRC | Oversized or truncated frames are rejected. |
| `MaxNmobBodyBytes` | Maximum outbound NMOB body size and outbound batch byte cap. | required; shipped `2097152` | Bytes | at least batch header + CRC | Caps membership batch size. |
| `MaxNmcbBodyBytes` | Maximum inbound NMCB body size. | required; shipped `2097152` | Bytes | at least batch header + CRC | Oversized callbacks are not applied. |
| `MaxBatchRecords` | Maximum records in one outbound NMRB or NMOB batch. | `2048` | Records | `>= 1` | Full batches publish immediately. |
| `BatchLingerMs` | Linger before a partial outbound batch is published. | `2` | Milliseconds | `>= 0` | `0` publishes as soon as a record is queued. |
| `CallbackBacklogLimit` | Callback deliveries that pause new input. | `100000` | Deliveries | `>= 1` | Input is requeued while the backlog is above the limit. |
| `LeaseSeconds` | Owner lease duration. Renewal runs every `LeaseSeconds / 3`. | `15` | Seconds | `>= 1` | Lost renewal stops allocation and marks ownership lost. |
| `GracefulShutdownTimeout` | Common lifecycle shutdown bound. | `00:00:30` | `TimeSpan` | host lifecycle | Stop that exceeds the timeout is a shutdown failure. |
| `StartupTimeout` | Optional Common lifecycle startup bound. | unset | `TimeSpan` | unset, or a positive bound when set | Absent means the lifecycle default. |
| `StopHostOnUnexpectedServiceTermination` | Stop the Generic Host if an `IApplicationService` ends unexpectedly. | `true` | Boolean | `true`/`false` | Matches Storage/Reader/Transit Common lifecycle behaviour. |
| `Logging` | Common host logging section. See below. | shipped defaults | mixed | `HostLoggingValidation` | Invalid logging configuration fails startup. |

`ApplicationName` is not a JSON setting. Runtime uses the entry-assembly name.

## Numbering:Logging

These keys match the Common host logging engine used by Storage and OverviewDB. Sink construction is code-owned. A `Serilog` JSON section is not read.

| Setting | Purpose | Default | Units | Valid range |
|---|---|---|---|---|
| `LogLevel` | Serilog minimum for enabled targets. | `Information` | Level name | `Verbose`, `Debug`, `Information`, `Warning`, `Error`, `Fatal` |
| `LogRetentionDays` | Daily file retention. | `14` | Days | `1..3650` |
| `Json` | JSON formatter on text-capable sinks. | `false` | Boolean | `true`/`false` |
| `File:Enabled` | Rolling gzip file sink. | `true` | Boolean | `true`/`false` |
| `File:LogDir` | Log directory. Relative paths use `ApplicationLocalPath` against the binary directory. | `logs` | Path | Required when file logging is enabled |
| `RabbitMQ:Enabled` | Optional publish through existing `IRabbitMqService`. | `false` | Boolean | `true`/`false` |
| `RabbitMQ:Exchange` | Log exchange when RabbitMQ logging is enabled. | `logs` | Name | Required when enabled |
| `RabbitMQ:RoutingKey` | Log routing key. | shipped `numbering` | Name | Required when enabled |
| `Syslog:Enabled` | Optional syslog sink. | `false` | Boolean | `true`/`false` |
| `Syslog:Host` | Syslog host. | empty | Host | Required when enabled |
| `Syslog:Port` | Syslog port. | `514` | Port | Required when enabled |
| `Syslog:Protocol` | Syslog transport. | `Udp` | Name | `Udp` or `Tcp` when enabled |

File logs roll daily as `{LogDir}/VectorNNTPD.NumberingService-yyyyMMdd.log`. Completed days are gzip-compressed. The active file is never compressed. Console logging is off unless the process starts with `--console`.

## OverviewDbSimulator section

Used only by `--overviewdb-simulator`. These settings do not change NumberingService allocation. The current host still binds and validates this section during normal NumberingService startup, so the shipped JSON keeps the section present.

| Setting | Purpose | Default | Units | Valid range |
|---|---|---|---|---|
| `DataDirectory` | Simulator durable store root. | `overviewdb-simulator` | Relative path | Must resolve inside the application base |
| `MaxConcurrentProcessing` | Concurrent NMOB processing bound. | `32` | Tasks | `>= 1` |
| `CommitDelayMs` | Simulated commit delay. | `0` | Milliseconds | `>= 0` |
| `CallbackDelayMs` | Delay after commit before callback publication. | `0` | Milliseconds | `>= 0` |
| `FailBeforeCommit` | Fault injection before simulated commit. | `false` | Boolean | `true`/`false` |
| `FailAfterCommitBeforeCallback` | Fault injection after commit and before callback publish. | `false` | Boolean | `true`/`false` |
| `PublishConfirmTimeout` | Callback confirm timeout. | required; shipped `00:00:05` | `TimeSpan` | `> 0` |
| `PublicationTombstoneLimit` | Callback publisher tombstone bound. | required; shipped `256` | Tombstones | `>= 1` |
| `Prefetch` | Simulator consumer prefetch. | `256` | Messages | `>= 1` |
| `MaxNmobBodyBytes` | Maximum inbound NMOB body. | required; shipped `2097152` | Bytes | at least batch header + CRC |
| `MaxNmcbBodyBytes` | Maximum outbound NMCB body. | required; shipped `2097152` | Bytes | at least batch header + CRC |
| `BatchLingerMs` | Callback linger. | `2` | Milliseconds | `>= 0` |
| `MaxBatchRecords` | Maximum callback records in one batch. | `2048` | Records | `>= 1` |

## Redis, MySQL, and RabbitMQ

| Source | Setting | Notes |
|---|---|---|
| JSON `Redis:Host` / `Redis:Port` | Redis endpoint for the heartbeat. Shipped host `198.18.0.70` is the development/lab endpoint used by Reader and Transit JSON, not a production site address. | Override in the deployed JSON, or with environment `Redis__Host__0` / `Redis__Port`. Common also accepts `VECTOR__REDIS__HOST__0` and `VECTOR__REDIS__PORT`. Heartbeat key and timing are not configured here. |
| `ConnectionStrings__NntpDB` | MySQL connection string for `nntpgroups` and `nntpsharedconfig`. | Required. Never log the value. Allocator reservation and ownership state live in local SQLite, not MySQL. |
| MySQL `nntpsharedconfig` | RabbitMQ hosts, port, TLS, vhost, credentials, optional Management URL. | Authoritative unless the dedicated Numbering RabbitMQ override is set. |
| `VECTORNNTP_NUMBERING_RABBITMQ_*` | Optional dedicated development broker. | Host, port, vhost, user, and password are required together. Password is never logged. |

## Removed settings

`CheckpointStride` and `MaxNmrbBodyBytes` are absent. Checkpoint flushes write every active group on `CheckpointIntervalMs`. NMRB encoding is bounded by `MaxBatchRecords` and `BatchLingerMs`; NumberingService does not decode NMRB.
