# VectorNNTPD.Common configuration

Applications bind these options. The library validates them and does not read a host-specific JSON section by itself.

## Environment names

`VectorEnvironment` loads variables with the prefix `VECTOR__` for non-RabbitMQ host settings. RabbitMQ settings are never bound from `VECTOR__RABBITMQ__USERNAME`, `VECTOR__RABBITMQ__*`, `RabbitMQ__*`, JSON, or command-line arguments.

NNTPD, BackFiller, and StorageServer publish the ACME account email, ACME certificate password, Cloudflare API key, and every RabbitMQ setting (including username and password) from the single `nntpsharedconfig` row. Those values are not read from `VECTOR__ACMEACCOUNT`, `VECTOR__ACMECERTIFICATEPASSWORD`, `VECTOR__CLOUDFLAREAPIKEY`, or `VECTOR__RABBITMQ__USERNAME`. NNTPD-specific settings stay under the `Nntpd` section and use `NNTPD__SERVERID`. The NNTPD Cloudflare zone id is `Nntpd:CloudFlareZoneId`. BackFiller owns `BackFiller:CloudFlareZoneId` and `BackFiller:ServerId` under the `BackFiller` section. There is no `nntpd__` or `backfiller__` alias for those shared secrets.

## Central X-Trace and Redis account-cache keys

The POST `X-Trace` key and the Redis account-cache encryption key are stored only in the single MySQL `nntpsharedconfig` row:

| Column | Storage | Accepted encoding |
|--------|---------|-------------------|
| `xtracekey` | `VARCHAR(64) NOT NULL` | 64 hex characters, or Base64 of exactly 32 bytes |
| `accountcacheencryptionkey` | `VARCHAR(64) NOT NULL` | 64 hex characters, or Base64 of exactly 32 bytes |

Both values are independent 32-byte AES-256 keys. `docs/schema/nntpsharedconfig-crypto-keys.sql` adds the columns and generates each missing key with MySQL `RANDOM_BYTES(32)`. The script does not replace a key that is already populated. Do not configure either key on an individual server. The application has no default, placeholder, or fallback value for either key. If either column is absent, null, empty, or invalid, startup fails.

Every host that reads `nntpsharedconfig` through `NntpDb` selects and validates both columns. Reader and Transit load them during startup and refuse to start when either value is missing, malformed, or not 32 bytes. The existing shared-configuration refresh reloads both values periodically. A failed refresh retains the last known-good snapshot. Logs name the column and do not include key material.

To rotate a key, replace that one column in MySQL with a new independently generated 32-byte key. Running Reader and Transit instances pick up the new value on their next shared-configuration refresh. Rotating `accountcacheencryptionkey` makes existing Redis account-cache entries undecryptable; those entries are treated as cache misses and authentication falls back to MySQL. Rotating `xtracekey` changes the key used for new POST `X-Trace` tokens. A process that observed the previous X-Trace key can still decrypt one previous generation.

## JSON files

`ApplicationJsonConfiguration` removes Generic Host `appsettings.json`, `appsettings.{environment}.json`, and `*.settings.json` sources and registers `{entry assembly}.json` then `{entry assembly}.{environment}.json` at the earliest removed `appsettings` position. When the host registered no JSON sources, those files are inserted at the start, optional, and reload on change. Optional and reload-on-change are otherwise copied from the replaced source. A second call does not duplicate a path. The helper does not set the base path.

There is no shared RabbitMQ JSON helper and no `*.RabbitMQ.json` file in packages. A present RabbitMQ JSON beside the process is never registered as a configuration source.

## RabbitMQ

**All shared RabbitMQ broker connectivity and workload settings are stored in MySQL (`nntpsharedconfig`). JSON files, environment variables, and command-line configuration are not valid sources for those settings.**

Exception: BackFiller Serilog sink **target** settings (`BackFiller:Logging:RabbitMQ` Enabled / Exchange / RoutingKey) remain in `VectorNNTPD.BackFillerService.json`. That section is logging-target configuration, not broker connectivity. The sink obtains the AMQP connection through the shared MySQL-backed `IRabbitMqService`.

Hosts register `RabbitMqSharedOptionsStore` as `IOptions<RabbitMqOptions>` via `AddMysqlExclusiveRabbitMqOptions` (no `BindConfiguration`, no `ValidateOnStart` against JSON). Registration seeds non-secret Placeholder connectivity/workload (`IsMysqlPublished=false`) so DI composition can derive Article Work topology before the first MySQL publish. Production Publish builds a **new** complete `RabbitMqOptions` candidate from `nntpsharedconfig`, validates it, then atomically exchanges the published reference. Published instances must not be mutated field-by-field; readers capture `IOptions.Value` once per operation. Invalid candidates leave the previous published reference intact. Missing or invalid MySQL RabbitMQ columns fail startup. Operator DDL: `docs/schema/nntpsharedconfig-rabbitmq-connectivity.sql` then `docs/schema/nntpsharedconfig-rabbitmq-exclusive.sql` (includes populate UPDATE from historical JSON lab values). Queue/exchange **names** remain code wire contracts. BackFiller Serilog `Logging:RabbitMQ` sink targets remain JSON-owned and are not part of this store.

`RabbitMqService` owns one process-wide connection, verifies that it is open, and replaces it on connectivity loss or when a broker block lasts longer than `ConnectionBlockedTimeoutSeconds`, while incrementing a monotonic generation. Client automatic recovery is disabled. The AMQP client name comes from `IRabbitMqConnectionNameProvider`. Callers obtain the current connection with `TryGetCurrent` and do not dispose it.

There is no application-level RabbitMQ connection pool. `MinConnections` and `MaxConnections` are validated and are not enforced as a pool.

| Key | Type | Default | Required? | Description |
|-----|------|---------|-----------|-------------|
| `Hosts` | string array | _(none)_ | **yes** (bootstrap) | Broker hostnames or IP addresses (no URI scheme, credentials, path, or query). Entries must be unique (case-insensitive); unique count is `1–7`. When TLS is enabled, each host is dialed with that hostname as the TLS SNI / certificate identity (not `Hosts[0]` for every endpoint). Article Work queue type is derived from unique count: one host → classic queue; two or more → quorum queue with `x-quorum-initial-group-size` equal to that count. All entries must belong to the same RabbitMQ cluster; this list does not establish cluster membership. Changing from one host to multiple (or the reverse) changes the desired queue type and may require an explicit operator migration—queues are never deleted or recreated automatically. After `nntpsharedconfig` publish, MySQL `rabbitmqhosts` overwrites this value. |
| `Port` | int | `5672` | **yes** (bootstrap) | AMQP TCP port (`1–65535`). Overwritten from `nntpsharedconfig.rabbitmqport` on publish. |
| `Username` | string | _(none)_ | **yes** | Broker username. Maximum 45 characters. Never log. Authoritative from `nntpsharedconfig.rabbitmqusername`. |
| `Password` | string | _(none)_ | **yes** | Broker password. Maximum 45 characters. Never commit or log. Authoritative from `nntpsharedconfig.rabbitmqpassword`. |
| `VirtualHost` | string | `/` | **yes** (bootstrap) | RabbitMQ virtual host. Overwritten from `nntpsharedconfig.rabbitmqvirtualhost` on publish. |
| `EnableSsl` | bool | `true` | **yes** (bootstrap) | Whether the connection uses TLS (TLS 1.2 and 1.3). Overwritten from `nntpsharedconfig.rabbitmqenablessl` on publish. |
| `RequestedHeartbeatSeconds` | int | `60` | **yes** | AMQP heartbeat (`0–3600`; `0` disables) |
| `SocketTimeoutSeconds` | int | `30` | **yes** | Socket read/write timeout and AMQP connection establishment (`RequestedConnectionTimeout`) (`5–600`) |
| `RequestedChannelMax` | int | `2047` | **yes** | Requested channel limit per connection (`1–65535`) |
| `RpcTimeoutSeconds` | int | `30` | **yes** | Client continuation/handshake timeout (`1–3600`) |
| `ConnectionBlockedTimeoutSeconds` | int | `30` | **yes** | Maximum continuous broker-blocked duration before the connection generation is retired and multi-host reconnect runs (`5–3600`; must be ≥ `RpcTimeoutSeconds`). Not the AMQP dial timeout. |
| `NetworkRecoveryIntervalSeconds` | int | `5` | **yes** | Client recovery-interval setting (`1–3600`; unused while automatic recovery is disabled) |
| `PoolReconnectBaseDelayMs` | int | `250` | **yes** | Application reconnect base delay (`50–60000`) |
| `PoolReconnectMaxDelayMs` | int | `30000` | **yes** | Application reconnect max delay (`50–300000`; ≥ base) |
| `ChannelLeaseTimeoutSeconds` | int | `60` | **yes** | Validated; reserved for later channel work (`1–3600`; ≥ `RpcTimeoutSeconds`) |
| `WorkRequestMaxPayloadBytes` | int | `1024` | **yes** | Maximum admitted Article Work request payload bytes (`1–4096`) |
| `ArticleWorkDeliveryLimit` | int | `5` | **yes** | Declared as `x-delivery-limit` on quorum Article Work queues and used as the application requeue cap when broker delivery-count metadata is available (`1–1000`). Not declared on classic single-host queues (broker does not accept that argument there). With count `0..(limit-1)` the app may requeue; at `limit` it rejects without requeue. No DLX is declared; exhausted messages are dropped. Confirmed mandatory-unroutable replies use the same discard class (NACK without requeue) with structured `ReplyUnroutableTerminal` logging — not a dead-letter. Must match any value already configured on the queue |
| `ArticleWorkQueueMaxLength` | int | `10000` | **yes** | Declared as `x-max-length` (AMQP `long`) on classic and quorum Article Work provider queues (`1–10000000`). Caps ready messages retained on the queue. Must match any value already configured on the queue; inequivalent values yield `PRECONDITION_FAILED` and are not rewritten in place |
| `ArticleWorkQueueMessageTtlMilliseconds` | int | `60000` | **yes** | Declared as `x-message-ttl` (AMQP `long`) on classic and quorum Article Work provider queues (`1–86400000`). Ready-message lifetime in milliseconds. Distinct from per-message expiration on Article Work response publications and from `BackFiller:ArticleRetention:RetentionTtlSeconds`. Must match any value already configured on the queue; inequivalent values yield `PRECONDITION_FAILED` and are not rewritten in place |
| `ChannelPoolSize` | int | `512` | **yes** | Validated; reserved for later consumer buffering (`1–8192`) |
| `MinConnections` | int | `4` | **yes** | Validated; reserved (`1–512`; ≤ `MaxConnections`) |
| `MaxConnections` | int | `16` | **yes** | Validated; reserved (`1–512`) |
| `MaxPendingLeaseWaiters` | int | `1024` | **yes** | Validated; reserved (`0–65536`) |
| `ConnectionScaleDownIdleSeconds` | int | `300` | **yes** | Validated; reserved (`30–86400`) |
| `ScaleDownCooldownSeconds` | int | `30` | **yes** | Validated; reserved (`0–3600`) |
| `MinimumConnectionLifetimeSeconds` | int | `300` | **yes** | Validated; reserved (`30–86400`) |
| `PublishConfirmTimeoutSeconds` | int | `10` | **yes** | Publisher-confirm wait (`1–3600`) |
| `MaximumShutdownDrainTimeoutSeconds` | int | `30` | **yes** | Validated; shutdown is cancellation-driven (`1–3600`) |
| `DegradedThreshold` | double | `0.75` | **yes** | Validated; reserved (`>0` and `≤1`) |
| `UnhealthyThreshold` | int | `5` | **yes** | Validated; reserved (`1–120`) |
| `ConsumerPrefetchCount` | ushort | _(none)_ | no | Optional Basic.Qos prefetch (`1–65535`) |
| `DiagnosticPayloadCorrelationId` | string | _(none)_ | no | Optional diagnostic gate |
| `Management:BaseUrl` | string | _(none)_ | when Management is set | Absolute Management HTTP API root (`http`/`https` host and port only). Overwritten from `nntpsharedconfig.rabbitmqmanagementbaseurl` on publish (`NULL` disables Management clients). |
| `Management:RequestTimeoutSeconds` | int | `5` | when Management is set | Per-request Management API timeout (`1–60`). Overwritten from `nntpsharedconfig.rabbitmqmanagementrequesttimeoutseconds` on publish. |

There is no `VECTOR__RABBITMQ__*` or `RabbitMQ__*` configuration path. Credentials and every other `RabbitMqOptions` field come only from `nntpsharedconfig`. Do not commit broker credentials.

## Redis

`AddRedisInfrastructure` binds the top-level `Redis` section. Hosts supply JSON or site overrides. Redis credentials are not stored in this section today; the existing client uses host and port only.

| Key | Type | Default | Required? | Description |
|-----|------|---------|-----------|-------------|
| `Redis:Host` | string array | _(none)_ | **yes** | Redis hostnames or IP addresses used as multiplexer endpoints for one shared topology |
| `Redis:Port` | int | `6379` | no | Redis TCP port applied to every configured host (`1–65535`) |

Missing hosts, blank host entries, and an out-of-range port fail startup validation. Registration does not connect. Applications that treat Redis as a startup dependency add `RedisService` as an application service.

## NntpDB

`ConnectionStrings:NntpDB` is the MySQL connection string bound by Common `NntpDbOptions`. `NntpDbService` performs a `SELECT 1` check during startup. There is no in-memory production fallback. MySqlConnector owns physical pooling. Callers open a logical connection, use it, and dispose it.

| Key | Type | Default | Required? | Description |
|-----|------|---------|-----------|-------------|
| `ConnectionStrings:NntpDB` | string | _(none)_ | **yes** | MySQL connection string. Do not log it |
| `NntpDb:StartupTimeout` | `TimeSpan` | `00:00:15` | no | Budget for the startup connect and retry (`> 0`) |

A connection string rejected by `MySqlConnectionStringBuilder`, an authentication failure, and a failed `SELECT 1` fail immediately. Transient connectivity errors may retry until `StartupTimeout` elapses.

A rejected connection string is reported only as `NntpDB connection string is malformed.`: in the options validation failure, in the exception message, and in event 2206, which also names the parser exception type. MySqlConnector's own message is never rendered, because it echoes supplied content such as the text after a `;` inside an unquoted password. The parser exception remains the inner exception for programmatic inspection; the exception's rendering lists inner types and stack traces with their messages withheld.

## Bind addresses

`IBindAddressResolver` expands a bind-address list into the eligible IP set used for Cloudflare A/AAAA reconciliation. `ILocalIpAddressAssignee` is the NIC probe, so tests stay deterministic. Validation does not open listen sockets.

| Entry | Expansion |
|-------|-----------|
| `*` / `+` | Eligible unicast addresses on local NICs (IPv4 and IPv6) |
| `0.0.0.0` | Eligible local IPv4 addresses only |
| `::` | Eligible local IPv6 addresses only |
| Explicit IP | That address, if it is assigned and eligible |

Eligible addresses may be public or private. They must not be multicast, unspecified, loopback, or link-local. An empty resolved set fails startup. Explicit addresses that are syntactically valid but not assigned to a local NIC are rejected.

## Application-local and storage-relative paths

Two helpers deal with filesystem paths. They look related but are not interchangeable.

### `ApplicationLocalPath` (Common)

`VectorNNTPD.Common.Configuration.ApplicationLocalPath` resolves a **configured** path against the application binary directory (`AppContext.BaseDirectory`, or an explicit base passed by tests).

| Input | Result |
|-------|--------|
| Relative path | Fully qualified path under the application base, or rejected when lexical canonicalization leaves that base |
| Rooted path | Stays rooted; not forced under the application base |

Use it for host options such as `AcmeStateDir` and `LogDir` when the operator supplies a configured location. The process working directory and IDE content root are never implicit fallbacks. Containment is lexical (`Path.GetFullPath`); it does not follow symlinks, junctions, or other reparse points.

### `StorageRelativePath` (StorageService)

`VectorNNTPD.StorageService.Storage.StorageRelativePath` joins **validated leaf segments** under a base the caller already chose (spool directory, log directory, sysfs node, and so on). Each segment must be a single relative name: no roots, no directory separators, and no `.` / `..`. After `Path.Join`, the fully qualified result must stay under the base. `CombineUnderCheckedSegment` additionally allows characters illegal as Win32 file names (Linux `major:minor` device ids) after the caller has constrained the alphabet.

Use it when building `base/leaf` paths for article-index files, write probes, and Linux sysfs nodes. Do not use it to resolve operator-configured paths against the binary directory.

`TryResolveContainedRelative` resolves a persisted multi-segment relative path, such as an indexed segment `RelativePath`, beneath a volume root. It rejects rooted values, `.`, `..`, and empty segments, and it accepts only a result that stays strictly beneath that root.

### Why they stay separate

| Concern | `ApplicationLocalPath` | `StorageRelativePath` |
|---------|------------------------|------------------------|
| Typical input | One configured string (relative or absolute) | One or more leaf segments under a known base |
| Base | Application binary directory | Caller-supplied directory |
| Rooted input | Allowed (stays rooted) | Rejected as a segment |
| Linux `major:minor` leaves | Not applicable | Supported via `CombineUnderCheckedSegment` |
| Symlink / reparse safety | Lexical only | Lexical only |

Neither helper claims filesystem-level containment against concurrent renames or symlink swaps after the check.
