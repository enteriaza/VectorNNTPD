# VectorNNTPD.BackFillerService configuration

This document is the configuration contract for the standalone BackFiller host. Property names below match the current options types. Defaults and ranges below are the values those types and their validators enforce today.

Startup registers options with `ValidateOnStart` in `BackFillerServiceCollectionExtensions`. Invalid mandatory configuration fails startup. Do not log a complete options object: ACME, Cloudflare, RabbitMQ, and NntpDB values include secrets.

**First production install** (per-host JSON, quorum hosts, cache network isolation, TTL/no-DLX overload policy, systemd stop timeout, alerts): [backfiller-production.md](backfiller-production.md). The shipped `VectorNNTPD.BackFillerService.json` is site-specific; edit `ServerId` and `BindAddress` for each host before enable.

## Host physical memory

### Production recommendation

**Minimum recommended physical RAM for a production BackFiller server: 16 GiB**, when using the default `MaximumRetainedPayloadGigabytes` of **4**. That recommendation assumes BackFiller can use that memory. Raise the host (or the container / cgroup limit) when other substantial workloads share the machine, when several VectorNNTPD services co-reside, or when operators raise the retention budget. Installed host RAM does not help if the process is constrained to a smaller memory limit.

The 4 GiB retention setting is an **article-buffer accounting ceiling**, not a 4 GiB process-memory limit. Admission counts the full rented length of arrays owned by retention entries and by outstanding delivery claims. Extra memory is still required for the runtime and managed heap, parse and handler buffers before retention admission, network and connection buffers, RabbitMQ and other client state, thread stacks, native allocations, the operating system, and any other workloads on the host. The 16 GiB figure is a deployment recommendation supported by measured BF-PERF-01 corpus fills; it does not guarantee a particular RSS or free-memory level under every production mix.

Larger intended fleet hosts remain **32–64 GiB** when operators want headroom for a higher retention budget or co-located services. See [architecture.md](architecture.md) (retention memory) for the accounting model.

### Technical / configuration minimum

**Minimum supported physical RAM (startup validation): 8 GiB (8,589,934,592 bytes).** This is the application-enforced floor, not the recommended production specification. An 8 GiB host is still permitted: the validator accepts it, and on that host the truncated 80% retention policy cap is 6 GiB, so the default 4 GiB budget remains valid. Measured full fills of the default budget already reached about 6.15–6.28 GiB working set and about 6.82–6.94 GiB private bytes while parsing, with roughly 4.4 GiB on the large-object heap beside the 4 GiB of accounted arrays, so an 8 GiB machine has little comfortable headroom under that peak.

`BackFillerOptionsValidator` probes total physical memory through `IPhysicalMemoryProvider` at `ValidateOnStart`. Detection failure or a host physical total below 8 GiB fails startup with a message that states the requirement and, when known, the detected byte count. The check is not skipped for any BackFiller hosting path that uses `AddBackFillerHosting`.

The same provider also reports GC-visible `TotalAvailableMemoryBytes` when a positive value is available. The **effective memory limit** for the retention ceiling is the lesser of host physical RAM and that GC-visible total. A missing, zero, or otherwise unavailable GC value leaves the effective limit equal to host physical RAM; an unavailable GC value never raises the ceiling above physical RAM. The GC figure is the runtime-visible configured limit (including limits the .NET GC observes from cgroups), not currently free RAM and not a periodic monitor.

`BackFiller:ArticleRetention:MaximumRetainedPayloadGigabytes` is an integer gibibyte count and must stay within **80% of the effective memory limit**, truncated down to whole gibibytes with no artificial floor. Example: 16 GiB effective → 12.8 GiB → truncated ceiling **12 GiB**. Host eligibility (8 GiB physical floor) and retention-ceiling failures are reported as separate messages. Ceiling failures include host physical bytes, GC-visible bytes (or `unavailable`), and the effective byte count used for the 80% rule.

`VectorEnvironment` loads environment variables with the prefix `VECTOR__` for non-RabbitMQ settings. RabbitMQ settings are never bound from `VECTOR__RABBITMQ__*`, `RabbitMQ__*`, JSON, or command-line arguments. The prefixes `nntpd__` and `backfiller__` are not registered and are not aliases.

## Configuration files

The host content root is the application binary directory. Common `ApplicationJsonConfiguration` removes Generic Host `appsettings.json`, `appsettings.{environment}.json`, and `*.settings.json` sources and loads these files instead:

| File | Contents |
|---|---|
| `VectorNNTPD.BackFillerService.json` | Primary application configuration. The name is `{entry assembly name}.json`. |
| `VectorNNTPD.BackFillerService.{environment}.json` | Optional environment overlay. |
| _(none)_ | RabbitMQ settings are **not** loaded from JSON. MySQL `nntpsharedconfig` is exclusive. |

The replacement keeps the position of the earliest removed `appsettings` source. When the host registered none, the entry-assembly files are inserted at the start of the source list. Optional and reload-on-change are copied from the matching removed source. When that source was absent, the added file is optional and reloads on change. A second call does not add another copy of the same path. The helper does not change the builder base path and does not create the files.

RabbitMQ is not registered from JSON, environment variables, or command-line arguments. A present `RabbitMq.json` / `VectorNNTPD.RabbitMQ.json` beside the process is ignored because nothing binds the `RabbitMQ` section. Apply `docs/schema/nntpsharedconfig-rabbitmq-connectivity.sql` and `docs/schema/nntpsharedconfig-rabbitmq-exclusive.sql` before deploying.

## BackFiller section

Section name: `BackFiller` (`BackFillerOptions.SectionName`).

| Key | Required | Notes |
|---|---|---|
| `ServerId` | Yes | `int?`, range 1–255. Missing and `0` both fail. There is no default. Old key `BackFiller:Id` is not the current key. |
| `DnsSuffix` | No | Binder default `usenet.ninja`. A successful `nntpsharedconfig` projection replaces it. Whitespace fails when the runtime snapshot canonicalizes the suffix. |
| `CloudFlareZoneId` | Shared config | The property remarks say it binds from `BackFiller:CloudFlareZoneId` only. `BackFillerOptionsValidator` does not itself reject an empty value. `NntpSharedConfigurationReader` rejects a blank `cloudflarezoneid` column, and `AcmeCloudflareOptionsValidator` rejects a blank zone id when shared database fields are validated. `ProviderAccountConfigurationService` copies the shared zone id onto `BackFillerOptions`. |
| `BindAddress` | No | Omitted or empty means all interfaces. Explicit addresses must be locally assigned. Wildcard tokens include `*`, `0.0.0.0`, and `::`. |
| `BindPortTls` | Yes | `int?`, range 1–65535. BackFiller is TLS-only. There is no `BackFiller:BindPort`. |
| `AcmeDirectoryUrl` | No | Binder default is the Let's Encrypt staging directory. ACME validation requires an absolute HTTPS URL. A successful `nntpsharedconfig` projection replaces the bound value. |
| `AcmeRenewalThresholdDays` | No | Binder default 30. ACME validation accepts 1–90. A successful `nntpsharedconfig` projection replaces the bound value before renewal uses it. |
| `AcmeStateDir` | No | Default `certs/`. `ApplicationLocalPath` in Common resolves a relative path against the application binary directory and rejects it when that canonical path leaves the directory. Rooted paths stay rooted. |
| `CertificateDirectory` | No | Default `certs`. Old key `DirCerts`. |
| `BackFillerAccountRefreshIntervalSeconds` | No | Default 60. Range 5–3600. This is the NntpDB account poll. It is not the per-account NNTP `DATE` keepalive. |

Generated `Fqdn` is `backfiller{ServerId:00}.{DnsSuffix}`. It is not a configuration key. It is empty when `ServerId` is missing or out of range, or when `DnsSuffix` is empty.

`BackFillerRuntimeOptions` is built from the bindable options at DI construction time, so its FQDN starts as that config-file provisional name and its Article Work RabbitMQ knobs start from the MySQL-exclusive `RabbitMqOptions` DI seed (Placeholder / classic until the first publish). When `ProviderAccountConfigurationService` publishes `nntpsharedconfig`, `Project` sets `BackFillerOptions.DnsSuffix`, `AcmeCloudflareOptions.Fqdn` / `DnsSuffix`, and calls `BackFillerRuntimeOptions.ApplySharedDnsIdentity` so the singleton runtime FQDN, certificate domain names, retention fallback, DI article-parser accessor, and RabbitMQ connection name all use the database-derived identity. The same `Project` publishes shared RabbitMQ connectivity and workload through `RabbitMqSharedOptionsPublication.PublishFromShared` (atomic exchange of a new complete `RabbitMqOptions` on `RabbitMqSharedOptionsStore`), then calls `BackFillerRuntimeOptions.ApplySharedArticleWorkRabbitMq` so Article Work consumers declare queues with MySQL-backed topology (classic for one unique host, quorum for two or more), delivery limit, prefetch, payload limit, queue max-length, and queue message TTL. That Article Work apply runs only when the shared snapshot includes connectivity (`rabbitmqhosts`); credential-only test fixtures do not replace Article Work knobs. Hosted-service order starts the account/shared refresh before Article Work consumers, so the first declare cannot use Placeholder after a successful required publish. Changing MySQL topology or queue arguments after queues already exist is **restart-required** for safe redeclaration (`PRECONDITION_FAILED` otherwise); the runtime box updates on later publishes so new reconciles that redeclare read the latest values. Broker AMQP reconnect still follows the connectivity fingerprint via `IRabbitMqService`. Startup smoke that only builds the host (without starting the account service) still reports the provisional FQDN and Placeholder Article Work knobs.

`BackFillerAcmeCloudflareOptionsAdapter` copies BackFiller bind and ACME fields onto `AcmeCloudflareOptions` and sets `IncludeNewsHostnameInCertificate` to false. The shared `AcmeCloudflareOptions` type still defaults that flag to true and documents `BindPort` 119 as an NNTPD cleartext port. BackFiller validation does not use `BindPort`.

Nested groups:

- `BackFiller:Logging`
- `BackFiller:ArticleRetention` — `MaximumRetainedPayloadGigabytes` default 4 (must be > 0 and within the truncated 80% physical-memory ceiling; see Host physical memory), `RetentionTtlSeconds` default 30 and range 1–60 (client availability window after successful Article Work reply confirmation; default matches Reader's absolute Article Work retrieval deadline so Found articles remain claimable while Reader waits for a CacheListener pool hand-off; insertion uses a publication-pending budget of `RetentionTtl + RabbitMQ:PublishConfirmTimeoutSeconds` so confirm wait cannot consume the client window), `MaxOpenableRequestIdsPerArticle` default 16 and range 1–256, `SweepIntervalSeconds` default 1 and range 1–60
- `BackFiller:Shutdown` — `GracePeriodSeconds` default 30, range 5–600; `DrainQueuedWork` default true; `FinishActiveArticles` default true
- `BackFiller:Listener` — `TlsHandshakeTimeoutSeconds` default 30, range 1–300, copied into the runtime snapshot and used for the handshake. `IoProgressTimeoutSeconds` default 60, range 1–600, copied and used as the no-progress deadline for one listener read or one non-empty listener write. A completed call starts a new deadline for the next call. The deadline is not restarted for each 32 KiB of one buffer. `IdleTimeoutSeconds` default 60, range 1–600, copied and used as the idle deadline of one established session. It is measured from session start (after the handshake) or the last well-formed `ARTICLE <message-id>`; partial lines, unknown commands including `DATE`, syntax errors, and server responses do not reset it. It is independent of the handshake and I/O-progress timeouts, and there is no absolute session lifetime. `MaxActiveConnections` default 10000, minimum 1, and the listener rejects further accepts at that count. There is no per-source-address limit. Each admitted connection uses one file descriptor, so the process descriptor limit must exceed the cap. `SendBufferBytes` default 2097152 (2 MiB) and `ReceiveBufferBytes` default 1048576 (1 MiB) are copied and applied to each accepted socket before TLS. They are independent. The range for each is 16384 through 16777216. Nagle is disabled on those sockets and is not a setting. TCP keepalive for accepted sockets comes from `BackFiller:TcpKeepAlive`, not this section. The listening socket does not carry buffer or keepalive options. At the default connection cap the default buffers are a theoretical 29.3 GiB kernel-buffer ceiling (10,000 × 3 MiB), not memory reserved at bind, and not a measured TCP window. Idle sockets hold little buffered data, and the kernel's global TCP memory limits apply before that ceiling. The operating system may round, clamp, or double the stored limit. `MaxQueuedFoundPayloadBytes` default 67108864, minimum 1, is copied into the snapshot; the cache listener does not read it. `ParserAccumulationMaxBytes` default 262144, minimum 32768, and `AwaitingReceiptAckTimeoutSeconds` default 30, range 1–300, are validated and are not copied into `BackFillerListenerRuntimeOptions`.
- `BackFiller:Accounts` — `MaxConnectionsPerProvider` default 256, range 1–256. 256 is a hard maximum in code (`BackFillerAccountsOptions.HardMaximumConnectionsPerProvider`). Configuration can lower the ceiling but never raise it; a value above 256 fails validation instead of clamping. `ProviderAccountMapper` rejects any `nntpbackfilleraccounts` row whose `maxconnections` exceeds the ceiling. A rejected row is logged with the existing rejected-row message and never enters the provider snapshot, so it opens no session pool, upstream connection, or Article Work consumer channel. Rows are rejected, not clamped. With 12 backbones the application-wide ceiling is 3,072 provider sessions and 3,072 consumer channels.
- `BackFiller:Nntp` — `MaxConcurrentSessionEstablishments` default 8, range 1–1024. Zero is invalid. This does not replace per-provider `MaxSessions` from MySQL. `EstablishmentTimeoutSeconds` default 120, range 1–600. Absolute budget for one upstream session from TCP connect through Ready (greeting, CAPABILITIES including every multiline line, optional STARTTLS/TLS handshake, and AUTHINFO). Time waiting for the establishment gate is excluded. Per-operation connect and command timeouts (30 s defaults on `NntpSessionOptions`, not separately bound here) still apply inside that budget; the establishment deadline wins when it expires first so a drip-fed CAPABILITIES list cannot hold a gate slot for ~`MaxCapabilityLines × CommandTimeout`. `SendBufferBytes` default 1048576 (1 MiB) and `ReceiveBufferBytes` default 2097152 (2 MiB) are the upstream TCP buffer limits. Each is validated from 16384 through 16777216. They are independent of each other and of the 64 KiB managed reader buffer. Nagle is disabled in code. One upstream session at the defaults requests 3 MiB of kernel buffering. Steady-state session count remains the sum of per-provider `MaxSessions`. These buffers do not raise the establishment gate. The effective window still depends on the operating system, autotuning, TLS, and the path.
- `BackFiller:TcpKeepAlive` — TCP `SO_KEEPALIVE` for every upstream NNTP socket and every accepted cache-listener socket. `TimeSeconds` default 10 (range 1–7200) is idle time before the first probe. `IntervalSeconds` default 5 (range 1–300) is the gap between probes. `RetryCount` default 3 (range 1–20) is unanswered probes before the stack drops the connection. At the defaults, dead-path detection completes in about 25 s, before the default NNTP command timeout (30 s) and well before the listener I/O-progress timeout (60 s). Independent of per-provider MySQL `keepalive` (NNTP `DATE`). Nagle and buffer settings are unchanged. Platforms that cannot set a probe option still enable `SO_KEEPALIVE` and keep OS defaults for that option; enabling keepalive itself must succeed or the socket is rejected.
- `BackFiller:Systemd` — notify and watchdog enablement
- `BackFiller:SilentConsumerMonitor` — optional. Only `Enabled` (default true) is public. Do not place VirtualHost, Hosts, Management URL, or queue lists here. Shared AMQP hosts/vhost/port/TLS, Management BaseUrl, and username/password are projected from `nntpsharedconfig` onto live `RabbitMqOptions` on account refresh (Management uses them on the next HTTP call; AMQP-affecting changes request connection recovery). Article Work queues come from the MySQL provider catalog as `backfiller.{backbone}`. Detection thresholds are internal code defaults (`ProcessingStall` / `DispatchStall` / `ConsumerLoss`). Management poll failures yield `Unknown` and do not resolve open shared alerts; instance-local monitoring continues. See `docs/architecture.md` § Silent-consumer monitoring (including Management outages and `Unknown`) for the traced data flow and multi-instance semantics. Monitor failures never disable consumption.
- `BackFiller:IcmpProbe` — ICMP echo probes against each catalog provider `Host`. The hosted probe starts with BackFillerService; there is no enable switch. Each cycle resolves the host, prefers IPv4 when available, sends five echoes to that address, and publishes the mean `PingReply.RoundtripTime` of the echoes that succeed. `IntervalSeconds` default 300 (five minutes, range 5–3600). `TimeoutMilliseconds` default 500 per echo (range 100–30000). Echoes for one host are sequential, so an unresponsive host is bounded by about five times that timeout. The probe does not acquire NNTP sessions and does not run on the ARTICLE path. A failed, timed-out, or permission-denied burst sets `backfiller_icmp_probe_success` to 0 and leaves `backfiller_icmp_rtt_milliseconds` unchanged (a failure is not reported as 0 ms). At least one successful echo sets success to 1 and RTT to the mean of the successful samples. Canonical backbones without a catalog provider stay at `probe_success=0` and have no RTT series until a successful probe publishes one (RTT is never primed to 0). Each burst logs the resolved address (not as a Prometheus label). Env: `BackFiller__IcmpProbe__IntervalSeconds`, `BackFiller__IcmpProbe__TimeoutMilliseconds`.
- `BackFiller:LabStageProfiling` — lab-only Article Work stage latency histograms. Default `Enabled` false (no ambient profiler installed; production path unchanged). When `Enabled` is true, installs bounded per-stage histograms (pipeline, handler, session acquire, busy wait, ARTICLE command/status, payload receive, parse, retain, reply publish, plus reply serialize / publish-gate wait / gate-held confirm) and optionally writes `article-work-stage-profile.json` under `ExportDirectory` every `ExportIntervalSeconds` (default 2). Nested stages overlap — do not sum totals as exclusive wall time. Env: `BackFiller__LabStageProfiling__Enabled`, `BackFiller__LabStageProfiling__ExportDirectory`, `BackFiller__LabStageProfiling__ExportIntervalSeconds`.
- `BackFiller:LabUpstreamIsolation` — lab-only. Default `Enabled` false (ordinary deployments unchanged). When `Enabled` is true, every upstream NNTP dial through `INntpTransportFactory` must target `AllowedHost`:`AllowedPort` before a socket opens; otherwise connect fails closed with no unguarded fallback. `AllowedHost` must be exactly `127.0.0.1` (no `localhost`, DNS names, IPv6, or non-loopback). `AllowedPort` is required (1–65535) when enabled. `RejectTls` default true rejects provider `UseTls=true`. `RewritePublishedDestinations` default false; when true (requires `Enabled` and `RejectTls`), each account refresh rewrites **published** provider dial fields to `AllowedHost`:`AllowedPort` with `UseTls=false` and clears username/password so AUTHINFO is not sent — MySQL rows are **not** updated, and production dial behaviour is unchanged when rewrite is off. Incomplete or inconsistent enabled/rewrite configuration fails `ValidateOnStart`. Env examples: `BackFiller__LabUpstreamIsolation__Enabled`, `BackFiller__LabUpstreamIsolation__AllowedPort`, `BackFiller__LabUpstreamIsolation__RewritePublishedDestinations`.

## RabbitMQ section

Section name: `RabbitMQ` (`RabbitMqOptions.SectionName`). It is not nested under `BackFiller`.

Every shared `RabbitMqOptions` field (connectivity, Management, Article Work queue arguments, reserved pool knobs, optional prefetch/diagnostic) is published from `nntpsharedconfig` on every successful shared-config refresh (BackFiller: with the 60-second account refresh). There is no JSON bootstrap and no `VECTOR__RABBITMQ__*` / `RabbitMQ__*` override path for broker settings. Never commit or log broker credentials. `ConnectionStrings__NntpDB` remains the MySQL connection string (not a RabbitMQ setting).

BackFiller Serilog sink **target** settings (`BackFiller:Logging:RabbitMQ` Enabled / Exchange / RoutingKey) remain in `VectorNNTPD.BackFillerService.json`. They are not broker connectivity. The sink uses the shared MySQL-backed `IRabbitMqService` for the AMQP connection.

## Shared ACME and Cloudflare secrets

These are not BackFiller-section keys. NNTPD, BackFiller, and StorageServer publish them from `nntpsharedconfig`. Environment variables:

```text
VECTOR__CLOUDFLAREAPIKEY
VECTOR__CLOUDFLAREZONEID
VECTOR__ACMEACCOUNT
VECTOR__ACMECERTIFICATEPASSWORD
```

`CloudFlareApiKey` is a secret. BackFiller clears the API key, ACME account, and certificate password bound at startup, and it does not copy the root `VECTOR__CLOUDFLAREZONEID` value onto BackFiller options. Those names are not required in the Linux environment file. Ordinary options validation must not call Cloudflare or mutate DNS. Tests inject NIC data through `ILocalIpAddressAssignee` instead of reading the live host.

`BackFiller:CloudFlareZoneId` is the application key. `VECTOR__CLOUDFLAREZONEID` is the shared environment variable documented on `AcmeCloudflareOptions`. Do not invent an `nntpd__` name for either.

## NntpDB

`NntpDbOptions.SectionName` is `NntpDb`. The connection string name is `ConnectionStrings:NntpDB`. The environment variable is:

```text
ConnectionStrings__NntpDB
```

That name has no `VECTOR__` prefix. Do not log the connection string. The same key is what NNTPD uses. That is shared-domain configuration, not an instruction to build the NNTPD solution.

### `nntpsharedconfig.prometheusurl` (BackFiller metrics export)

Common still stores `prometheusurl` without interpreting it. BackFiller alone treats a non-empty absolute `http`/`https` URI as a **Prometheus Pushgateway** destination and starts `PrometheusPushExporterHostedService` push export (job `vectornntpd_backfiller`, instance = BackFiller FQDN). Absent, empty, or non-absolute values disable export. There is no appsettings enable flag and no hardcoded endpoint. Export failures never stop Article Work. See `.artifacts/reports/backfiller-prometheus-metrics/` for the metric catalogue (local evidence).

StorageService also interprets this same `prometheusurl` column with identical enable/disable rules (job `vectornntpd_storage`); see [storage.md](storage.md#prometheus-observability). This document otherwise describes BackFiller only.

**HTTPS trust.** Pushgateway HTTPS uses standard .NET TLS validation against the operating system’s trusted CA infrastructure (Windows certificate trust / Linux system CA bundle). No application-managed PEM trust bundle is required for publicly trusted certificates. There is no trust-all bypass and no HTTPS→HTTP downgrade.

**Liveness.** Each successful push publishes `backfiller_last_push_timestamp_seconds` (Unix seconds) in the Pushgateway payload. That heartbeat is authoritative for stale detection; `backfiller_prometheus_exporter_up` is exporter health only and must not be treated as current liveness. Graceful shutdown DELETEs only `job=vectornntpd_backfiller` / this instance; crashes leave metrics on the gateway and are detected by heartbeat age.

Last successful push age:

```promql
time() - backfiller_last_push_timestamp_seconds{job="vectornntpd_backfiller"}
```

Stale (no successful push for more than 15 seconds), including absent series:

```promql
(time() - backfiller_last_push_timestamp_seconds{job="vectornntpd_backfiller"}) > 15
or
absent(backfiller_last_push_timestamp_seconds{job="vectornntpd_backfiller"})
```

Session gauges only while the heartbeat is fresh (example):

```promql
backfiller_nntp_session_established{job="vectornntpd_backfiller"}
  and on(instance)
  (time() - backfiller_last_push_timestamp_seconds{job="vectornntpd_backfiller"}) < 15
```

**Multi-instance identity.** Pushgateway grouping is `job=vectornntpd_backfiller` / `instance=<FQDN>`. Each BackFiller process must have a unique `ServerId` (and therefore FQDN). Duplicate FQDNs collide on the gateway; this document does not change grouping identity. Aggregate across instances with `sum by (backbone) (...)`.

**Pushgateway scrape.** Prometheus must scrape the Pushgateway with `honor_labels: true`. Without that, scrape `job`/`instance` overwrite the pushed grouping labels (becoming `exported_job` / `exported_instance`). The `backbone` label is still present on each series; losing `job=vectornntpd_backfiller` commonly forces operators onto unfiltered `sum(...)` queries that collapse every backbone into one line.

**Canonical backbones.** Every export includes all twelve `BackFillerRabbitMqTopology.ProviderBackbones` labels (connection gauges zero when the MySQL catalog omits a backbone). Counters and histograms are primed so zero-valued series appear in the Pushgateway text; cumulative series are never reset when sessions disappear. Known backbone names are canonicalized to that spelling (for example `giganews` exports as `Giganews`).

#### PromQL (per-backbone throughput and latency)

Every panel below must keep the `backbone` dimension. In Grafana set the legend to `{{backbone}}` (add `{{outcome}}` / `{{error_category}}` when those labels are in the `by` clause). Do **not** use plain `sum(...)`, `avg(...)`, or `sum(rate(...))` without `by (backbone)` — those expressions intentionally remove the backbone label and show one aggregate series.

NNTP application-stream TX/RX Mbps. These counters measure bytes on the published NNTP stream: commands, status lines, framing, payload, AUTHINFO, and DATE. Implicit-TLS and STARTTLS handshakes are excluded (the counting wrapper is attached after implicit TLS, and detached for the STARTTLS handshake, then reattached to the `SslStream`). They are not Ethernet/IP or TLS-record wire bytes, and they are distinct from `backfiller_nntp_article_bytes_total` payload sizes:

```promql
sum by (backbone) (rate(backfiller_nntp_tx_bytes_total{job="vectornntpd_backfiller"}[1m])) * 8 / 1000000
```

```promql
sum by (backbone) (rate(backfiller_nntp_rx_bytes_total{job="vectornntpd_backfiller"}[1m])) * 8 / 1000000
```

Articles requested / found / failed per second (reuse existing Article Work counters — do not invent duplicates). **Received** = one pipeline admission. **Found** = terminal `outcome="found"`. **Failed** = all non-found terminal outcomes. Internal NNTP retries are not separate terminal Article Work outcomes. NNTP `451` may settle Article Work as not-found while `backfiller_nntp_article_status_total{status_class="other"}` classifies the wire status separately:

```promql
sum by (backbone) (rate(backfiller_article_work_received_total{job="vectornntpd_backfiller"}[1m]))
```

```promql
sum by (backbone) (rate(backfiller_article_work_outcomes_total{job="vectornntpd_backfiller",outcome="found"}[1m]))
```

```promql
sum by (backbone) (rate(backfiller_article_work_outcomes_total{job="vectornntpd_backfiller",outcome!="found"}[1m]))
```

Failure breakdown by bounded outcome:

```promql
sum by (backbone, outcome) (
  rate(backfiller_article_work_outcomes_total{job="vectornntpd_backfiller",outcome!="found"}[1m])
)
```

NNTP error category breakdown (wire/session errors; complementary to Article Work outcomes):

```promql
sum by (backbone, error_category) (
  rate(backfiller_nntp_errors_total{job="vectornntpd_backfiller"}[1m])
)
```

Connections (established = Ready+Busy; busy = active leases; idle = max(0, established − busy)):

```promql
sum by (backbone) (backfiller_nntp_session_established{job="vectornntpd_backfiller"})
sum by (backbone) (backfiller_nntp_session_idle{job="vectornntpd_backfiller"})
sum by (backbone) (backfiller_nntp_session_busy{job="vectornntpd_backfiller"})
```

Average ARTICLE transfer duration and quantiles. `backfiller_nntp_article_download_seconds` observes once per ARTICLE command that was started, including 430, 451, other statuses, timeouts, and connection loss, and does not observe when the command never started. `backfiller_nntp_article_completed_total` keeps its previous meaning: one increment for a successful 220, an RFC 430, or a provider 451. Timeouts, connection loss, and other failures increment the histogram only:

```promql
sum by (backbone) (rate(backfiller_nntp_article_download_seconds_sum{job="vectornntpd_backfiller"}[5m]))
/
sum by (backbone) (rate(backfiller_nntp_article_download_seconds_count{job="vectornntpd_backfiller"}[5m]))
```

```promql
histogram_quantile(
  0.50,
  sum by (backbone, le) (rate(backfiller_nntp_article_download_seconds_bucket{job="vectornntpd_backfiller"}[5m]))
)
histogram_quantile(
  0.95,
  sum by (backbone, le) (rate(backfiller_nntp_article_download_seconds_bucket{job="vectornntpd_backfiller"}[5m]))
)
histogram_quantile(
  0.99,
  sum by (backbone, le) (rate(backfiller_nntp_article_download_seconds_bucket{job="vectornntpd_backfiller"}[5m]))
)
```

ICMP RTT is published only after a successful burst. Never-probed backbones have no RTT series (not a primed 0). A failed burst sets `probe_success` to 0 and leaves the last successful RTT unchanged; join on `probe_success == 1` so failed or never-probed backbones do not contribute to averages.

Per-backbone RTT (current successful probe only):

```promql
max by (backbone) (
  backfiller_icmp_rtt_milliseconds{job="vectornntpd_backfiller"}
  and on(instance, backbone)
  (backfiller_icmp_probe_success{job="vectornntpd_backfiller"} == 1)
)
```

Overall average RTT across successfully probed backbones (do not divide by 12; do not average unfiltered RTT series):

```promql
avg(
  max by (backbone) (
    backfiller_icmp_rtt_milliseconds{job="vectornntpd_backfiller"}
    and on(instance, backbone)
    (backfiller_icmp_probe_success{job="vectornntpd_backfiller"} == 1)
  )
)
```

ICMP probe success / failure per backbone:

```promql
max by (backbone) (backfiller_icmp_probe_success{job="vectornntpd_backfiller"})
```

ICMP probes resolve each provider `Host`, prefer an IPv4 address when dual-stack DNS returns both families, ping that address, and publish `PingReply.RoundtripTime` in milliseconds (mean of successful echoes). Hostname geography is not proof of physical path length: `news-europe.giganews.com` is a CNAME onto `news-europe.geo.giganews.com` (GeoDNS). Each burst logs `backbone`, `host`, resolved `address`, address family, success count, and mean RTT (event 9613). A change of resolved address logs event 9614. Loopback, link-local, and `198.18.0.0/15` fake-IP ranges log warning 9615 — those RTTs are not provider-edge latency. Do not put resolved addresses into Prometheus label sets.

For the shipped listener TLS configuration, `ConnectionStrings__NntpDB` is the only environment setting startup validation requires beyond JSON. `TlsOnlyAcmeCloudflareOptionsValidator` requires `BindPortTls` in the range 1–65535, and the shipped JSON already sets that port. ACME and Cloudflare credential validation is not enabled at startup (`validateSharedCredentials: false`).

## Linux environment file

`deploy/systemd/vectornntp-backfiller.service` contains:

```text
EnvironmentFile=-/etc/vectornntp/backfiller.env
```

systemd reads that file as root before it executes the service. The leading `-` suppresses errors reading the environment file. Current systemd ignores a missing, unreadable, or invalid file. Older systemd ignored only a missing file. Suppressing that error does not insert a connection string. If `ConnectionStrings__NntpDB` is absent, `NntpDbOptionsValidator` fails with `ConnectionStrings:NntpDB must be configured.` and the process exits 1. When that message appears, check that the file exists, is owned by `root:root`, is mode `0600`, and that its syntax is valid. Do not print the file.

The file is systemd `KEY=VALUE` syntax. A line whose first non-space character is `#` is a comment. systemd parses the file itself. It does not expand variables, command substitutions, or backticks, and `source` does not reproduce that parse. In an unquoted value, a backslash escapes the next character, so `\\` is one backslash, and a backslash at the end of a line joins the next line. Interior spaces remain. Leading and trailing spaces are removed. On systemd 259, single quotes around the whole value keep the enclosed characters verbatim and do not treat a backslash as an escape; a single quote cannot appear inside that pair. Double quotes use a different escape set. Those quote rules are not the same on every systemd version. After editing a value that contains a backslash, a quote, or leading or trailing whitespace, confirm the loaded value on that host without writing it to a log.

Install it as owner `root:root` and mode `0600`. The service account does not need to read the file. Do not commit the installed file, do not pass the connection string on a command line, and do not make the file world-readable. `deploy/systemd/backfiller.env.example` is the placeholder template. Replace `REPLACE_WITH_MYSQL_HOST`, `REPLACE_WITH_MYSQL_USER`, `REPLACE_WITH_MYSQL_PASSWORD`, and `REPLACE_WITH_DATABASE_NAME` with a root editor before the first start.

These names are not required in `/etc/vectornntp/backfiller.env`:

```text
VECTOR__RABBITMQ__USERNAME
VECTOR__RABBITMQ__PASSWORD
VECTOR__CLOUDFLAREAPIKEY
VECTOR__CLOUDFLAREZONEID
VECTOR__ACMEACCOUNT
VECTOR__ACMECERTIFICATEPASSWORD
```

After the connection string works, `ProviderAccountConfigurationService` copies the ACME account, ACME certificate password, Cloudflare API key, Cloudflare zone id, DNS suffix, and RabbitMQ username and password from `nntpsharedconfig`. Assigning the names above in the environment file does not override that row.

`Environment=DOTNET_ENVIRONMENT=Production` in the unit selects the optional `VectorNNTPD.BackFillerService.Production.json` overlay. A missing overlay does not fail startup. `daemon-reload` is required after a unit-file change. An edit to the environment file is read on the next service start; `daemon-reload` does not reload the environment of a running process. `WatchdogSec` stays commented out.

## Validation behavior that is easy to misread

- Missing `ServerId` is not the same as `0`. Both fail. The property is nullable so those cases stay distinct.
- `BindPortTls` missing, `0`, or outside 1–65535 fails. TLS disabled is not a valid BackFiller mode.
- `nntpd__cloudflareapikey` and `nntpd__CloudFlareZoneId` are not current environment variables.
- Do not log `BackFillerOptions`, `AcmeCloudflareOptions`, or `RabbitMqOptions` as a whole object.
- `AcmeStateDir` and `BackFiller:Logging:File:LogDir` use Common `ApplicationLocalPath`. A relative value, including one that contains `..`, is rejected when its canonical path leaves the application binary directory. A rooted value is an explicit location and is not forced back under that directory. The check normalizes `.` and `..` and does not follow symlinks or junctions.
