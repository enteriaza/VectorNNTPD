# VectorNNTPD.StorageService — architecture and configuration

Operator and developer contract for the StorageService host in `VectorNNTPD.slnx`.
Claims below are verified against `src/VectorNNTPD.StorageService/` and related Common types
on the current tree. This is **not** BackFiller documentation and **not** upstream NNTPD.

Related docs (do not duplicate): [logging.md](logging.md), [systemd.md](systemd.md),
[common/configuration.md](common/configuration.md), [common/vatp.md](common/vatp.md),
[common/ArticleRecord.md](common/ArticleRecord.md), feed wire behaviour
[storage-nntp-feed.md](storage-nntp-feed.md), root [../README.md](../README.md).

## Responsibilities

StorageService is a **TLS-only NNTP feed / cache host shell**:

- Accepts inbound TLS NNTP sessions and speaks a small command set (`ARTICLE`, `TAKETHIS`, `QUIT`).
- Recognizes `ARTICLE` and `TAKETHIS` but **does not store or retrieve articles**. Both commands
  respond with `500 Storage unavailable` (TAKETHIS still drains the multiline body). This is an
  intentional temporary state after removal of the previous spool/index subsystem; a replacement
  storage implementation is not part of this host yet.
- Publishes capacity advertisements to RabbitMQ exchange `cache.broadcast`. Capacity fields are
  placeholder zeros.
- Consumes Reader/Transit article-presence lookup requests from the `cache.requests` fanout
  (interim consume-and-ACK only; no RPC replies and no storage/article presence yet).
- Loads ACME / Cloudflare / RabbitMQ credentials from MySQL `nntpsharedconfig` (selected columns).

It does **not** implement NNTPD Reader/Transit command sets, PostFilter, Redis quota, or
BackFiller Article Work settlement. Upstream SQL under [schema/](schema/) is not applied by this host.

## Architectural boundaries

| Concern | Owner |
|---------|--------|
| Options bind / validate | `StorageServerOptions`, `StorageServerOptionsValidator` |
| Host entry / JSON | `Program.cs`, `ApplicationJsonConfiguration` |
| Application service order | `StorageServerServiceCollectionExtensions.AddStorageServerHosting` |
| Lifecycle / READY | Common `ApplicationLifecycle` + Storage `SystemdLifecycleNotifier` |
| NNTP TLS listener | `StorageNntpListenerService` |
| Per-connection session | `StorageNntpFeedSession` |
| Shared MySQL row | `StorageServerSharedConfigurationService` |
| `cache.requests` RPC consumers | `StorageCacheRequestsConsumerService` |
| Capacity ads | `StorageServerAdvertisementPublisherService` → `cache.broadcast` |

### Startup order (application services)

Documented in code remarks and registration order:

1. NntpDB  
2. `nntpsharedconfig`  
3. Cloudflare DNS reconciliation  
4. RabbitMQ (connectivity)  
5. `cache.requests` topology + consumer workers  
6. ACME certificates  
7. NNTP feed listener  
8. Advertisement publisher  

Shutdown is the reverse: advertisement stops first; the listener drains accepted connections;
`cache.requests` consumers cancel before RabbitMQ connectivity tears down.
NntpDB does not migrate schema.

## Configuration sources and precedence

Content root is `AppContext.BaseDirectory` (executable directory), not the process working directory.

| Source | Role |
|--------|------|
| `VectorNNTPD.StorageService.json` | Primary host JSON (`{entry assembly name}.json`) |
| Optional `VectorNNTPD.StorageService.{Environment}.json` | Environment overlay when present |
| _(none)_ | RabbitMQ settings come from MySQL `nntpsharedconfig` only |
| Environment variables | Generic Host default environment source (for example `StorageServer__ServerId`, `ConnectionStrings__NntpDB`) plus `AddVectorEnvironmentVariables()` for the shared `VECTOR__` prefix (RabbitMQ/ACME/Cloudflare names documented in [common/configuration.md](common/configuration.md)). Later sources override earlier JSON for the same keys. Bound RabbitMQ user/password and shared ACME/Cloudflare secrets from env are still discarded/projected as described above. |
| Command-line args | Generic Host args after env |
| `/etc/vectornntp/storageservice.env` | systemd `EnvironmentFile` (typically `ConnectionStrings__NntpDB`) |
| MySQL `nntpsharedconfig` | ACME directory URL, renewal days, zone id, DNS suffix, ACME account/password, Cloudflare API key, RabbitMQ username/password |

Bound RabbitMQ username/password from JSON/env are cleared at PostConfigure; live credentials come from
`nntpsharedconfig` after that snapshot is published. Do not log complete options objects.

## Host options (section `StorageServer`)

Required: `ServerId` (1–255), `BindPortTls` (1–65535). `BindPort` defaults to `0` and is never listened on.
FQDN is generated as `cache{ServerId:00}.{DnsSuffix}` after `nntpsharedconfig` projection.

Local JSON still configures bind addresses, listener bounds, `LogDir`, `AcmeStateDir` /
`CertificateDirectory`, graceful shutdown, `CacheRequestsWorkerCount` (default `1`, range
`1`–`64`), and systemd notify options. There is no `DbDir`, `SegmentPools`, or
`SpoolPersistence` section: those belonged to the removed storage subsystem.

## Messaging

- Shared Common `RabbitMqService` connection; username and password come from `nntpsharedconfig`.
- Storage registers connectivity, the `cache.requests` consumer, and the advertisement publisher.
- `cache.broadcast` is a durable fanout declared by the publisher. Advertisements are sent every
  `CacheFleetTopology.AdvertisementInterval` with AMQP expiration. Reader and Transit consume them.
- Capacity fields are placeholder zeros (`NoSpoolCapacityReader`). Do not describe them as real capacity.

### `cache.requests` RPC

| Element | Contract |
|---------|----------|
| Exchange | Durable fanout `cache.requests` (`CacheFleetTopology.RequestsExchangeName`) |
| Queue | One durable non-exclusive queue per Storage instance: `cache.{normalized-fqdn}` via `CacheFleetTopology.BuildStorageServerRequestQueueName` (for example `cache.cache01.usenet.ninja`) |
| Binding | Queue bound to the fanout; routing key is empty |
| Queue type | Same Hosts rule as BackFiller Article Work: one configured RabbitMQ host → classic; two or more → quorum (`x-quorum-initial-group-size` = unique host count) |
| Queue arguments | Reuse shared `RabbitMqOptions` Article Work knobs: `x-max-length` (`ArticleWorkQueueMaxLength`, default `10000`), `x-message-ttl` (`ArticleWorkQueueMessageTtlMilliseconds`, default `60000`), quorum-only `x-delivery-limit` (`ArticleWorkDeliveryLimit`, default `5`). No dead-letter exchange or queue |
| Workers | `StorageServer:CacheRequestsWorkerCount` concurrent consumers on the **same** instance queue (default `1`). Each worker owns an independent consume channel. Prefetch is `RabbitMQ:ConsumerPrefetchCount` (default `1`) |
| Wire (inbound) | Reader/Transit publish RPC lookup requests (JSON body, `CorrelationId`, `ReplyTo`). Storage currently **does not** publish `StorageArticleLookupResponse` or any other RPC reply |
| Settlement | Explicit manual ACK after the delivery is accepted by the interim processor (receive → log → ACK). No response publication is part of settlement. Cancellation before ACK leaves the delivery unsettled. At-least-once; not exactly-once |
| Interim handler | Consume-and-ACK only. `ReplyTo` is ignored. CorrelationId is logged when present. Request consumption and RPC response publication are separate responsibilities; outcome-dependent replies require storage lookup and are not implemented yet |
| Startup readiness | Topology declare (exchange → queue → bind) and worker start complete before this application service reports started; the host reaches Running only after all application services (including these consumers) are ready |
| Recovery | Connection replacement redeclares topology and restarts workers. A worker/channel fault faults `Execution` so the lifecycle manager can stop the host |

## Temporary boundaries

| Operation | Current behaviour |
|-----------|-------------------|
| `ARTICLE` | `500 Storage unavailable` (does not imply the article is missing from a cache) |
| `TAKETHIS` | Body drained, then `500 Storage unavailable` (never `239`) |
| `QUIT` | Normal close |
| Spool / SQLite index / segment pools | **Removed** — not present in this host |

## Logging and systemd

See [logging.md](logging.md) and [systemd.md](systemd.md). READY is sent once when
`ApplicationLifecycle` reaches `Running`.
