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
- Publishes capacity advertisements to RabbitMQ exchange `cache.broadcast` (connectivity only;
  this host does not register Article Work consumers). Capacity fields are placeholder zeros.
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
| Capacity ads | `StorageServerAdvertisementPublisherService` → `cache.broadcast` |

### Startup order (application services)

Documented in code remarks and registration order:

1. NntpDB  
2. `nntpsharedconfig`  
3. Cloudflare DNS reconciliation  
4. RabbitMQ (connectivity)  
5. ACME certificates  
6. NNTP feed listener  
7. Advertisement publisher  

Shutdown is the reverse: advertisement stops first; the listener drains accepted connections.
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
`CertificateDirectory`, graceful shutdown, and systemd notify options. There is no `DbDir`,
`SegmentPools`, or `SpoolPersistence` section: those belonged to the removed storage subsystem.

## Messaging

- Shared Common `RabbitMqService` connection; username and password come from `nntpsharedconfig`.
- Storage registers connectivity and the advertisement publisher only.
- `cache.broadcast` is a durable fanout declared by the publisher. Advertisements are sent every
  `CacheFleetTopology.AdvertisementInterval` with AMQP expiration. Reader and Transit consume them.
- Capacity fields are placeholder zeros (`NoSpoolCapacityReader`). Do not describe them as real capacity.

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
