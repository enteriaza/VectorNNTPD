# VectorNNTPD.Common

Shared library imported from `VectorNNTPD.Common` into `src/VectorNNTPD.Common`. The assembly and root namespace remain `VectorNNTPD.Common`. Tests live in `tests/VectorNNTPD.Common.Tests` and reference this project.

The library owns reusable implementations. It does not own application topology, host startup order, NNTP session/command servers, or a second copy of any host.

ReaderService and TransitService consume Common for ACME/Cloudflare/NntpDB/articles/RabbitMQ connectivity/logging sinks, but keep duplicated NNTP server code inside each host project (see [../nntpd-reader-transit.md](../nntpd-reader-transit.md) and [../README.md](../README.md)).

## What this library contains

- ACME account, DNS-01, issuance, journal, and certificate publication (`VectorNNTPD.Common.Acme`)
- Cloudflare DNS API client and A/AAAA reconciliation (`VectorNNTPD.Common.Cloudflare`)
- Authoritative DNS queries for DNS-01: NS discovery and UDP/TCP TXT lookup (`VectorNNTPD.Common.Dns`)
- Bind-address expansion and eligibility (`VectorNNTPD.Common.Networking`)
- High-performance listening socket and duplex pipeline transport (`VectorNNTPD.Common.Networking.Listeners` / `Transport`): `SocketAcceptListener`, `NntpConnection`, pipe options, outbound rate limiter, and `NntpConnectionStream` for stream-shaped session adapters. Reader, Transit, Storage, and BackFiller NNTP listeners consume this shared implementation. NNTP session/command servers stay in the host projects.
- Options types those hosts adapt into (`VectorNNTPD.Common.Configuration`), including `ApplicationFqdn`, `ServerIdRules`, `VectorEnvironment`, `ApplicationLocalPath`, and `ApplicationJsonConfiguration`. Relative paths must stay inside the application base after `Path.GetFullPath` normalization. Rooted paths stay rooted. The check does not follow symlinks or junctions. StorageService keeps a separate `StorageRelativePath` helper for joining validated leaf segments under spool/sysfs bases; that is not a substitute for `ApplicationLocalPath`. See [configuration.md](configuration.md#application-local-and-storage-relative-paths). The JSON helper removes Generic Host `appsettings` sources and registers `{entry assembly}.json`. RabbitMQ settings are MySQL-exclusive (`nntpsharedconfig`); there is no shared RabbitMQ JSON file.
- NntpDB connection options and MySQL session (`VectorNNTPD.Common.NntpDb`)
- Article content primitives: parser, `ArticleRecord`, `ArticleId`, classification, yEnc validation, OverviewDB protobuf codec, canonicaliser, and publisher journal (`VectorNNTPD.Common.Articles`)
- RabbitMQ connectivity: options, connection lifecycle, and channel adapters (`VectorNNTPD.Common.Messaging.RabbitMq`)
- Redis connectivity: options, one shared connection, GET/SET, native TTL, cooldown circuit, and recovery probe (`VectorNNTPD.Common.Redis`)
- Host logging engine and rolling gzip file logging: `HostFileLogging`, `HostLoggingOptions`, `GzipRollingFileSink`, `GzipLogFileCompressor`, `ActiveLogFileWriter`, and `PeriodicFileFlushSink` (`VectorNNTPD.Common.Logging`). BackFiller and StorageService select targets via `{Host}:Logging`; Reader/Transit still use their own Serilog JSON hosts.
- StorageServer cache-fleet advertisement and lookup wire contracts (`VectorNNTPD.Common.Messaging.Cache`). BackFiller does not declare or consume those exchanges. Article Work checks listener FQDN and port with `CacheEndpointFields`.

RabbitMQ exchange, queue, and binding declaration stays with the application. Article Work and Management HTTP stay with the application. Common does not declare them.

## Documents migrated with the library

| Destination | Source in VectorNNTP |
|---|---|
| [ArticleRecord.md](ArticleRecord.md) | `docs/ArticleRecord.md` |
| [architecture.md](architecture.md) | Common-owned passages in `docs/architecture.md` |
| [configuration.md](configuration.md) | Common-owned passages in `docs/configuration.md` |
| [systemd-host-abstraction.md](systemd-host-abstraction.md) | Design proposal only (not implemented); compares Storage and BackFiller systemd stacks |

Paths inside the copied articles point at `src/VectorNNTPD.Common` and `tests/VectorNNTPD.Common.Tests`. References to NNTPD or StorageServer projects name those repositories; they are not projects in BackFiller.

The yEnc fixture notes shipped with the tests remain at `tests/VectorNNTPD.Common.Tests/Fixtures/SabctoolsYEnc/README.md`.
