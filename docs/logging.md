# VectorNNTPD — Logging (Serilog)

Serilog is the **only** logging implementation for the production hosts documented here:
`VectorNNTPD.BackFillerService`, `VectorNNTPD.StorageService`, `VectorNNTPD.OverviewDbService`,
and `VectorNNTPD.NumberingService`.
Application code uses `Microsoft.Extensions.Logging.ILogger<T>`; those resolve to Serilog sinks.

This document describes **current** BackFiller, StorageService, OverviewDbService, and NumberingService behaviour.
Reader and Transit also configure Serilog in their host logging facades. It does **not**
document INN `news` / Path-survey (`inpaths`) streams; those belong to upstream
`VectorNNTP.NNTPD` and are not hosts in `VectorNNTPD.slnx`.

Shared host logging engine and rolling-file primitives live in `VectorNNTPD.Common.Logging`
(`HostFileLogging`, `HostLoggingOptions`, `GzipRollingFileSink`, compressor, active-file writer,
periodic flush). Prefer `LoggerMessageAttribute` + partial methods for application messages; keep
structured property names and do not preformat them into the message string. See
[architecture.md](architecture.md#source-generated-structured-logging).

## Abstractions vs implementation

| Layer | Role |
|-------|------|
| `ILogger<T>` / `ILoggerFactory` | Application and framework logging API |
| `SerilogLoggerFactory` | Exclusive MEL factory registered by `AddSerilog` |
| Common `HostFileLogging` | Code-owned sink graph (file / optional console / syslog / RabbitMQ) |
| Serilog sinks | Destinations selected by each host’s `*:Logging` section |

Do not re-add `AddConsole`, `AddDebug`, or `AddEventLog` as MEL providers. These hosts clear
MEL providers and remove the default `ILoggerFactory` before registering Serilog.

`AddSystemd()` remains for systemd lifetime and notify support only. Any Microsoft console
formatter registration it may add is stripped afterward; Serilog owns console formatting when
a console sink is enabled.

## Shared host logging engine

Neither BackFiller nor StorageService reads a `Serilog` JSON section for sink construction.
The bindable surface is `{Host}:Logging` (`BackFiller:Logging`, `StorageServer:Logging`, `OverviewDb:Logging`, or `Numbering:Logging`).

| Setting | Default | Meaning |
|---------|---------|---------|
| `LogLevel` | `Information` | Serilog minimum applied to enabled targets (`Verbose`…`Fatal`) |
| `LogRetentionDays` | `14` | Daily file retention when the File target is enabled (range 1–3650) |
| `Json` | `false` | When true, enabled text-capable sinks use JSON formatting |
| `File:Enabled` | `true` | Rolling gzip file sink |
| `File:LogDir` | `logs` | Directory; required when File is enabled. Relative paths use Common `ApplicationLocalPath` against the application binary directory |
| `Syslog:Enabled` | `false` | Optional UDP/TCP syslog |
| `RabbitMQ:Enabled` | `false` | Optional publish via existing `IRabbitMqService` (`Exchange` / `RoutingKey`; broker credentials stay in `nntpsharedconfig`) |

Sink graph construction is code-owned (`HostFileLogging`) for Native AOT / single-file safety.
It does not call `ReadFrom.Configuration`.

### Console

The console sink is **off** unless the process is started with `--console`. Ambient
`SourceContext` enrichment and rendering require `--log-context`. Under the shipped systemd
units, journald still receives stdout/stderr from the process, but Serilog does not write
application events to the console sink by default.

### File sink behaviour

- Rolling path: `{LogDir}/{entry assembly name}-yyyyMMdd.log` (Serilog day token `-.log`).
- Daily roll; `rollOnFileSizeLimit` is false (no size-based roll).
- Completed days are gzip-compressed (`CompressionLevel.Fastest`) via Common
  `GzipRollingFileSink`; the active file is never compressed or deleted.
- Async wrapper: buffer size `50000`, **`blockWhenFull: false`** so a stalled file sink drops
  excess events instead of blocking protocol-path loggers.
- File sink is buffered with about a one-second flush interval.

### RabbitMQ logging

When enabled, events publish through Common `RabbitMqLogEventSink` on the process
`IRabbitMqService` connection (same Async buffer / drop policy as the file sink). Topology
is not declared by the sink. Shipped routing keys: `VectorNNTP` (shared default / BackFiller) and `storage` (StorageService override).

### Syslog

Optional UDP or TCP (`useTls: false` for TCP). Application name is the entry assembly name.

### Bootstrap and shutdown

`Program` assigns a bootstrap logger before the host is built so configuration and construction
failures are recorded, then flushes on shutdown (`Log.CloseAndFlushAsync`). After `host.Build()`,
an Information “logging initialized” event proves the Serilog factory is live (no secrets).
`--console` installs auto-flush stdout and restores it on exit.

## BackFillerService

Configuration section: `BackFiller:Logging` in `VectorNNTPD.BackFillerService.json`
(see [configuration.md](configuration.md)). Thin facades
(`BackFillerFileLogging`, `BackFillerLoggingExtensions`) call Common
`HostFileLogging` / `HostLoggingExtensions` with registration
`("BackFiller:Logging", "VectorNNTPD.BackFillerService")`.

## StorageService

Host architecture and non-logging options: [storage.md](storage.md).

Configuration section: `StorageServer:Logging` in `VectorNNTPD.StorageService.json`
(same keys and defaults as BackFiller). Facade
`StorageServerLoggingExtensions` uses registration
`("StorageServer:Logging", "VectorNNTPD.StorageService")`.

`StorageServer:LogDir` remains a compatibility accessor over `Logging:File:LogDir` for runtime
snapshots; prefer the nested key in new configuration.

## OverviewDbService

Host architecture: [overviewdb/OVERVIEWDB-ARCHITECTURE.md](overviewdb/OVERVIEWDB-ARCHITECTURE.md).

Configuration section: `OverviewDb:Logging` in `VectorNNTPD.OverviewDbService.json`
(same keys and defaults as Storage). Facade
`OverviewDbLoggingExtensions` uses registration
`("OverviewDb:Logging", "VectorNNTPD.OverviewDbService")`.

OverviewDB registers Common `IRabbitMqService` for the optional RabbitMQ log sink. The default
`OverviewDb:Logging:RabbitMQ:Enabled` remains false. Membership RPC does not start or require
RabbitMQ. Enabling that log target loads broker credentials from MySQL `nntpsharedconfig` and
fails startup if the broker cannot connect.

Kill, membership-serve, replacement-tail, and benchmark command-line paths (`--kill-host`, `--kill-ingest`, `--kill-fanout`, `--membership-serve`, `--publish-replacement-tail`, `--bench*`) bypass
the Generic Host and do not initialise Serilog.

Membership RPC events 1800–1808 record listener lifecycle, classified lookup or publish outcomes, bind failure, source rejection, sealed-drain evaluation, and post-drain ingest rejection. Drain evaluation includes partition identity, server identity, generation, seal boundary, drain state, last assigned sequence, last committed sequence, remaining grant, and failure reason. Placement event 1602 records replacement Open tail publication, including newsgroup, predecessor, replacement, server, generation, and grant bounds. Article bodies are not logged.

## NumberingService

Host architecture: [numbering/README.md](numbering/README.md).

Configuration section: `Numbering:Logging` in `VectorNNTPD.NumberingService.json`
(same keys and defaults as Storage, with RabbitMQ routing key `numbering`). Facade
`NumberingLoggingExtensions` uses registration
`("Numbering:Logging", "VectorNNTPD.NumberingService")`.

NumberingService registers Common `IRabbitMqService`. The default
`Numbering:Logging:RabbitMQ:Enabled` remains false. Enabling that log target uses the
process RabbitMQ connection.

Application events 4100–4134 cover runtime lifecycle, ownership, lease loss, topology,
consumer recovery, checkpoint flush and compaction, reservation completion at Debug,
publication uncertainty and mandatory returns, tombstone pressure, callback backlog
pauses, and heartbeat readiness transitions. Message-IDs, article payloads, credentials,
and connection strings are not logged. Per-article allocation does not emit Information
logs.

## Host comparison

| Topic | BackFiller | StorageService | OverviewDbService | NumberingService |
|-------|------------|----------------|-------------------|------------------|
| Engine | Common `HostFileLogging` | Same | Same | Same |
| Config keys | `BackFiller:Logging` | `StorageServer:Logging` | `OverviewDb:Logging` | `Numbering:Logging` |
| Console by default | Off (`--console`) | Off (`--console`) | Off (`--console`) | Off (`--console`) |
| Async `blockWhenFull` | `false` (drop) | `false` (drop) | `false` (drop) | `false` (drop) |
| Optional syslog / RabbitMQ log targets | Yes | Yes | Yes; RabbitMQ sink uses the Common connection owner | Yes; RabbitMQ sink uses the Common connection owner |
| Shared gzip file implementation | Common `GzipRollingFileSink` | Same | Same | Same |

## Under systemd

See [systemd.md](systemd.md). File logs remain under each install tree’s `logs/` (unit
`ReadWritePaths`). Journal queries:

```bash
sudo journalctl -u vectornntp-backfiller.service -f
sudo journalctl -u vectornntp-storageservice.service -f
```

## What this repository does not implement

- INN-compatible `news` disposition log and Path-survey `inpaths` files (upstream NNTPD).
- Operator-configurable INN field order via `outputTemplate` for those streams.
- Microsoft MEL console / debug / event-log providers alongside Serilog.

