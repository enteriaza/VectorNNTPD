# VectorNNTPD — Logging (Serilog)

Serilog is the **only** logging implementation for both production hosts in this solution
(`VectorNNTPD.BackFillerService` and `VectorNNTPD.StorageService`). Application code uses
`Microsoft.Extensions.Logging.ILogger<T>`; those resolve to Serilog sinks.

This document describes **current** BackFiller and StorageService behaviour. It does **not**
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

Do not re-add `AddConsole`, `AddDebug`, or `AddEventLog` as MEL providers. Both hosts clear
MEL providers and remove the default `ILoggerFactory` before registering Serilog.

`AddSystemd()` remains for systemd lifetime and notify support only. Any Microsoft console
formatter registration it may add is stripped afterward; Serilog owns console formatting when
a console sink is enabled.

## Shared host logging engine

Neither BackFiller nor StorageService reads a `Serilog` JSON section for sink construction.
The bindable surface is `{Host}:Logging` (`BackFiller:Logging` or `StorageServer:Logging`).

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

## Host comparison

| Topic | BackFiller | StorageService |
|-------|------------|----------------|
| Engine | Common `HostFileLogging` | Same |
| Config keys | `BackFiller:Logging` | `StorageServer:Logging` |
| Console by default | Off (`--console`) | Off (`--console`) |
| Async `blockWhenFull` | `false` (drop) | `false` (drop) |
| Optional syslog / RabbitMQ log targets | Yes | Yes |
| Shared gzip file implementation | Common `GzipRollingFileSink` | Same |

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

