# VectorNNTPD — systemd deployment guide

Linux systemd installation and operations for the two production hosts in
`VectorNNTPD.slnx`: **BackFillerService** and **StorageService**.

This document covers Type=notify readiness, STOPPING, optional watchdog, journald,
and unit hardening. It does **not** replace the full install ceremony in
[../README.md](../README.md) (account creation, `install` modes, environment-file
secrets handling). It does **not** cover NNTP listeners, RabbitMQ topology, Article Work,
or NNTP TLS listener details — see [architecture.md](architecture.md) and [storage.md](storage.md).

Both hosts share the same *operational* systemd contract (Type=notify, READY/STOPPING,
optional WatchdogSec, journald) but keep **distinct** readiness and notify-failure
semantics. Do not assume identical internal state machines. A design-only comparison of
extracting a shared kit is in
[common/systemd-host-abstraction.md](common/systemd-host-abstraction.md) (**proposal only**).

Upstream `VectorNNTP.NNTPD` units and install paths are **not** documented here.

---

## Shared facts

| Item | Value |
|------|-------|
| Publish | `pwsh -File tools/Publish-Release.ps1 -Platform linux-64` → `release/linux-64/` (flat Native AOT layout per host + unit/env examples; RabbitMQ from MySQL) |
| Service account | `vectornntp` / group `vectornntp` (may be shared by both trees under `/opt/vectornntp`) |
| Unit type | `Type=notify`, `NotifyAccess=main` |
| Watchdog in shipped units | `WatchdogSec` **commented out** until readiness is validated on the host |
| Secrets | `ConnectionStrings__NntpDB` in `/etc/vectornntp/*.env`; RabbitMQ/ACME/Cloudflare from `nntpsharedconfig` (not invented in the unit) |

Detection limitations (both hosts):

- Non-Linux: systemd notify/watchdog inactive; Windows Service registration still applies on Windows.
- Interactive Linux without `NOTIFY_SOCKET`: ordinary `dotnet run` is unaffected.
- `NOTIFY_SOCKET` is consumed by `Microsoft.Extensions.Hosting.Systemd` when the notifier is constructed; application code uses the host notify bridge, not a later re-read of the environment variable.
- Application configuration never overrides the systemd-supplied watchdog deadline (`WATCHDOG_USEC`).

---

## BackFillerService

### Paths and unit

| Item | Value |
|------|-------|
| Install root | `/opt/vectornntp/backfiller` |
| Executable | `VectorNNTPD.BackFillerService` |
| Primary JSON | `VectorNNTPD.BackFillerService.json` |
| Unit | `deploy/systemd/vectornntp-backfiller.service` → `/etc/systemd/system/` |
| Environment file | `EnvironmentFile=-/etc/vectornntp/backfiller.env` |
| `ReadWritePaths` | `logs/`, `certs/` |
| `UMask` | `0027` |
| `TimeoutStartSec` / `TimeoutStopSec` | 180 / **630** (shipped) |

Follow [../README.md](../README.md#linux-service) for the authoritative `install` sequence,
environment-file permissions (`root:root` `0600`), and secret-handling rules. Do not
`chown -R` the install tree to `vectornntp`.

### Host memory

Size the BackFiller host (or its cgroup / container memory limit) for **at least 16 GiB** when using the default 4 GiB article-retention budget. Startup still accepts **8 GiB** as the technical minimum; that is not the production recommendation. Details and the distinction between the retention accounting ceiling and process memory: [configuration.md](configuration.md#host-physical-memory).

### File and directory permissions

BackFiller does not set Unix modes itself. The active log file, rolled `.gz` archives, and ACME
state under `certs/` are created with the .NET defaults (`0666` for files, `0777` for directories),
and the process umask removes bits from those requests. Without a `UMask=` line systemd uses
`0022`, which leaves new logs world-readable (`0644`) and new directories `0755`.

The shipped unit sets `UMask=0027`. Files the service creates are normally `0640`
(owner `vectornntp` read/write, group `vectornntp` read, no access for others), and directories it
creates are normally `0750`. The filesystem or an ACL can still change the result.

The umask applies only when the service creates a file or directory. It does not change the mode of existing
files or directories, including log files written before this setting and directories created by
the install step (`install -d … -m 0750`). The current day's active log keeps its mode until it
rolls. A process started outside this unit (for example from a shell or under another service
manager) uses that environment's umask instead.

When deploying this unit to an existing host, inspect the log and certificate trees and correct
any entry that grants access to others. For example:

```bash
sudo find /opt/vectornntp/backfiller/logs /opt/vectornntp/backfiller/certs -perm /o=rwx -ls
sudo chmod 0750 /opt/vectornntp/backfiller/logs /opt/vectornntp/backfiller/certs
sudo find /opt/vectornntp/backfiller/logs /opt/vectornntp/backfiller/certs -type f -exec chmod o-rwx {} +
```

Confirm the loaded value with `systemctl show -p UMask vectornntp-backfiller.service` after
`systemctl daemon-reload`.

### Application options (`BackFiller:Systemd`)

| Option | Default | Meaning |
|--------|---------|---------|
| `EnableWatchdog` | `true` | Allow keep-alives when systemd set `WatchdogSec=` / `WATCHDOG_USEC` |
| `ReportLifecycleStatus` | `true` | Send `STATUS=` on Generic Host lifetime transitions |
| `NotifyReadyOnApplicationRunning` | `true` | Send `READY=1` after hosted services have started (see below) |
| `NotifyStoppingOnApplicationShutdown` | `true` | Send `STOPPING=1` when graceful shutdown begins |
| `WatchdogIntervalFraction` | `0.5` | Heartbeat interval as a fraction of the systemd deadline (validated ~0.05–0.9) |

Align `TimeoutStopSec` with `BackFiller:Shutdown:GracePeriodSeconds` (shipped grace 30; validated maximum 600).
The shipped unit uses `TimeoutStopSec=630` so a site that raises grace toward the maximum is not
SIGKILLed mid-drain. Keep `TimeoutStopSec` at least `GracePeriodSeconds + 30`.

First-production shutdown and recovery checklist: [backfiller-production.md](backfiller-production.md).

### Readiness and notify failure

- Ready boundary: Generic Host `ApplicationStarted` (all `IHostedService.StartAsync` succeeded, including work owned through `ApplicationServiceManager`). Implementation: `SystemdLifecycleNotifier` under `Hosting/Systemd/`.
- READY does **not** wait for every external provider NNTP session to be connected.
- Startup failure never reports ready; the process exits non-zero.
- Ready retries on unhealthy or handled notify failure until success, shutdown, or dispose.
- Notify failures are **logged and swallowed** so a broken notify socket does not crash the process. Missing `READY=1` / keep-alives can still trip systemd timeouts when configured.
- Watchdog keep-alives run only while `IApplicationHealth` reports healthy for watchdog (host started, shutdown not begun, no unexpected supervised `IApplicationService` termination / related sticky unhealthy conditions).

### Logging under systemd

Shipped file destination: `BackFiller:Logging:File:LogDir=logs`. Console Serilog sink is off unless `--console`. See [logging.md](logging.md).

```bash
sudo journalctl -u vectornntp-backfiller.service -f
sudo systemctl status vectornntp-backfiller.service --no-pager
```

---

## StorageService

Architecture, configuration keys, and persistence: [storage.md](storage.md).  
NNTP feed commands: [storage-nntp-feed.md](storage-nntp-feed.md).

### Paths and unit

| Item | Value |
|------|-------|
| Install root | `/opt/vectornntp/storageservice` |
| Executable | `VectorNNTPD.StorageService` |
| Primary JSON | `VectorNNTPD.StorageService.json` |
| Unit | `deploy/systemd/vectornntp-storageservice.service` → `/etc/systemd/system/` |
| Environment file | `EnvironmentFile=-/etc/vectornntp/storageservice.env` |
| `ReadWritePaths` | `logs/`, `certs/`, `db/`, `spool/` |
| `TimeoutStartSec` / `TimeoutStopSec` | 180 / 60 (shipped) |

Mirror the BackFiller install pattern: root-owned binary and JSON; `vectornntp`-owned writable directories; `storageservice.env.example` → `/etc/vectornntp/storageservice.env` mode `0600`. Create `db/` and `spool/` before enable.

Example skeleton (adjust if README Storage steps are extended later):

```bash
sudo install -d -o root -g root -m 0755 /opt/vectornntp /opt/vectornntp/storageservice
sudo install -o root -g root -m 0755 VectorNNTPD.StorageService /opt/vectornntp/storageservice/VectorNNTPD.StorageService
sudo install -o root -g root -m 0644 VectorNNTPD.StorageService.json README.md /opt/vectornntp/storageservice/
sudo install -d -o vectornntp -g vectornntp -m 0750 \
  /opt/vectornntp/storageservice/logs \
  /opt/vectornntp/storageservice/certs \
  /opt/vectornntp/storageservice/db \
  /opt/vectornntp/storageservice/spool
sudo install -o root -g root -m 0600 storageservice.env.example /etc/vectornntp/storageservice.env
sudo install -o root -g root -m 0644 vectornntp-storageservice.service /etc/systemd/system/vectornntp-storageservice.service
sudo systemctl daemon-reload
sudoedit /etc/vectornntp/storageservice.env   # replace REPLACE_WITH_ placeholders
sudo systemd-analyze verify vectornntp-storageservice.service
sudo systemctl enable --now vectornntp-storageservice.service
```

### Application options (`StorageServer:Systemd`)

| Option | Default | Meaning |
|--------|---------|---------|
| `EnableWatchdog` | `true` | Allow keep-alives when systemd configured a watchdog |
| `NotifyReadyOnApplicationRunning` | `true` | Send `READY=1` when lifecycle reaches `Running` |
| `WatchdogIntervalFraction` | `0.5` | Heartbeat fraction of systemd deadline (same validation band as BackFiller) |

Align `TimeoutStopSec` with `StorageServer:GracefulShutdownTimeout` (shipped `00:00:30`).

### Readiness and notify failure

- Ready boundary: Common `ApplicationLifecycle` transition to `ApplicationState.Running` after successful application-service initialization, with host `ApplicationStarted` and `IApplicationHealth.IsHealthyForWatchdog`. Implementation: Storage `SystemdLifecycleNotifier`.
- Startup failure never reports ready.
- Transient READY notify failures are retried until readiness succeeds or shutdown/disposal suppresses it; broken notify after a hard failure path is logged.
- Watchdog keep-alives require:
  - lifecycle `Running`;
  - no unexpected supervised-service termination;
  - shutdown not requested;
  - a **served** TLS certificate (the identity published for new handshakes) that has been observed as available and is still within its validity window.

#### Served-certificate watchdog health

Storage is TLS-only. `IApplicationHealth` tracks the certificate Common ACME publishes through `IAcmeCertificatePublisher` / `TlsCertificateContextProvider`, not merely whether a PFX file exists on disk.

- ACME must successfully **renew and publish** a replacement before the currently served leaf reaches `NotAfter`. Renewal-due while the served leaf remains valid does **not** by itself make health unhealthy.
- At `now >= NotAfter` (and when no usable served identity has been observed, or the served identity is unreadable), `IsHealthyForWatchdog` is false even if the lifecycle remains `Running`, the accept loop continues, and an in-memory certificate object still exists.
- Each health read re-checks recorded not-before/not-after against the process clock so expiry fails closed between ACME renewal intervals.
- Successful publication of a usable replacement updates the observed expiry and restores health without a process restart.
- A disk renewal that fails to publish does not change the served identity; health continues to follow the previously published leaf until it expires or a publish succeeds.

### Logging under systemd

Shipped `StorageServer:Logging:File:LogDir=logs`. Console Serilog sink is off unless `--console`. See [logging.md](logging.md).

```bash
sudo journalctl -u vectornntp-storageservice.service -f
```

---

## Deliberate differences

| Topic | BackFiller | StorageService |
|-------|------------|----------------|
| Ready trigger | `IHostApplicationLifetime.ApplicationStarted` | `ApplicationLifecycle` → `Running` (+ host ApplicationStarted) |
| Ready retry | Yes (until healthy + notify succeeds) | Yes for transient READY notify failures |
| Notify failure | Log + swallow | Log (+ READY retry); hard paths fail closed |
| Certificate watchdog | `AcmeCertificateWatchdog` → served identity | Same Common observation contract; Storage `AcmeCertificateWatchdog` |
| Lifecycle owner | `ApplicationServiceManager` + hosted services | `ApplicationLifecycle` + application services |
| Writable paths | `logs`, `certs` | `logs`, `certs`, `db`, `spool` |
| Install path | `/opt/vectornntp/backfiller` | `/opt/vectornntp/storageservice` |

---

## Troubleshooting

### Failure to start

```bash
sudo systemctl status vectornntp-backfiller.service --full
sudo journalctl -u vectornntp-backfiller.service -b --no-pager
# same pattern for vectornntp-storageservice.service
```

Check publish layout, execute bit, options validation, missing `ConnectionStrings__NntpDB`, and writable directory ownership under `ProtectSystem=strict`.

### Readiness notification timeouts

Symptoms: `TimeoutStartSec` exceeded, unit never becomes active.

- Confirm `Type=notify` and that the process is the main PID.
- Confirm initialization reaches the host-specific ready boundary (BackFiller: hosted services started; Storage: lifecycle `Running`).
- ACME / RabbitMQ / listener bind can legitimately need a higher `TimeoutStartSec` (shipped 180).

### Watchdog-triggered restarts

Leave `WatchdogSec` unset until ready has been proven. Then confirm `EnableWatchdog=true` and that health remains true. Unexpected supervised-service termination stops keep-alives by design.

### Shutdown timeouts

BackFiller's shipped unit already sets `TimeoutStopSec=630` (covers the 600 s grace maximum plus margin).
Raise Storage `TimeoutStopSec` when raising Storage `GracefulShutdownTimeout`. Never set either host's
`TimeoutStopSec` below its configured grace plus a small exit margin.

### Permission problems

Confirm `User=`/`Group=`, that `ReadWritePaths` directories exist and are writable by `vectornntp`, and that binaries/JSON remain root-owned and not world-writable.

### Running outside systemd

Interactive `dotnet run` must not send watchdog keep-alives. If `NOTIFY_SOCKET` is accidentally set in a developer shell, remove it.

## Security notes

- Do not run as root.
- Prefer environment files with restrictive permissions over embedding secrets in the unit.
- Do not paste connection strings or `nntpsharedconfig` secrets into tickets or logs.
- Do not run `systemctl show -p Environment` when diagnosing production hosts.
