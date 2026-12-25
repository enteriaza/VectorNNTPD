# NumberingService deployment

This is a rollback-free fresh install of the Native AOT NumberingService package. There is no previous NumberingService deployment format to preserve.

## Prerequisites

- Windows x64 or Linux x64 host.
- Reachable MySQL `NntpDB` with `nntpgroups` and `nntpsharedconfig`.
- Reachable RabbitMQ from `nntpsharedconfig`, or a complete `VECTORNNTP_NUMBERING_RABBITMQ_*` development override.
- Reachable Redis for heartbeat key `nntpd:numbering:hb`.
- **Deploy exactly one NumberingService host.** Use one local durable filesystem and one authoritative data directory. Do not place `allocator.sqlite` on a network filesystem. Do not run a second host with an independent SQLite database. SQLite does not provide cross-host fencing.
- The service user must own the data directory. Directories are created mode `0750`. Monitor free space on that filesystem. Keep numbering backups on a different disk with a documented retention policy.
- Production hosts do not start `--overviewdb-simulator`.

The shipped JSON Redis host `198.18.0.70` is the lab default. A production install must override Redis host and port.

## Package

```powershell
.\tools\Publish-Release.ps1 -Platform win-64
.\tools\Publish-Release.ps1 -Platform linux-64
```

Outputs:

```text
release/win-64/numbering/VectorNNTPD.NumberingService.exe
release/win-64/numbering/VectorNNTPD.NumberingService.json
release/linux-64/numbering/VectorNNTPD.NumberingService
release/linux-64/numbering/VectorNNTPD.NumberingService.json
release/linux-64/numbering/vectornntp-numbering.service
release/linux-64/numbering/numbering.env.example
release/linux-64/numbering/README.md
```

The executable is Native AOT. Do not host a managed `VectorNNTPD.NumberingService.dll` with `dotnet`. The Linux package also contains `libe_sqlite3.so`. Install that native library beside the executable. Without it the process fails closed at startup with `DllNotFoundException` for `e_sqlite3`.

## Linux install

Run from the `numbering/` package directory.

```bash
sudo groupadd --system vectornntp || true
sudo useradd --system --gid vectornntp --home-dir /opt/vectornntp --shell /usr/sbin/nologin vectornntp || true
sudo install -d -o root -g root -m 0755 /opt/vectornntp /opt/vectornntp/numbering
sudo install -o root -g root -m 0755 VectorNNTPD.NumberingService /opt/vectornntp/numbering/VectorNNTPD.NumberingService
sudo install -o root -g root -m 0755 libe_sqlite3.so /opt/vectornntp/numbering/libe_sqlite3.so
sudo install -o root -g root -m 0644 VectorNNTPD.NumberingService.json README.md /opt/vectornntp/numbering/
sudo install -d -o vectornntp -g vectornntp -m 0750 /opt/vectornntp/numbering/logs /opt/vectornntp/numbering/numbering /opt/vectornntp/numbering/numbering/checkpoints
sudo install -d -o root -g root -m 0755 /etc/vectornntp
sudo install -o root -g root -m 0600 numbering.env.example /etc/vectornntp/numbering.env
sudo install -o root -g root -m 0644 vectornntp-numbering.service /etc/systemd/system/vectornntp-numbering.service
sudo systemctl daemon-reload
```

`ProtectSystem=strict` makes the install tree read-only except `ReadWritePaths`. The SQLite allocator database and process lock live under `/opt/vectornntp/numbering/numbering/`. Checkpoints live under `/opt/vectornntp/numbering/numbering/checkpoints`. Logs live under `/opt/vectornntp/numbering/logs`. The systemd unit already grants write access to `/opt/vectornntp/numbering/numbering`.

Edit the environment file as root. Do not print it, commit it, or leave it world-readable.

```bash
sudoedit /etc/vectornntp/numbering.env
```

Required values:

```text
ConnectionStrings__NntpDB=Server=REPLACE_WITH_MYSQL_HOST;User ID=REPLACE_WITH_MYSQL_USER;Password=REPLACE_WITH_MYSQL_PASSWORD;Database=REPLACE_WITH_DATABASE_NAME
Redis__Host__0=REPLACE_WITH_REDIS_HOST
Redis__Port=REPLACE_WITH_REDIS_PORT
```

RabbitMQ hosts, port, TLS, vhost, and credentials come from MySQL `nntpsharedconfig`. JSON, `VECTOR__*`, and this environment file do not override that snapshot unless the dedicated `VECTORNNTP_NUMBERING_RABBITMQ_*` development variables are all set.

`DOTNET_ENVIRONMENT=Production` is set by the unit.

Enable and start:

```bash
sudo systemctl enable --now vectornntp-numbering.service
sudo systemctl status vectornntp-numbering.service
```

The unit is `Type=notify` and is not a template. systemd therefore starts one `vectornntp-numbering.service` instance. Accidental duplicate startup on the same host fails closed on `allocator.lock`. That lock does not protect a second machine. NumberingService sends `READY=1` once after `ApplicationState.Running`. `TimeoutStartSec` is 180 seconds. Stop uses `SIGTERM` and `TimeoutStopSec=60`, which is above the shipped 30-second graceful shutdown.

## Windows install

Copy `VectorNNTPD.NumberingService.exe` and `VectorNNTPD.NumberingService.json` to the install directory. Create writable `logs` and `numbering\checkpoints` directories. Supply `ConnectionStrings__NntpDB` and Redis overrides in the process environment. Run the Native AOT executable. The host also supports Windows Service registration through `AddWindowsService`.

## Verification

1. `systemctl is-active vectornntp-numbering` reports `active`.
2. File logs under `logs/` show ownership acquisition, topology declaration, consumer start, and Healthy heartbeat.
3. Redis `GET nntpd:numbering:hb` returns a 42-byte NMHB value with TTL near 2 seconds.
4. `{DataDirectory}/allocator.lock` is held and SQLite `numbering_owner` stores the current instance and an unexpired lease.
5. RabbitMQ management shows one NumberingService connection named `VectorNNTPD.NumberingService:{machine}` with Common client properties `application`, `application_version`, `connected_at`, `machine`, `os_version`, `platform`, `process_id`, and `runtime`.
6. NumberingService declares `numbering.input`, `numbering.callback`, `numbering.dlq`, `overviewdb.numbering.input`, and `overviewdb.numbering.snapshot`. It does not declare `numbering.reply.*`. Producers own those reply queues.

## Shutdown and restart

```bash
sudo systemctl stop vectornntp-numbering.service
```

Graceful stop drains work, writes checkpoints, expires the matching owner lease, and publishes heartbeat `Unavailable` or deletes the key. An immediate `systemctl start` can take ownership because the lease is already expired. After a crash, wait `LeaseSeconds` (shipped 15) before starting again. `Restart=on-failure` does the same wait through process restart; it does not bypass fencing.

## Upgrade and fresh replacement

Stop the unit, replace the Native AOT executable, `libe_sqlite3.so`, and JSON, keep `logs/`, `numbering/allocator.sqlite`, `numbering/membership.sqlite`, and `numbering/checkpoints/`, then start the unit. Checkpoint files from the previous generation remain valid only when they match group identity, `ReservedHigh`, and a contiguous cursor. Do not replace `membership.sqlite` with an empty file.

SQLite is the only coordination authority. The retired MySQL numbering coordination tables are not used, and there is no dual-write mode.

A fresh replacement on a new host must restore a coordinated backup of `allocator.sqlite`, `membership.sqlite`, `allocator.hwm`, `backup.manifest`, and `checkpoints/`, or keep the service stopped until reservation and membership state can be restored without lowering `reserved_high`. Starting an empty SQLite database on a new host is not a safe substitute for that restore. After disk or host loss, follow the restore procedure in [operations.md](operations.md). Do not start a second host against a copied-but-still-live data directory.
