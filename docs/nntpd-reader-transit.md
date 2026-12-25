# NNTP Reader and Transit hosts

This document describes the migrated NNTP server split in VectorNNTPD. It does not replace BackFiller or StorageService architecture docs.

## Projects

| Project | Role |
|---------|------|
| `VectorNNTPD.Common` | Shared connectivity and domain primitives (ACME, Cloudflare, NntpDB, articles, RabbitMQ connection lifecycle, Redis connection lifecycle, cache-fleet wire types) **and** the authoritative high-performance listen/accept + `System.IO.Pipelines` duplex transport (`SocketAcceptListener`, `NntpConnection`, related pipe/rate-limit helpers). Not an NNTP session/command server library. |
| `VectorNNTPD.ReaderService` | Reader executable **and** Reader NNTP implementation (session/commands, listeners, auth, PostFilter, moderation, email, Redis session state, ingestion, RabbitMQ topology) |
| `VectorNNTPD.TransitService` | Transit executable **and** Transit NNTP implementation (peer DNS/auth, CHECK/TAKETHIS/IHAVE, transit peer state, shared plumbing duplicated for independence) |
| `tests/VectorNNTPD.ReaderService.Tests` | Reader protocol, hosting, PostFilter, session-state, and related tests |
| `tests/VectorNNTPD.TransitService.Tests` | Transit protocol, peer, ingestion, and related tests |

There is **no** `VectorNNTPD.NntpServer` assembly. ReaderService → Common and TransitService → Common only. Shared *listen/pipeline transport* lives in Common. Shared *session/command* plumbing required by both hosts remains **duplicated** into each executable project so neither depends on the other and Common does not become a relocated session monolith.

Configuration section name remains `Nntpd`. Primary JSON is `{entry assembly}.json`, loaded from `AppContext.BaseDirectory` (the executable directory). **All RabbitMQ configuration is stored in MySQL (`nntpsharedconfig`).** JSON files, environment variables, and command-line configuration are not valid sources for RabbitMQ settings.

## Role isolation

- Each host registers only its role via `AddNntpReaderHosting` / `AddNntpTransitHosting`. Opposite-role registration APIs throw `NotSupportedException`.
- FQDN host-label prefixes are `reader` and `transit`.
- Combined / dual-role hosting is not supported in production or tests.

## Protocol gating

Command catalog flags and **CAPABILITIES** advertising follow the host role. MODE READER / MODE STREAM behaviour is role-gated.

### HELP vs CAPABILITIES

**HELP** returns one static multiline syntax inventory for every session (see `Help` remarks and `NntpResponses.HelpComplete`). It lists both reader and transit command forms. That matches the source monolith HELP contract and RFC 3977’s view of HELP as human-readable syntax reference, not an authorization advertisement.

**CAPABILITIES** is the authoritative, role-filtered advertisement. A Reader host omits STREAMING/IHAVE/SPEEDTEST; a Transit host omits READER/MODE-READER/POST. Invoking a command that HELP mentions but CAPABILITIES does not advertise still yields the normal protocol rejection for that role.

## Canonical article bytes

Ingress destuffs transport wire once, then `ArticleRecordFactory` / `NntpArticleCanonicalMaterializer` materializes CanonicalV1 `ArtData` with Path/Date rewrite and **one storage body stuffing pass** (dest Common contract). Source monolith Common copied destuffed bodies without that pass; VectorNNTPD Common does not. Migrated tests assert the dest CanonicalV1 stuffed-body contract.

## Schema DDL

Operator SQL for Transit catalogue, PostFilter, and `nntpusers` account-art-type lives under `docs/schema/` (`nntptransit.sql`, `postfilter.sql`, `nntpusers-account-art-type.sql`). Apply these on the site MySQL database before enabling features that depend on those tables/columns. There is no in-process migrator. See [schema/README.md](schema/README.md). Do not invent production DDL beyond the checked-in scripts.

## Shared code vs Common

Common owns ACME, Cloudflare, NntpDB connectivity, CanonicalV1 article materialization, RabbitMQ connection lifecycle, logging sinks, **and the shared listening-socket / pipeline transport** (`SocketAcceptListener`, `NntpConnection`, `NntpPipeOptions`, `ConnectionByteTransport`, outbound rate limiting used by the transport, `ConnectionClientIdentity` / `PrefixedStream` needed at connection start, and `NntpConnectionStream` for stream-shaped adapters).

Reader and Transit each keep a full NNTP **session/command** tree under their own namespaces (protocol loops, CAPABILITIES, auth, PostFilter, etc.). Storage and BackFiller keep their feed/cache session protocols. Moving those trees into Common would make Common an NNTP server library and is intentionally avoided; creating a separate `NntpServer` assembly is also rejected.

**Transport ownership:** there is one authoritative Pipeline duplex implementation in Common. Reader/Transit plain and TLS listeners, Storage’s NNTP TLS listener, and BackFiller’s cache NNTP TLS listener all execute that implementation for accept and connection I/O. TLS handshake for implicit-TLS listeners is performed by `NntpConnection.StartTlsAsync` (certificate context from Common’s TLS provider). STARTTLS / DEFLATE upgrades remain available on the shared connection for Reader/Transit session commands. Service-specific admission, PROXY preamble parsing (Reader/Transit), TCP buffer/keepalive policy (BackFiller), and I/O progress timeouts (Storage/BackFiller stream adapters) stay in the hosts.

### Consolidation assessment (session trees retained; transport extracted)

Evidence (branch `common-nntpd`): corresponding Reader/Transit `.cs` files still differ mostly by root namespace for the **session/server** tree; role-specific files remain (`Program.cs`, hosting registration, plain/TLS listener **services**, `NntpSession`, CAPABILITIES). The former duplicated `Networking/Transport` + `SocketAcceptListener` copies were extracted into Common and deleted from both hosts.

| Option | Verdict |
|--------|---------|
| **A. Keep duplicated host session trees; share transport in Common** | **Current.** Role isolation and independent Native AOT packages preserved. Transport duplication removed. |
| B. Mass-move Session/PostFilter/Redis into Common | Rejected without an explicit product decision—pulls command graphs into Common with little gain for Storage/BackFiller. |
| C. Dedicated `NntpServer` assembly | Rejected (relocated monolith). |
| D. Linked/shared sources or `#if` | Rejected. |

When fixing bugs in ns-only **session** files, patch both Reader and Transit trees. Transport bugs are fixed once in Common.

## Release package layout

`tools/Publish-Release.ps1` and `.github/workflows/build.yml` publish BackFiller, StorageService, ReaderService, and TransitService as self-contained Native AOT for `win-x64` and `linux-x64`. Each service is an **independent package directory**. Published outputs must not contain a `VectorNNTPD.NntpServer` assembly.

Local release script output:

```text
release/win-64/
  backfiller/   VectorNNTPD.BackFillerService.exe + BackFiller JSON + RabbitMQ JSON
  storage/      VectorNNTPD.StorageService.exe + Storage JSON + RabbitMQ JSON
  reader/       VectorNNTPD.ReaderService.exe + Reader JSON + RabbitMQ JSON
  transit/      VectorNNTPD.TransitService.exe + Transit JSON + RabbitMQ JSON

release/linux-64/
  backfiller/   executable + JSON + RabbitMQ JSON + vectornntp-backfiller.service + backfiller.env.example + README.md
  storage/      executable + JSON + RabbitMQ JSON + vectornntp-storageservice.service + storageservice.env.example + README.md
  reader/       executable + JSON + RabbitMQ JSON + vectornntp-reader.service + reader.env.example + README.md
  transit/      executable + JSON + RabbitMQ JSON + vectornntp-transit.service + transit.env.example + README.md
```

CI artifact roots use the same package names under `.artifacts/win-x64/` and `.artifacts/linux-x64/`.

Role isolation in the package:

- Reader package contains only Reader executable and `VectorNNTPD.ReaderService.json` (not Transit).
- Transit package contains only Transit executable and `VectorNNTPD.TransitService.json` (not Reader).
- Packages do not include RabbitMQ JSON; RabbitMQ comes from MySQL `nntpsharedconfig`.
- Linux packages include only that role’s systemd unit and environment example.
- Secrets and site credentials are never packaged; use `/etc/vectornntp/*.env` and site-edited JSON / `nntpsharedconfig`.

Startup smoke (configuration bind only; no listeners or brokers):

| Host | Env | Config path env | Checkpoint FQDN (ServerId=1) |
|------|-----|-----------------|------------------------------|
| Reader | `VECTORNNTP_READER_STARTUP_SMOKE=1` | `VECTORNNTP_READER_STARTUP_SMOKE_CONFIG` | `reader01.usenet.ninja` |
| Transit | `VECTORNNTP_TRANSIT_STARTUP_SMOKE=1` | `VECTORNNTP_TRANSIT_STARTUP_SMOKE_CONFIG` | `transit01.usenet.ninja` |

Smoke fixtures: `tests/VectorNNTPD.ReaderService.Tests/Fixtures/startup-smoke-reader.json` and `tests/VectorNNTPD.TransitService.Tests/Fixtures/startup-smoke-transit.json`.

## Deployment handoff

Install each role from its package directory alone. Do not merge Reader and Transit into one install tree.

### 1. Install roots

| Role | Package directory | Install root | Executable |
|------|-------------------|--------------|------------|
| Reader | `reader/` | `/opt/vectornntp/reader` | `VectorNNTPD.ReaderService` |
| Transit | `transit/` | `/opt/vectornntp/transit` | `VectorNNTPD.TransitService` |

BackFiller and StorageService remain `/opt/vectornntp/backfiller` and `/opt/vectornntp/storageservice` respectively (packages `backfiller/` and `storage/`).

### 2. Files that must accompany each executable

In the install root (same directory as the executable):

| File | Reader | Transit |
|------|--------|---------|
| Host executable | required | required |
| `VectorNNTPD.ReaderService.json` | required | absent |
| `VectorNNTPD.TransitService.json` | absent | required |
| `README.md` (linux package) | optional documentation | optional documentation |

Configuration is loaded from `AppContext.BaseDirectory` (the executable directory), not from a shared sibling role.

### 3. Environment files and permissions

| Role | Example in package | Installed path | Owner / mode |
|------|--------------------|----------------|--------------|
| Reader | `reader.env.example` | `/etc/vectornntp/reader.env` | `root:root` `0600` |
| Transit | `transit.env.example` | `/etc/vectornntp/transit.env` | `root:root` `0600` |

Unit files install to `/etc/systemd/system/vectornntp-reader.service` and `/etc/systemd/system/vectornntp-transit.service`. Units use `EnvironmentFile=-/etc/vectornntp/<role>.env` (leading `-` means a missing or unreadable file is ignored by systemd; missing keys still fail host validation).

Create writable runtime directories owned by the service account before first start:

```bash
sudo install -d -o vectornntp -g vectornntp -m 0750 /opt/vectornntp/reader/logs /opt/vectornntp/reader/certs
sudo install -d -o vectornntp -g vectornntp -m 0750 /opt/vectornntp/transit/logs /opt/vectornntp/transit/certs
```

Do not `chown -R` the install tree to `vectornntp`. Keep executables and JSON root-owned and not writable by the service account.

### 4. Site-specific binds, ports, FQDNs, and Transit peers

Mandatory site editing (do not invent production values here):

- `Nntpd:ServerId`, DNS suffix / FQDN host label conventions (`reader` / `transit` prefixes).
- Listener bind addresses and ports in the host JSON (and optional `Nntpd__*` environment overrides).
- `Nntpd:OverviewDbJournalDirectory` (default `overviewdb-journal`). Relative values resolve against the application base directory. Each Reader or Transit installation keeps an independent producer identity in this directory.
- `Nntpd:OverviewDbMembershipTimeoutSeconds` (default `30`, range `1`–`300`). Bounds one membership RPC connect and response wait used for catalogue lookup. Transport completion is not OverviewDB membership durability. Production workers check Redis `nntpd:numbering:hb`, publish NMIB, and settle journal work only after OverviewDB lookup confirms the NumberingService article number. Catalogue lookup uses the MySQL-recorded OverviewDB `QueryEndpoint`. That endpoint is plain TCP on a trusted private network; see [`overviewdb/OVERVIEWDB-D5-PRODUCTION-PUBLICATION.md`](overviewdb/OVERVIEWDB-D5-PRODUCTION-PUBLICATION.md) and [`numbering/README.md`](numbering/README.md).
- Transit peer catalogue and related peer DNS/auth settings for Transit hosts only.
- Cloudflare zone identifiers and related DNS publication settings when ACME/DNS features are enabled for the site.

Edit JSON as root after install, or supply overrides in the role environment file. Never commit real site addresses, peer lists, or zone ids.

### 5. Redis, RabbitMQ, and MySQL

| Dependency | Where configured | Notes |
|------------|------------------|-------|
| MySQL (`ConnectionStrings:NntpDB`) | **Mandatory** in `/etc/vectornntp/<role>.env` as `ConnectionStrings__NntpDB` | Placeholder in the example fails at NntpDB startup check; a missing key fails validation earlier. |
| POST `X-Trace` key | MySQL `nntpsharedconfig.xtracekey` only | Central 32-byte AES-256 key as 64 hex characters or Base64. Loaded through `NntpDb` at startup and refreshed with the shared-configuration snapshot. Never log the value. |
| Redis (`Redis` section) | Host JSON / site overrides | Bound by Common `AddRedisInfrastructure`. One shared connection. Session state, transit peer state, PostFilter quotas/history as enabled for the role. Reader also stores a 10-second account-record cache here. HistoryDB and session policy stay in the host. |
| Redis account-cache encryption key | MySQL `nntpsharedconfig.accountcacheencryptionkey` only | Central 32-byte AES-256-GCM key for Redis account-cache values, as 64 hex characters or Base64. Loaded through `NntpDb` at startup and refreshed with the shared-configuration snapshot. Never log the value. |
| RabbitMQ | MySQL `nntpsharedconfig` only (connectivity + workload columns) | Apply connectivity + exclusive DDL before deploy. Do not put broker passwords in Git. |
| Cloudflare / ACME | Site policy via shared config / JSON | Certificate issuance and DNS publication when enabled. |

#### Redis account-cache encryption

Reader caches `nntpusers` account records in Redis for 10 seconds so a burst of logins for one account does not repeatedly query MySQL. The Redis key is `nntpd:account:` followed by the SHA-256 hex digest of the account name. The value is an AES-256-GCM envelope:

| Offset | Length | Content |
|--------|--------|---------|
| 0 | 1 | Envelope version `3` |
| 1 | 12 | Random nonce |
| 13 | 16 | Authentication tag |
| 29 | remainder | Ciphertext of the existing account-cache codec payload |

The envelope version and the Redis key are authenticated associated data. A new nonce is generated for every write. A missing, truncated, plaintext, or tampered value is a cache miss and Reader reloads the account from MySQL. Reader never writes a plaintext account-cache value.

The account-cache key is `nntpsharedconfig.accountcacheencryptionkey`. Reader and Transit load it through `NntpDb` during startup, before listeners accept connections. Startup fails when the column is missing or is not a 32-byte key. The same row is refreshed by the existing 60-second shared-configuration refresh. There is no environment-variable or host-JSON source for this key. Do not configure it independently on individual servers.

Rolling deployment: an upgraded Reader treats a legacy plaintext cache value as a miss and replaces it with an encrypted envelope. An older Reader does not understand envelope version 3 and treats that value as a miss. Authentication continues through MySQL. After every Reader is upgraded, any remaining plaintext entries expire within the unchanged 10-second lifetime. Rotating the key likewise turns existing envelopes into misses for at most 10 seconds.

#### Central X-Trace and account-cache keys

Both cryptographic keys live in the single `nntpsharedconfig` row:

| Column | Purpose | Validation |
|--------|---------|------------|
| `xtracekey` | POST `X-Trace` AES-256-GCM key | Required. Exactly 32 bytes, encoded as 64 hex characters or Base64. |
| `accountcacheencryptionkey` | Redis account-cache AES-256-GCM key | Required. Exactly 32 bytes, encoded as 64 hex characters or Base64. |

`docs/schema/nntpsharedconfig-crypto-keys.sql` adds both columns and fills an empty column with `LOWER(HEX(RANDOM_BYTES(32)))`. MySQL generates the two keys independently. Re-running the script does not replace a key that is already present. Apply that script before deploying hosts that select these columns.

Reader, Transit, Storage, and BackFiller read both columns through `NntpDb`. Reader and Transit validate both values during startup and publish them to the X-Trace protector and the account-cache cipher before listeners accept connections. A missing, malformed, or wrong-length value fails startup. The former environment variables for these keys are not read. All Reader and Transit instances that use the same database therefore share the same key material.

The existing shared-configuration refresh reloads both columns every 60 seconds. A valid snapshot replaces the active keys. A failed refresh keeps the last known-good snapshot, including both keys. Each consumer swaps its own key reference in one write, so one encrypt or decrypt operation uses one complete key.

To rotate either key deliberately, update only that column with a newly generated 32-byte value:

```sql
UPDATE nntpsharedconfig
   SET xtracekey = LOWER(HEX(RANDOM_BYTES(32)));

UPDATE nntpsharedconfig
   SET accountcacheencryptionkey = LOWER(HEX(RANDOM_BYTES(32)));
```

Rotate one column at a time. Do not copy one key into the other column.

After an X-Trace rotation, a running Reader keeps the previously observed X-Trace key for decryption only, so a token produced before that instance observed the new key can still be read. New tokens use the new key. A Reader that starts after the rotation knows only the current central key.

After an account-cache rotation, entries encrypted with the previous key cannot be decrypted. Those entries are cache misses, and authentication falls back to MySQL. The next write stores a new AES-256-GCM envelope under the new key. Instances that have not yet refreshed still use the previous key for at most one refresh interval, so a value written by a lagging instance is a miss for an instance that has already rotated. That remains a cache miss, not a plaintext fallback, and the 10-second cache lifetime is unchanged.

The MySQL `nntpusers.account_pass` storage format is unchanged. Its password encryption key is derived from a hash of the account name. That is an accepted architectural limitation and is independent of the Redis account-cache key. Changing it requires a separate coordinated database migration.

### 6. Schema preparation

Before enabling PostFilter or account art-type features that depend on the checked-in DDL:

1. Apply `docs/schema/postfilter.sql` on the site database when PostFilter tables are required.
2. Apply `docs/schema/nntpusers-account-art-type.sql` when that column/feature is required.
3. Apply `docs/schema/nntpsharedconfig-crypto-keys.sql` so `nntpsharedconfig.xtracekey` and `nntpsharedconfig.accountcacheencryptionkey` exist and are populated.
4. Confirm `nntpsharedconfig` and other existing operational tables match the site’s current VectorNNTPD expectations.

### 7. Service startup and health verification

Example Reader install (from the `reader/` package contents; adjust paths to the extracted artifact):

```bash
sudo groupadd --system vectornntp || true
sudo useradd --system --gid vectornntp --home-dir /opt/vectornntp --shell /usr/sbin/nologin vectornntp || true
sudo install -d -o root -g root -m 0755 /opt/vectornntp /opt/vectornntp/reader
sudo install -o root -g root -m 0755 VectorNNTPD.ReaderService /opt/vectornntp/reader/VectorNNTPD.ReaderService
sudo install -o root -g root -m 0644 VectorNNTPD.ReaderService.json README.md /opt/vectornntp/reader/
sudo install -d -o vectornntp -g vectornntp -m 0750 /opt/vectornntp/reader/logs /opt/vectornntp/reader/certs
sudo install -d -o root -g root -m 0755 /etc/vectornntp
sudo install -o root -g root -m 0600 reader.env.example /etc/vectornntp/reader.env
sudo install -o root -g root -m 0644 vectornntp-reader.service /etc/systemd/system/vectornntp-reader.service
sudoedit /etc/vectornntp/reader.env
sudo systemctl daemon-reload
sudo systemd-analyze verify vectornntp-reader.service
sudo stat -c '%U:%G %a' /etc/vectornntp/reader.env   # expect root:root 600
sudo systemctl enable --now vectornntp-reader.service
sudo systemctl status vectornntp-reader.service --no-pager
sudo journalctl -u vectornntp-reader.service -e --no-pager
```

Repeat the same pattern for Transit using the `transit/` package, `/opt/vectornntp/transit`, `transit.env.example` → `/etc/vectornntp/transit.env`, and `vectornntp-transit.service`.

Health checks that do **not** print secrets:

- `systemctl is-active vectornntp-reader.service` / `vectornntp-transit.service`
- journal lines showing host starting and ready/notify as configured
- Listener reachability from an allowed client using site-known ports

Do not run `systemctl show -p Environment` or paste environment files into tickets.

Optional integrations (not required for a minimal start):

- **Spamd**: configure only when PostFilter SpamAssassin path is intentionally enabled for the site.
- **systemd watchdog**: leave `WatchdogSec` commented in the unit until readiness notify behaviour is verified on the host; then enable deliberately.

### 8. Safe rollback

1. Stop the unit: `sudo systemctl stop vectornntp-reader.service` (or transit).
2. Keep the previous release tree (for example rename `/opt/vectornntp/reader` to `/opt/vectornntp/reader.prev` before installing the new package).
3. Restore the previous executable + JSON + RabbitMQ JSON into the install root (or move the previous tree back).
4. Keep `/etc/vectornntp/<role>.env` unless the rollback also requires restoring a prior environment file from a secure backup (never from Git).
5. `sudo systemctl daemon-reload` if the unit file changed, then `sudo systemctl start vectornntp-<role>.service`.
6. Verify status/journal as above.

Rollback does not require reinstalling the opposite role. Reader and Transit packages are independent.
