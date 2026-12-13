# BackFillerService — first production deployment

Operational contract for the first continuous production deployment of
`VectorNNTPD.BackFillerService`. Architecture and configuration details remain in
[architecture.md](architecture.md), [configuration.md](configuration.md), and
[systemd.md](systemd.md). This document is the install, validation, and alert checklist.

## Non-negotiable product decisions

| Decision | Meaning |
|---|---|
| **No DLX** | Article Work provider queues do **not** declare a dead-letter exchange. Expired or delivery-limit-exhausted work is **discarded** at the broker. Do not add DLX/DLQ “to be safe.” |
| **Ready-work lifetime** | Ready messages on `backfiller.{backbone}` are bounded by queue argument `x-message-ttl` (`RabbitMQ:ArticleWorkQueueMessageTtlMilliseconds`, default 60 000 ms) plus `x-max-length` (default 10 000, broker default overflow **drop-head**). Reader/Transit **omit** AMQP per-message `Expiration` on work **requests** so the queue TTL is the ready-message policy. |
| **Reply-path expiration** | BackFiller terminal **responses** carry AMQP per-message `Expiration` of `1000` ms on the caller’s exclusive ReplyTo queue. That is independent of provider-queue TTL. |
| **No mTLS on the cache listener** | Server TLS only. Authorization is **network isolation**, not client certificates. |
| **At-least-once** | Article Work settlement and cache ARTICLE delivery are at-least-once, not exactly-once. Ambiguous settle and prefix-then-replay are documented in [architecture.md](architecture.md). |
| **Production queue type** | Production must configure **two or more** unique `RabbitMQ:Hosts` so provider queues are **quorum** with `x-delivery-limit`. Classic (exactly one host) is lab/dev only. |

## Per-host configuration

Shipped `VectorNNTPD.BackFillerService.json` contains **site-specific** values (for example lab `BindAddress` and `ServerId`). Treat it as a template for that known host, not a generic install.

Before enable, set for **this** machine:

| Setting | Source | Notes |
|---|---|---|
| `BackFiller:ServerId` | JSON / overlay | Unique 1–255; FQDN is `backfiller{ServerId:00}.{DnsSuffix}` after shared DNS publish |
| `BackFiller:BindAddress` | JSON / overlay | NIC(s) that own the cache TLS listener; must pass local-IP eligibility |
| `BackFiller:BindPortTls` | JSON | TLS cache port (no cleartext listener) |
| `BackFiller:DnsSuffix` / zone | Eventually MySQL `nntpsharedconfig` | Shared publish overwrites DNS-related options |
| `ConnectionStrings__NntpDB` | `/etc/vectornntp/backfiller.env` | Only required secret in the env file; mode `0600` |
| RabbitMQ hosts/credentials/workload | MySQL `nntpsharedconfig` | Exclusive; JSON/env cannot bind RabbitMQ |

Startup fails closed when validation fails (`ValidateOnStart`). Do not start with a public bind “temporarily.”

## CacheListener network isolation

1. Confirm `BindAddress` resolves only to private/management interfaces (`ip addr` / `Get-NetIPAddress`).
2. Confirm nothing advertises the cache port on a public route (`ss -ltnp` / `firewall-cmd` / security group).
3. Confirm Reader/Transit (or other clients) reach the listener over the private path.
4. Record the effective listen addresses in the change ticket.

TLS encrypts the session. It does **not** replace the ACL.

## Quorum topology (production)

1. `nntpsharedconfig.rabbitmqhosts` must list **≥ 2** unique hosts in the **same** cluster.
2. After start, Management (or `rabbitmqctl`) must show provider queues as **quorum** with `x-delivery-limit`, `x-max-length`, and `x-message-ttl` matching shared config.
3. Classic (`Hosts` count = 1) lacks broker delivery-count exhaustion. Do not run first production on classic.
4. Changing 1 ↔ N hosts changes desired queue type; inequivalent declares fail closed (`PRECONDITION_FAILED`). Migrate explicitly.

## Overload, TTL, and discard (no DLX)

Intentional behaviour when work exceeds capacity or age:

- Ready messages older than queue `x-message-ttl` expire and are **dropped** (no DLX).
- Ready depth above `x-max-length` uses broker **drop-head** (default; no `x-overflow` override is declared).
- Quorum delivery-limit exhaustion and confirmed unroutable ReplyTo settle **without** requeue (discard class).

Operators size NNTP sessions, prefetch, and publish rates so normal load does not rely on expiry. Expiry is the safety valve, not the steady-state path.

### Operational indicators (existing Prometheus metrics)

Exact broker “messages expired” counters are **not** exported by BackFiller. Use:

| Signal | Metric / log | Use |
|---|---|---|
| Ready depth | `backfiller_rabbitmq_messages_ready{backbone=…}` | Rising toward `ArticleWorkQueueMaxLength` |
| Unacked | `backfiller_rabbitmq_messages_unacked{backbone=…}` | Prefetch × consumers backlog |
| Consumers | `backfiller_rabbitmq_consumers{backbone=…}` | Drop to 0 while ready > 0 → stall |
| Deliver / ack rates | `backfiller_rabbitmq_deliver_get_rate`, `backfiller_rabbitmq_ack_rate` | Progress |
| In-flight work | `backfiller_article_work_in_flight` | Local processing pressure |
| Outcomes | `backfiller_article_work_outcomes_total` | Shift toward failed/cancelled |
| NNTP stream TX/RX | `backfiller_nntp_tx_bytes_total`, `backfiller_nntp_rx_bytes_total` | Application-stream bytes after TLS (not wire/TLS-record) |
| ARTICLE duration | `backfiller_nntp_article_download_seconds` | Once per started ARTICLE (incl. miss/timeout/loss) |
| ICMP | `backfiller_icmp_probe_success`, `backfiller_icmp_rtt_milliseconds` | Five echoes every `BackFiller:IcmpProbe:IntervalSeconds` (default 300); RTT is published only after a successful burst (never primed to 0); failed bursts leave last RTT unchanged. Average with `avg(max by (backbone) (rtt and probe_success==1))` — never plain `avg(rtt)` over all twelve backbones |
| Silent consumer | Structured events `911x`–`912x` | Observational stall; does not auto-heal |
| Pushgateway | `backfiller_prometheus_push_failures_total`, `backfiller_prometheus_last_success_timestamp_seconds` | Telemetry health |
| Process memory | `backfiller_process_working_set_bytes`, `backfiller_process_private_memory_bytes` | Growth after warm-up |
| Unexpected stop | systemd + `BackFillerApplicationHealth` / journal | Hosted-service termination |

Suggested alert **ideas** (configure externally; tune thresholds to site load):

1. `backfiller_rabbitmq_consumers == 0` and `messages_ready > 0` for several minutes (stall).
2. `messages_ready` > 50% of configured max-length for several minutes (overload / approaching drop-head).
3. `backfiller_prometheus_push_failures_total` increasing or last success age > 5 minutes.
4. Unit inactive / unexpected restart loop.
5. Working set rising monotonically for hours after warm-up (investigate before blaming GC).

Do not add article IDs, Message-IDs, or exception text as metric labels.

## systemd shutdown

Shipped unit: `TimeoutStopSec=630` (≥ max `GracePeriodSeconds` 600 + margin). Keep stop timeout above grace or systemd SIGKILLs mid-drain and increases redelivery/ambiguity. See [systemd.md](systemd.md).

## Startup / shutdown procedures

**Start**

1. Install AOT package under `/opt/vectornntp/backfiller`.
2. Install unit + `backfiller.env` (`0600`).
3. Create `logs/` and `certs/` owned by `vectornntp`, mode `0750`.
4. `systemctl daemon-reload && systemctl enable --now vectornntp-backfiller`.
5. Confirm `READY=1` / active state; journal shows host starting and shared-config publish.
6. Confirm quorum queues and private bind (sections above).

**Stop**

1. `systemctl stop vectornntp-backfiller` (SIGTERM).
2. Allow up to `TimeoutStopSec` for drain.
3. Confirm exit; inspect journal for abandoned drain / settlement warnings.

## Recovery drills (staging, release binary)

### RabbitMQ interruption

1. Process Article Work under load.
2. Interrupt AMQP connectivity (block port or stop node briefly).
3. Restore connectivity.
4. Expect connection recovery, consumer rebuild, progress resume.
5. Expect at-least-once duplicates possible; no permanent ACK of unfinished work on stale channels.

### NNTP provider interruption

1. Block one upstream provider.
2. Expect connect backoff, `ProviderFailure` terminal ACK + reply (not classic hot-loop requeue).
3. Restore provider; sessions refill within `MaxSessions` / establish gate.

### Shutdown under load

1. Stop under active retrieve/publish.
2. Confirm process exits before `TimeoutStopSec`.
3. Confirm unsettled work remains broker-redeliverable.

## DualSoak / long-run validation

Opt-in harness: `tests/VectorNNTPD.BackFillerService.Tests` with `VECTORNNTPD_BACKFILLER_E2E_STRESS=1` and
`VECTORNNTPD_BACKFILLER_E2E_STRESS_PHASE=DualSoak` (default measured duration **1800** s).

Run against the **published Native AOT** BackFiller binary (same install layout as production), not only a framework-dependent `dotnet run`. Capture WorkingSet / private bytes, queue depth, unacked, sessions, timeouts, and end-of-run outstanding≈0. Store reports under `.artifacts/backfiller-stress/` (gitignored).

## Rollback

1. Keep the previous AOT directory and unit file.
2. `systemctl stop`; swap `/opt/vectornntp/backfiller` to the previous package; restore matching JSON if needed.
3. `systemctl start`; re-check quorum and bind.
4. Broker messages and MySQL shared config are external; do not assume in-place queue type downgrade.

## Related docs

- [architecture.md](architecture.md) — lifecycle, settlement, listener, TTL vs reply Expiration
- [configuration.md](configuration.md) — options and memory floors
- [systemd.md](systemd.md) — unit hardening and notify
- [logging.md](logging.md) — Serilog destinations
- [common/configuration.md](common/configuration.md) — RabbitMQ MySQL-exclusive options
