# NumberingService

NumberingService is the sole article-number allocation authority for VectorNNTP.

| Document | Audience | Contents |
|---|---|---|
| [NUMBERINGSERVICE-ARCHITECTURE.md](NUMBERINGSERVICE-ARCHITECTURE.md) | Developers | Allocation authority, fencing, checkpoints, RabbitMQ contracts, heartbeat, acceptance evidence |
| [configuration.md](configuration.md) | Operators / developers | Retained JSON settings, units, validation, Redis/MySQL/RabbitMQ sources |
| [operations.md](operations.md) | Operators | Startup, shutdown, recovery, backup, restore, ownership, heartbeat, logs |
| [retire-mysql-numbering-coordination.sql](retire-mysql-numbering-coordination.sql) | Operators | Historical drop script for the retired MySQL coordination tables |
| [deployment.md](deployment.md) | Operators | Native AOT package, systemd install, Redis override, verification, restart |
| [testing.md](testing.md) | Developers | Test layout, live-service variables, Windows and Linux commands, benchmarks |

NumberingService remains the sole article-number and `(newsgroup, Message-ID)` membership authority. Transit and Reader workers publish NMIB after a Healthy `nntpd:numbering:hb` check. OverviewDB consumes numbered NMOB memberships and does not allocate article numbers. The development OverviewDB simulator remains a NumberingService integration-testing component.

Heartbeat key `nntpd:numbering:hb`, interval 1,000 ms, Redis TTL 2 seconds, and the 42-byte NMHB v1 payload are implementation constants. They are not JSON settings.

Logging uses Common `HostFileLogging` and `GzipRollingFileSink`. See [../logging.md](../logging.md) and [configuration.md](configuration.md).
