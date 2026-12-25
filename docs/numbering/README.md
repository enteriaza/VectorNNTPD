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

Production numbering still requires later OverviewDB `NMOB`/callback work and later Reader/Transit producer work. The current complete path is NumberingService plus the development OverviewDB simulator.

Heartbeat key `nntpd:numbering:hb`, interval 1,000 ms, Redis TTL 2 seconds, and the 42-byte NMHB v1 payload are implementation constants. They are not JSON settings.

Logging uses Common `HostFileLogging` and `GzipRollingFileSink`. See [../logging.md](../logging.md) and [configuration.md](configuration.md).
