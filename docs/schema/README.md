# NntpDB schema references

SQL scripts for catalogues used by VectorNNTPD hosts. There is **no application migration
runner** that applies these files automatically. Operators apply them to the site MySQL
database when enabling the corresponding features.

| File | Used by | Role |
|------|---------|------|
| [nntptransit.sql](nntptransit.sql) | **TransitService** (also present as duplicated plumbing in ReaderService sources) | Transit control-plane DDL (peer / receive / send / publication). Code SELECTs via `NntpTransitQueries`; it does not CREATE. |
| [postfilter.sql](postfilter.sql) | **ReaderService** PostFilter (duplicated types also exist under TransitService) | PostFilter policy DDL. Apply before enabling PostFilter. See [../nntpd-reader-transit.md](../nntpd-reader-transit.md) and [../reference/upstream-nntpd/postfilter.md](../reference/upstream-nntpd/postfilter.md). |
| [nntpusers-account-art-type.sql](nntpusers-account-art-type.sql) | **ReaderService** AUTHINFO ArtType capability | Additive `nntpusers.account_art_type`. Apply before deploying a Reader that SELECTs that column. |
| [nntpsharedconfig-rabbitmq-connectivity.sql](nntpsharedconfig-rabbitmq-connectivity.sql) | **All hosts** that read `nntpsharedconfig` | Additive shared RabbitMQ AMQP + Management connectivity columns. Apply before deploying hosts that SELECT those columns. Does not overwrite `rabbitmqusername` / `rabbitmqpassword`. |
| [nntpsharedconfig-crypto-keys.sql](nntpsharedconfig-crypto-keys.sql) | **All hosts** that read `nntpsharedconfig` | Additive `xtracekey` and `accountcacheencryptionkey`. Generates each missing key with `RANDOM_BYTES(32)` and does not overwrite an existing key. Apply before deploying hosts that SELECT those columns. |
| [nntpsharedconfig-rabbitmq-exclusive.sql](nntpsharedconfig-rabbitmq-exclusive.sql) | **All hosts** | Remaining RabbitMQ workload/reserved settings; **UPDATE populate** from historical JSON lab values. Apply after connectivity DDL. MySQL is exclusive for broker/workload settings (no `*.RabbitMQ.json`). BackFiller Serilog `Logging:RabbitMQ` stays in host JSON. Earlier script revisions that added unused `rabbitmqlogging*` columns may leave those columns in place; hosts do not SELECT them. |
| [overviewdb-placement-catalogue.sql](overviewdb-placement-catalogue.sql) | **OverviewDbService** | Placement catalogue, ownership generations, writable tails, article-number grants, producer-stream assignment, sealed-tail drain state, replacement-tail successors, schema version 4 locator shard map, and schema version 5 locator movement table. Apply before starting OverviewDB. Startup verifies `overviewdb_schema.schema_version = 5` and fails closed otherwise. |
| [overviewdb-placement-catalogue-v4-upgrade.sql](overviewdb-placement-catalogue-v4-upgrade.sql) | **OverviewDbService** | Operator upgrade from schema version 3 to version 4. Adds `locator_endpoint`, locator tables, the 256-shard / 65,536-bucket seed, and `schema_version = 4`. There is no in-process migrator. |
| [overviewdb-placement-catalogue-v5-upgrade.sql](overviewdb-placement-catalogue-v5-upgrade.sql) | **OverviewDbService** | Operator upgrade from schema version 4 to version 5. Adds `overviewdb_locator_movements` and `schema_version = 5`. There is no in-process migrator. |

## Not provisioned by these scripts

| Catalogue / store | Used by | How maintained |
|-------------------|---------|----------------|
| `nntpsharedconfig` (single row) | All hosts (column subsets differ) | External ops; base table not CREATE'd here. Connectivity columns: [nntpsharedconfig-rabbitmq-connectivity.sql](nntpsharedconfig-rabbitmq-connectivity.sql). |
| `nntpbackfilleraccounts` | BackFiller only | External ops; `MySqlProviderAccountSource` SELECTs. |
| Local article index / spool | StorageService `{StorageServer:DbDir}/ArticlesDB.sqlite` | Durable article→segment and segment→volume map for published `.hsg` files; see [../storage.md](../storage.md#durable-sqlite-articlesegment-index-storageserverarticledb). Not the removed file-per-article spool. Volume inventory and SMART history share `{StorageServer:DbDir}/StorageMetadataDB.sqlite`. Options bind under `StorageServer:ArticleDB` and `StorageServer:MetadataDb`. |

## Deployment notes

- Do **not** treat these scripts as a BackFiller or StorageService install step.
- Transit and PostFilter DDL **are** required when operating TransitService / Reader PostFilter against a fresh NntpDB.
- Redis is required for Reader PostFilter quota and related Reader session features; it is **not** required for BackFiller or StorageService.

## Live application record (lab / development `nntp` database)

On **2026-12-09**, the configured development MySQL database (`Server=198.18.0.3`, `Database=nntp`, MySQL **8.0.41**) was inspected and migrated in place for BF-SEC-10:

- **Before:** `nntpsharedconfig` had credentials (`rabbitmqusername` / `rabbitmqpassword`) only among RabbitMQ columns (12 total columns on the table). Application SELECTs failed with missing-column errors.
- **Applied:** additive `ADD COLUMN` for all 32 connectivity + workload columns required by current Common / Storage readers (idempotent; second run added 0 columns).
- **Populated:** new columns received DDL defaults matching historical lab JSON (`hosts=198.18.0.3`, clear AMQP, Management `http://198.18.0.3:15672`, Article Work args, etc.). Existing credentials were preserved (not overwritten).
- **Not created:** `rabbitmqlogging*` columns (Serilog sink targets remain in BackFiller JSON per report 35).
- **Scripts remain** for other deployments; this section records that **this** database already has the required schema.

Evidence: `.artifacts/reports/2026-12-08-backfiller-audit/36-execution-bf-sec-10-live-mysql-rabbitmq-migration.md`.

On **2026-12-23**, [nntpsharedconfig-crypto-keys.sql](nntpsharedconfig-crypto-keys.sql) was applied to that same development `nntp` database. Both `xtracekey` and `accountcacheencryptionkey` were added as `NOT NULL` columns and populated with independent 32-byte keys generated by MySQL `RANDOM_BYTES(32)`. A second run left the stored keys unchanged. The key values are stored only in MySQL.
