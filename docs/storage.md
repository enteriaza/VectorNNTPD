# VectorNNTPD.StorageService — architecture and configuration

Operator and developer contract for the StorageService host in `VectorNNTPD.slnx`.
Claims below are verified against `src/VectorNNTPD.StorageService/` and related Common types
on the current tree. This is **not** BackFiller documentation and **not** upstream NNTPD.

Related docs (do not duplicate): [logging.md](logging.md), [systemd.md](systemd.md),
[common/configuration.md](common/configuration.md),
[common/ArticleRecord.md](common/ArticleRecord.md), feed wire behaviour
[storage-nntp-feed.md](storage-nntp-feed.md), root [../README.md](../README.md).

## Responsibilities

StorageService is a **TLS-only NNTP feed / cache host**:

- Accepts inbound TLS NNTP sessions and speaks a small command set (`ARTICLE`, `TAKETHIS`, `QUIT`).
- Accepts pipelined `TAKETHIS` over the connection pipes into the NVMe **hot** datastore
  (`Storage/Hot/`, BLAKE3-256 keys). Success is `239` after the record is appended and indexed in
  RAM (background `.hsg` dump by default); failures use `439`.
- Serves `ARTICLE <message-id>` from the unified RAM / hot / cold read path (`OpenReadAsync`):
  live unpublished segments, published hot `.hsg`, and published cold JBOD shards. Exact stuffed
  wire octets; `220` / `430` / `500` / `403` as in [storage-nntp-feed.md](storage-nntp-feed.md).
- Measures configured hot and JBOD filesystem capacity and publishes Reader-compatible capacity
  advertisements on RabbitMQ exchange `cache.broadcast`.
- Consumes peer StorageService capacity advertisements from `cache.broadcast` into a local fleet
  registry (for future placement/retrieval; no article routing yet).
- Consumes Reader/Transit article-presence lookup requests from the `cache.requests` fanout,
  looks up presence in the same in-memory index (including RAM-only articles), and publishes
  positive `StorageArticleLookupResponse` replies (silence-on-miss).
- Claims exclusive logical identity via the request queue itself: `ServerId` (1–255) plus
  `nntpsharedconfig` DNS suffix generate FQDN `cache{ServerId:00}.{DnsSuffix}`; the request
  queue is `cache.{fqdn}` (normalized lowercase), declared non-durable, exclusive, and
  auto-delete on the shared RabbitMQ connection used for consumption. RabbitMQ rejects a
  second live owner of the same queue. When the owning connection disappears, the queue is
  deleted and offline cache requests are not retained.
- Loads ACME / Cloudflare / RabbitMQ credentials from MySQL `nntpsharedconfig` (selected columns).

It does **not** implement NNTPD Reader/Transit command sets, PostFilter, Redis quota, or
BackFiller Article Work settlement. Upstream SQL under [schema/](schema/) is not applied by this host.

## Hardware model (JBOD, not RAID)

Initial production target is the Hetzner SX135 (eight independent 22 TB disks). The SX295 is a
possible larger future platform, not an immediate deployment.

Storage is deliberately **not** RAID / software-mirrored / parity-aggregated:

- Each disk is an independent JBOD path.
- Losing or replacing one disk must not require rebuilding the others.
- Capacity is measured and aggregated only from independently configured, currently available
  filesystems.
- A separate **hot spool** holds incoming / frequently requested articles under a logical size
  cap independent of the underlying disk size.

Windows development uses a single JBOD path at `E:\` plus a configurable hot directory. Do not
assume the SX135 eight-disk layout exists on the development machine.

## Architectural boundaries

| Concern | Owner |
|---------|--------|
| Options bind / validate | `StorageServerOptions`, `StorageSpoolOptions` (+ validators) |
| Host entry / JSON | `Program.cs`, `ApplicationJsonConfiguration` |
| Application service order | `StorageServerServiceCollectionExtensions.AddStorageServerHosting` |
| Lifecycle / READY / watchdog | Common `ApplicationLifecycle` + Storage `SystemdLifecycleNotifier` / `SystemdWatchdogService`; health includes served TLS certificate validity via `AcmeCertificateWatchdog` |
| NNTP TLS listener | `StorageNntpListenerService` |
| Per-connection session | `StorageNntpFeedSession` |
| Shared MySQL row | `StorageServerSharedConfigurationService` |
| Filesystem capacity probe | `IFileSystemCapacityProbe` / `DriveInfoFileSystemCapacityProbe` |
| JBOD volume registry | `StorageVolumeRegistry` + `StorageVolumeHealthMonitorService` (`Storage/Volumes/`) |
| Native SMART monitoring | `SmartMonitoringService` (`Storage/Smart/`, Linux SG_IO / Windows `DeviceIoControl`) |
| Capacity monitor | `StorageCapacityMonitorService` → `StorageCapacitySnapshotState` (JBOD from registry) |
| NVMe hot article datastore | `HotArticleDatastoreService` / `MemoryDumpSegmentStore` (`Storage/Hot/`, BLAKE3-256 keys) |
| Shared cache consumer | `StorageCacheRequestsConsumerService` (one exclusive auto-delete `cache.{fqdn}` queue on the shared connection; dispatch by exchange) |
| `cache.broadcast` publish | `StorageServerAdvertisementPublisherService` |
| Peer capacity registry | `IStorageFleetRegistry` / `StorageFleetRegistry` |

### Startup order (application services)

Documented in code remarks and registration order:

1. NntpDB  
2. `nntpsharedconfig`  
3. Cloudflare DNS reconciliation  
4. RabbitMQ (connectivity)  
5. Shared cache consumer (`cache.{fqdn}` bound to requests + broadcast)  
6. Volume health monitor (inventory + discovery/validation; missing disks do not fail startup)  
7. SMART monitoring (native ATA/NVMe; optional; failures do not fail startup)  
8. Storage capacity monitor (initial measurement before advertisements)  
9. Hot article datastore (opens `MemoryDumpSegmentStore`; failure fails startup)  
10. Hot segment migration (mandatory; validates distinct physical disk identity and destination usability for every JBOD entry, recovers interrupted migrations, then starts one worker per entry; each worker gates new writes on fresh Healthy volume + SMART classifications from the existing monitors)  
11. Background storage reconciliation (Phase 1 read-only; one worker per JBOD; `StartAsync` returns after spawn; never blocks listener readiness on a full scan)  
12. ACME certificates  
13. NNTP feed listener  
14. Advertisement publisher  

Shutdown is the reverse. Hot-path unavailability fails startup. Migration startup fails closed when a
JBOD physical disk identity cannot be resolved, two entries share one physical disk, or a destination
cannot be prepared for cold publication. After successful startup, a later JBOD volume outage does not
stop the host: capacity advertising excludes the volume and the affected migration worker pauses (without
tight retry) while other JBOD workers continue. Migration writes require `StorageVolumeState.Healthy`
with a fresh successful SMART `Healthy` observation (stale/missing/disabled SMART, Recovering, Warning,
Critical, and latched media failure are ineligible). Health is re-checked before claim, before write,
during copy checkpoints, and before publish; degradation aborts without publishing and preserves the
hot source. Existing cold segments are not deleted for SMART warnings. NntpDB does not migrate schema.

### NVMe hot article datastore (`StorageServer:StorageSpool:RWCache`)

Production path: **wire payload → active in-memory segment → sealed segment → atomic `.hsg` disk
publication → oldest-first retention**.

`TAKETHIS` is framed from the session `PipeReader` as opaque NNTP **wire-stuffed** octets
(terminating `.\r\n` omitted by framing only; content is not destuffed, restuffed, header-parsed,
size-limited, or otherwise inspected) and published into `MemoryDumpSegmentStore` under a per-connection
pipeline (depth 16; aggregate in-flight byte budget). Identity is **BLAKE3-256** of the **command**
Message-ID octets only.
Transit owns article validity. Storage uses exactly two reusable segment buffers, one dump worker,
and one append gate. Record length is the supplied payload length (CRC32 integrity + BLAKE3 index
identity only). Records larger than an empty reusable buffer publish via a temporary solo segment
through the same dump worker. Sealed segments become durable after sequential chunked write
(default 4 MiB) plus atomic rename to `{RWCache:Path}/seg-NNNNNNNN.hsg`.
`StorageServer:StorageSpool:RWCache:MaxBytes` is a **retention target** (publish first, then evict oldest; temporary
overage allowed). Hot publication durability defaults to page-cache (`FlushToDiskOnPublish=false`);
operators may opt into stronger forced flush — see [Hot publication durability](#hot-publication-durability).
Mandatory `RWCache:Migration` copies sealed hot `.hsg` files under each ROCache configured `Path` into a
256-way hex shard layout `{ROCache:Path}/{00…ff}/seg-*.hsg` (shard = low 8 bits of segment id) with
**one concurrent migration per ROCache entry** (concurrency equals the number of distinct physical JBOD
disks), oldest-first claims coordinated with retention, and transparent cold-tier reads. There is no
enable/disable switch: StorageService does not start without a valid migration subsystem and usable
ROCache destinations. Duplicate article identity is first-wins without content comparison. Feed
`ARTICLE` uses `IHotArticleStore.OpenReadAsync` (prefer cold map → hot disk → live RAM) under
segment leases / RAM reader-refs. See **ARTICLE read volume-health policy** below.

**Availability vs durable dump:** `IHotArticleStore.ContainsPublished` and a successful ARTICLE
response mean the article is present in the in-memory published index and can be served (including
directly from a live RAM segment). That is intentional and happens at TAKETHIS record commit,
**before** the sealed segment is dumped to `.hsg` and before SQLite commit. It is **not** proof
that the article has been durably persisted on disk. Forced flush before dump publish remains a
separate control (`StorageServer:StorageSpool:RWCache:FlushToDiskOnPublish`; see [Hot publication durability](#hot-publication-durability)).

### ARTICLE read volume-health policy

Product rule (intentional; not an accidental omission of `StorageVolumeIoGate` on the read path):

| Condition | Behaviour |
|-----------|-----------|
| Healthy volume holding the article | New `ARTICLE` / `OpenReadAsync` proceeds (lease + open). |
| Registry / IoGate marks a volume Failed | Does **not** preempt reads. New opens still attempt the article's own path. |
| Missing / unmounted cold path for that article | Cold open catches filesystem faults → `HotArticleOpenStatus.Unavailable` → NNTP `500 Storage unavailable`. |
| Hot NVMe path missing / I/O fault for that article | `HotArticleOpenStatus.StorageError` → NNTP `403` (not a durable miss). |
| Volume becomes unavailable during an active read | Already-open streams keep their segment lease / file handle until dispose; mid-stream I/O may fail. New opens classify as above. |
| Temporary cold unavailability | Fail the request (`500`); the NNTP feed does not retry ARTICLE. |
| RAM-resident article | Readable independently of any JBOD / cold volume state. |
| Hot NVMe article | Availability depends on the hot path only, not sibling JBOD health. |
| Cold JBOD article | Path-specific open + lease only; no `StorageVolumeIoGate.TryAdmit` on this path. |
| Unrelated Failed JBOD | Must not make healthy RAM, hot, or other cold volumes unavailable. |

`StorageVolumeIoGate` is a per-volume **state + concurrency** admission primitive kept in sync by the
volume health monitor. Callers that need fail-closed admission must call `TryAdmit` on the volume
they will touch. The current ARTICLE dataplane does not. Migration **writes** use a separate
fail-closed check (`IJbodMigrationDestinationHealth`: `Healthy` volume + fresh SMART `Healthy`)
before claim/copy/publish; that write protection is deliberately stricter than ARTICLE read
availability and must not be conflated with it.

### Durable SQLite article/segment index (`StorageServer:ArticleDB`)

Authoritative durable map of published articles and segment locations. The in-process
`SegmentArticleIndex` is a rebuildable cache for live unpublished segments and hot-path
lookups; SQLite is the authority for **published** `.hsg` content across process restarts.

| Concern | Behaviour |
|---------|-----------|
| Article identity | BLAKE3-256 of NNTP command Message-ID octets (`article_key` BLOB PK) |
| Article locator | `segment_id`, `record_offset`, `record_length`, `payload_offset`, `payload_length` |
| Segment location | One authoritative row: `storage_volume_id` (`hot` or `jbod-NNNN`), `storage_tier`, path relative to that volume root, `file_name`, `file_length_bytes`, lifecycle `segment_state` |
| When written | After atomic hot `.hsg` rename (segment + articles in one transaction); after cold publish (location update only — article rows unchanged); on eviction pending-delete then cascade delete after successful physical delete. **Normal startup does not import orphan files into SQLite** |
| Hot-path TAKETHIS | Does **not** round-trip SQLite per article; in-memory index install happens at record commit (before `.hsg` dump / SQLite) |
| WAL | `PRAGMA journal_mode=WAL`; default `synchronous=NORMAL`; busy timeout configurable. WAL protects committed index transactions against process crash; it is **not** a substitute for segment-file durability. Ordering: publish `.hsg` first, then commit SQLite. Crash or SQLite failure after rename and before index commit → orphan `.hsg` on disk until explicit `StorageIndexRebuilder` maintenance (not automatic startup import) |
| Volume identity | Reuses the existing volume registry / `jbod-NNNN` ids; SQLite does not invent physical-disk identity |

Lifecycle states: `Published` (readable), `PendingDelete` (lookups hidden; physical delete pending), `Missing` (file absent at read-time / maintenance). Migration updates only the segment row’s volume/tier/path; article offsets stay stable. Source hot deletion after migration does not rewrite article rows.

**Normal startup** loads published segment metadata and article locators from SQLite only. It does **not** enumerate, open, parse, or CRC-check published `.hsg` files to rebuild the article index. Hot retention inventory and path maps are reconstructed from SQLite `FileLengthBytes` / relative paths. Incomplete dump/migration temp files (`*.hsg.tmp`, migration temps) may still be deleted. Interrupted migration-index records are reconciled with `File.Exists` on known paths. Orphan published files without SQLite rows are left for an explicit `StorageIndexRebuilder` maintenance pass (not automatic). A missing or corrupt SQLite database fails datastore open with a clear error — there is no silent full-pool scan fallback.

Background **read-only** reconciliation (`StorageReconciliationCoordinatorService`, one worker per JBOD) may later discover the same orphan class online; Phase 1 **does not** import or repair. See [Background reconciliation (Phase 1)](#background-reconciliation-phase-1).

### Hot publication durability

Sealed hot segments dump on a background worker. Logical TAKETHIS success (`239`) means the article
is in the in-memory active/sealed buffer and index — **not** that a `.hsg` exists yet, and **not**
that bytes have been forced to stable storage.

| Layer | Meaning |
|-------|---------|
| OS page cache | Bytes accepted by the kernel after write/close; may be lost on sudden power loss |
| Forced flush (`Flush(flushToDisk: true)`) | Request that the OS push file data toward the storage device before rename |
| Device power-loss survival | Depends on filesystem, controller, and drive firmware; **not** proven by this host |

**Default (`StorageServer:StorageSpool:RWCache:FlushToDiskOnPublish=false`)** maps to
`MemoryDumpPersistenceMode.NoForcedFlush`: write temp → close → atomic rename → SQLite commit.
Published `.hsg` content may initially live only in the page cache. This is the intentional
performance/durability trade-off for existing deployments.

**Stronger opt-in (`FlushToDiskOnPublish=true`)** maps to
`MemoryDumpPersistenceMode.FlushBeforePublish`. Exact order:

1. Write `{RWCache:Path}/seg-NNNNNNNN.hsg.tmp` (chunked sequential write).
2. Managed buffer flush (`FileStream.FlushAsync`).
3. Forced flush through the OS (`FileStream.Flush(flushToDisk: true)`).
4. Close the temporary file.
5. Atomically rename temp → `{RWCache:Path}/seg-NNNNNNNN.hsg` (same-volume rename).
6. Commit the segment + article locators to SQLite in one transaction.

Flush failure fails **closed**: dump fault latched, temp deleted when present, **no** final rename,
**no** SQLite commit, and no silent fallback to page-cache-only publication for that dump.
SQLite commit failure **after** rename retains the existing orphan window (final `.hsg` without
index rows) — see below. The host does **not** fsync the parent directory after rename on a
portable API path; directory-entry durability after rename is filesystem/OS-dependent and is not
claimed here.

**Operator guidance:** leave the default `false` unless losing recently dumped sealed segments on
sudden power loss is unacceptable for the hot tier. Setting `true` increases dump latency (runtime
cost not re-measured in this change). Stronger flush does **not** replace backups, filesystem
checks, or protection against hardware that incorrectly acknowledges flush requests. Active RAM
segments remain volatile across process death regardless of this setting. SQLite
`synchronous=NORMAL` (default) is independent of segment-file flush policy.

`DeferredFlush` exists as an in-process persistence mode for benches/tests; production configuration
only exposes the boolean above (true/false → FlushBeforePublish / NoForcedFlush).

#### Publication / durability state ladder (observability)

| State | Meaning | Observable via |
|-------|---------|----------------|
| TAKETHIS `239` | Article accepted into RAM and indexed | NNTP response; **not** durable storage |
| Positive `cache.requests` | Article currently indexed in RAM | RabbitMQ presence RPC; **not** durable storage |
| Sealed | Segment closed to further appends; may still be RAM-only | `HotSegmentDurabilityExposure.SealedAwaitingDump*` / `SealedUndumped*` |
| Dump in progress | Dump worker writing temp / renaming | `DumpInProgressCount` / `DumpInProgressBytes` |
| Final `.hsg` published | Temp renamed + SQLite location committed | `SegmentsDumped` / samples; still may be page-cache only when flush is off |
| OS force-flush completed | Opt-in `Flush(true)` returned successfully | `OsForceFlushCompletions` (0 under default `FlushToDiskOnPublish=false`) |
| Hardware power-loss durability | Device/firmware dependent | **Not** guaranteed by this host |

`MemoryDumpSegmentStore.GetDurabilityExposure()` aggregates the dump-fault latch, sealed backlog,
dump-in-progress gauges, and force-flush completion counter. Interpret growth in
`SealedUndumpedCount` / `OldestSealedUndumpedUtc` as rising process-death exposure for undumped
RAM. An active `DumpFaultActive` latch means further TAKETHIS admits are blocked until **process
restart** (the latch is process-local; sealed buffers retained for diagnostics are lost on stop).
Peers that stop retrying after `239` will not recover undumped RAM data after process death.

Detected orphan `.hsg` files (final rename without SQLite rows) appear as Phase-1
detect-only counters on `StorageReconciliationCoordinatorService` (hot + JBOD workers) —
not as an automatic repair signal. Offline `StorageIndexRebuilder.Detect` /
`StorageIndexRebuilder.Rebuild` remain the explicit inventory and recovery path.

#### Hot `.hsg` rename-before-SQLite failure window and orphan recovery

Hot dump publication order (intentional):

1. Write `{RWCache:Path}/seg-NNNNNNNN.hsg.tmp`.
2. When `FlushToDiskOnPublish=true`: managed flush + `Flush(true)`; otherwise skip forced flush.
3. Close the temporary file.
4. Atomically rename the temp to `{RWCache:Path}/seg-NNNNNNNN.hsg`.
5. Commit the segment row and article locators to SQLite in one transaction.

If step 5 fails after step 4 succeeds (SQLite exception or process crash), the final `.hsg` can remain on disk without authoritative SQLite rows. That file is an **orphan**. Consequences:

| State | Behaviour |
|-------|-----------|
| Same process, after SQLite failure | Dump fault latched; further admits blocked via `ThrowIfDumpFaulted`. Sealed buffer retained in live maps. Final `.hsg` kept; temp deleted if still present. In-memory article locators from TAKETHIS may still answer until restart; SQLite does not. |
| Process restart / normal `OpenAsync` | Dump fault cleared (process-local). SQLite-only load: orphan is **not** imported. Articles from the orphan are absent from the published index until maintenance recovery. Unrelated SQLite-indexed segments are unaffected. Temp `*.hsg.tmp` files are deleted. |
| SQLite commit succeeded, later dump bookkeeping failed | Not an orphan: SQLite already has the segment/articles. Restart loads them normally. |

**Why this policy exists**

- Rename-before-SQLite keeps durable article bytes on disk before the index claims them.
- Normal `OpenAsync` stays SQLite-only so startup does not scan/CRC every `.hsg` on the critical path.
- Phase-1 reconciliation is detect-only so a background worker cannot silently mutate the authoritative index.
- Hot orphans consume **filesystem** space under the hot root but are **not** present in logical hot retention inventory (SQLite `FileLengthBytes` / published segment maps). Do not confuse `df`/directory size with retention accounting.
- Cold/JBOD orphans sit under shard directories and are likewise absent from SQLite until rebuild.

**Warning:** Do **not** delete an apparent orphan manually or “fix” SQLite by copying rows. Use the offline rebuilder validation workflow (`Detect` then `Rebuild`).

**Recovery contract**

- SQLite remains the authoritative durable published index.
- Normal startup never scans/imports orphan `.hsg` files.
- Supported discovery: online Phase-1 counters (partial until every worker finishes a full traversal) **or** offline `StorageIndexRebuilder.Detect` (complete inventory for configured roots).
- Supported recovery: explicit `StorageIndexRebuilder.Rebuild` (library; no dedicated CLI is shipped in this repository).
- **Stop StorageService** before rebuilding. Concurrent dump, migration, eviction, or publication against the same files/index is not coordinated with the rebuilder.
- `Detect` classifies finals, temps, corrupt/incomplete, inaccessible paths, already-published (including migration dual-copy peers), and eligible orphans with path + bytes + hot/cold tier. It never mutates SQLite or deletes files.
- `Rebuild` enumerates published hot (and configured cold) `seg-*.hsg` files only — not `*.hsg.tmp` / migration temps. It validates headers/CRC via `SegmentFileArticleScanner`, upserts segment rows, and inserts missing article keys with first-wins `INSERT OR IGNORE`.
- Corrupt, short/empty, or record-incomplete files are **skipped and left on disk** (notes in the rebuild report). Operators must inspect or quarantine them manually; the rebuilder does not delete them.
- Rebuild is idempotent for already-indexed segments (orphan count goes to zero on a clean repeat).
- After a successful rebuild, **reopen** the datastore (restart the service) so the in-memory published index is rebuilt from SQLite. Do not clear dump-fault expectations by continuing a faulted process: restart after recovery.
- Retained sealed buffers from a latched dump fault are process-local; after stop/restart they are gone. Recovered durability comes from the on-disk `.hsg` + SQLite rows after rebuild.

**Operator runbook (maintenance)**

1. Confirm StorageService writers are stopped (no live dump/migration/eviction). Prefer a full service stop.
2. Open the StorageIndex SQLite database with `StorageSqliteIndex` (`{StorageServer:DbDir}/ArticlesDB.sqlite`).
3. Dry-run inventory:
   ```csharp
   var inventory = StorageIndexRebuilder.Detect(
       index,
       hotRoot: spool.RWCache.Path,
       jbodDestinations: jbodPairs);
   // Inspect inventory.FinalOrphans / FinalOrphanBytes / HotOrphans / ColdOrphans
   // inventory.InventoryComplete, inventory.Candidates, inventory.Notes
   ```
4. Review eligible candidates and conflicts. Leave corrupt/temp/inaccessible files for inspection; do not delete potentially recoverable data until validated.
5. Explicit recovery:
   ```csharp
   var report = StorageIndexRebuilder.Rebuild(index, hotRoot, jbodDestinations);
   // Retain report.OrphanSegmentsImported, CorruptSkipped, IncompleteSkipped, Notes
   ```
6. Verify: orphan segment id and article keys appear in SQLite; unrelated segments unchanged; corrupt/temp paths still present if they were skipped. Re-run `Detect` — eligible orphans for recovered paths should be zero; `InventoryComplete` should remain meaningful.
7. Start StorageService and confirm `OpenAsync` loads from SQLite with zero `.hsg` content scan metrics; probe recovered Message-IDs via `ARTICLE` / `ContainsPublished` as appropriate.
8. Safe rerun: calling `Rebuild` again must not duplicate publication (orphan import count 0 on a clean repeat).
9. If rebuild fails or SQLite will not open: preserve all `.hsg` files and the database; repair or restore the database from backup, then retry detect/rebuild. Do not enable automatic startup import.

There is no committed command-line wrapper for this API yet; invoke it from an operator maintenance host that references `VectorNNTPD.StorageService`, or from the regression coverage under `HotSegmentOrphanRecoveryTests` / `StorageOrphanOperationalVisibilityTests`.

**Online Phase-1 orphan visibility (not a complete inventory by itself)**

| Signal | Meaning |
|--------|---------|
| `DetectedOrphanPhysicalSegmentsTotal` / `…BytesTotal` | Aggregate Class B findings from the latest generation per worker |
| `DetectedHotOrphan*` / `DetectedColdOrphan*` | Hot vs JBOD split |
| `LastSuccessfulDetectionUtc` | Latest worker full-traversal completion |
| `DetectionInventoryComplete` | Every spawned worker has finished ≥1 full traversal |
| `DetectionPartial` | Any worker paused/failed or has `LastError` |
| EventId 7802 | Per-worker summary including `orphanBytes` and `lastDetectionUtc` |
| EventId 7808 | Coordinator aggregate orphan inventory log |

Phase-1 still never imports. Treat online counters as operational hints; use offline `Detect` when you need a definitive configured-root inventory.

#### Background reconciliation (Phase 1)

`StorageReconciliationCoordinatorService` is an `IApplicationService` registered **after**
`HotSegmentMigrationService` and **before** ACME / NNTP listener. `StartAsync` opens a sidecar
progress database and starts one independent worker for the configured hot root plus one per
`StorageServer:StorageSpool:ROCache` entry, then returns without waiting for any scan to finish. NNTP readiness
therefore never depends on a full pool traversal.

| Property | Phase 1 behaviour |
|----------|-------------------|
| Startup | SQLite-only index load; reconciliation is asynchronous |
| Workers | One hot-pool worker + one per JBOD; isolated cancel, progress, and failures |
| Authority | SQLite article/segment tables remain authoritative |
| Mutations | **None** against the index or `.hsg` files (progress sidecar only) |
| Class A | SQLite Published segment → expected file missing (on a readable volume) |
| Class B | Physical `.hsg` with no Published SQLite segment/articles (orphan; validated, not imported) |
| Class C | Physical vs SQLite article set / offset / length conflicts |
| Skips | `PendingDelete`, `Missing`, migration temps; recorded as lifecycle skips |
| Dual-copy | Leftover hot/cold peer of a Published segment is **not** Class B (AlreadyPublished / article compare) |
| Checkpoint | Sidecar SQLite keyed by durable physical key (falls back to `VolumeId`); resume by relative path within a scan generation |
| Completion | A finished generation means a full **traversal** completed; skipped/corrupt/failed items are counted separately and do **not** imply every segment was validated |
| Repair | Still requires stopped-service `StorageIndexRebuilder` (or future Phase 2 automation) |
| Config | Section `StorageReconciliation` (`Enabled`, `MaxBytesPerSecond` **per worker**, `PauseBetweenFiles`, `ProgressDirectory`, …) |

Defaults (8 MiB/s soft budget **per worker**, 5 ms pause) are conservative operator starting points, **not** measured SATA baselines. Fourteen JBOD workers plus the hot worker imply a theoretical aggregate configured budget above the JBOD-only figure; that figure is not observed pool throughput. Use the harness under `.artifacts/storage-reconciliation-phase1-design/` on real JBOD hardware before tightening production knobs. Structured worker summaries (EventId 7802) expose per-volume generation, checkpoint, orphan bytes, discrepancy counters, retries, `fullTraversal`, and `lastDetectionUtc`. EventId 7808 emits the coordinator aggregate.

A corrupt segment or worker fault is contained, logged, and retried; it must not terminate StorageService. An unusable authoritative SQLite database remains a startup/open failure (process may stay alive; service is not ready to serve a trusted published index).

#### Complete in-memory index

After SQLite opens, startup:

1. Loads all `Published` segment rows and installs path maps.
2. Counts published articles, pre-sizes a compact open-addressing table (`CompactArticleIndex`, 48-byte slots with inline 32-byte BLAKE3 keys).
3. Streams article rows via `ForEachPublishedArticle` (no full intermediate list).
4. Atomically publishes the completed table into `SegmentArticleIndex` before `IsReady`.
5. Normal article/segment lookups then use RAM only (no SQLite round-trip). SQLite remains the durable authority for dump/migration/eviction commits.

Capacity planning (14 × 22 TiB = 308 TiB raw; 750 KiB average article; 512 MiB segment capacity): raw article count ≈ **441×10⁶**. Compact bucket array alone ≈ **48 B × ceil(N/0.70) ≈ 28.2 GiB** steady-state for the article table (no power-of-two inflation), plus small segment maps and runtime headroom. ConcurrentDictionary-style per-entry objects are intentionally avoided. See the measured bench under `.artifacts/storage-sqlite-index/` for host-specific load rates; full-capacity load duration is extrapolated, not claimed as executed.

If the process cannot allocate the pre-sized table, startup fails clearly (OOM / allocation exception) rather than serving a partial published index.

Configuration section `StorageServer:ArticleDB` (base JSON): `Enabled` (default `true`), `Synchronous` (default `NORMAL`), `BusyTimeoutMs` (default `5000`). The database file is always `{StorageServer:DbDir}/ArticlesDB.sqlite` on the system volume (not a JBOD disk). There are no per-database path overrides.

## Database directory (`StorageServer:DbDir`)

A single `StorageServer:DbDir` holds exactly two authoritative SQLite databases:

| File | Responsibility |
|------|----------------|
| `ArticlesDB.sqlite` | Authoritative article/segment index |
| `StorageMetadataDB.sqlite` | Volume inventory (`inventory_meta`, `volumes`, `volume_history`) and SMART observations (`smart_observation`) |

Default: `Db` relative to `AppContext.BaseDirectory`. Relative configured paths resolve against `AppContext.BaseDirectory` (never the process working directory); absolute paths are used as supplied. The directory is created when required and must be writable. The setting is defined in base `VectorNNTPD.StorageService.json` only; Development/Production overlays must not duplicate `DbDir`.

Application services remain separate (`ISmartObservationStore` / `IStorageVolumeInventoryStore`); they share the StorageMetadataDB file with independent connections and the shared `StorageMetadataSchema` initializer. SMART `volume_id` is a stable string correlation key, not a foreign key to `volumes` (inventory `Save` replaces volume rows; SMART history must survive inventory replacement and pre-correlation collections).

**ArticlesDB relocation:** when `{DbDir}/ArticlesDB.sqlite` is missing and exactly one known legacy `articles.db` candidate exists (for example `{parent}/storage-index/articles.db` or `{parent}/index/articles.db`), StorageService relocates the main database plus any `-wal`/`-shm` sidecars into `ArticlesDB.sqlite`. Multiple conflicting legacy candidates, or a failed relocate, fail startup with a clear message — the service never invents an empty ArticlesDB while an authoritative legacy database remains. Historical SMART/volume JSON and any prior SmartDB/VolumesDB files are **not** imported; StorageMetadataDB starts clean.

**SMART retention:** StorageMetadataDB keeps at least six months of observations per volume (`StorageServer:MetadataDb:ObservationRetentionDays`, default `183`), enforced independently so one busy volume cannot evict another volume's history. Failed or unavailable collections are stored with their collection status and are never recorded as healthy success.

## Configuration sources and precedence

Content root is `AppContext.BaseDirectory` (executable directory), not the process working directory.

| Source | Role |
|--------|------|
| `VectorNNTPD.StorageService.json` | Primary host JSON (`{entry assembly name}.json`). Owns `StorageServer` including `DbDir`, `ArticleDB`, and `MetadataDb`. Does not define `StorageSpool`. |
| Optional `VectorNNTPD.StorageService.{Environment}.json` | Environment overlay when present. Owns `StorageServer:StorageSpool` (`Development.json` / `Production.json`). Must not duplicate `StorageServer:DbDir`, `ArticleDB`, or `MetadataDb`. |
| _(none)_ | RabbitMQ settings come from MySQL `nntpsharedconfig` only |
| Environment variables | Generic Host default environment source (for example `StorageServer__ServerId`, `ConnectionStrings__NntpDB`) plus `AddVectorEnvironmentVariables()` for the shared `VECTOR__` prefix (RabbitMQ/ACME/Cloudflare names documented in [common/configuration.md](common/configuration.md)). Later sources override earlier JSON for the same keys. Bound RabbitMQ user/password and shared ACME/Cloudflare secrets from env are still discarded/projected as described above. |
| Command-line args | Generic Host args after env |
| `/etc/vectornntp/storageservice.env` | systemd `EnvironmentFile` (typically `ConnectionStrings__NntpDB`) |
| MySQL `nntpsharedconfig` | ACME directory URL, renewal days, zone id, DNS suffix, ACME account/password, Cloudflare API key, RabbitMQ username/password |

Bound RabbitMQ username/password from JSON/env are cleared at PostConfigure; live credentials come from
`nntpsharedconfig` after that snapshot is published. Do not log complete options objects.

## Host options (section `StorageServer`)

Required: `ServerId` (1–255), `BindPortTls` (1–65535). `BindPort` defaults to `0` and is never listened on.
FQDN is generated as `cache{ServerId:00}.{DnsSuffix}` after `nntpsharedconfig` projection.

Local JSON still configures bind addresses, listener bounds, `LogDir`, `AcmeStateDir` /
`CertificateDirectory`, `DbDir`, graceful shutdown, `CacheRequestsWorkerCount` (default `1`, range
`1`–`64`), and systemd notify options. Shared SQLite databases use `StorageServer:DbDir`
(see [Database directory](#database-directory-storageserverdbdir)). There is no
`SegmentPools` or `SpoolPersistence` section: those belonged to the removed storage subsystem.

## StorageSpool (section `StorageServer:StorageSpool`)

Two independent storage classes under `StorageServer:StorageSpool`. Configuration validity does
**not** require paths to exist or be mounted, and validation does not create directories.

| Tier | Config name | Role |
|------|-------------|------|
| Writable hot cache | `RWCache` | NVMe working area: ingest, sealed `.hsg` dump, retention, migration source |
| Read-only / cold volumes | `ROCache` | Independent filesystems receiving migrated cold segments |

### JSON ownership and precedence

`Program` uses `ApplicationJsonConfiguration.UseEntryAssemblyJsonFiles` with content root
`AppContext.BaseDirectory`. Effective provider order:

1. `VectorNNTPD.StorageService.json` (base host settings; **no** `StorageSpool` section)
2. `VectorNNTPD.StorageService.{Environment}.json` when present (owns `StorageServer:StorageSpool`)
3. Environment variables
4. Command-line arguments

`DOTNET_ENVIRONMENT` / `ASPNETCORE_ENVIRONMENT` select the environment name (launch profile sets
`Development`). Generic Host `appsettings*.json` sources are removed and are not a fallback.

**Array merge warning:** configuration merges JSON array indices across providers. A shorter
`StorageServer:StorageSpool:ROCache` overlay cannot remove longer indices from an earlier file. That
is why `StorageSpool` lives only in environment-specific JSON (`Development.json` /
`Production.json`), nested under `StorageServer`, not in the base file. Development publish excludes
`Development.json` (`CopyToPublishDirectory=Never`); `Production.json` is published with the base
file.

At startup the host logs the active environment, whether the environment JSON file is present on
disk, registered JSON source names, and the effective RWCache/ROCache values once.

### RWCache (writable hot cache)

| Key | Meaning |
|-----|---------|
| `RWCache:Path` | Hot spool root (Windows or Linux path); must be available/writable at hot-datastore startup |
| `RWCache:MaxBytes` | Retention target for aggregate retained hot segment files (default `1099511627776` = 1 TiB). Publish first, then evict oldest until usage converges (temporary overage allowed). Not the physical disk size |
| `RWCache:FlushToDiskOnPublish` | Single flush setting for both RW-cache article publication and migration destination publication. When true: dump worker `FlushAsync` + `Flush(true)` on hot `.hsg.tmp` before close/rename/SQLite, and migration `Flush(true)` on cold temp before rename. Default `false` (page-cache / no forced flush). See [Hot publication durability](#hot-publication-durability) |
| `RWCache:Migration:CopyBufferBytes` | Async migration copy buffer (default `4194304` = 4 MiB). Migration itself is always on |
| `RWCache:Migration:PollInterval` | Idle poll when no eligible hot segment (default `00:00:05`) |
| `RWCache:Migration:RetryBackoff` | Delay after a failed migration attempt (default `00:00:15`) |
| `MonitorInterval` | Filesystem probe interval (default `00:00:05`, max one hour) |

There is no separate `FlushDestinationBeforePublish` setting. Migration destination flush uses the
same `RWCache:FlushToDiskOnPublish` value.

Cold segment files for an ROCache entry live under `{ROCache[n]:Path}/{shard}/seg-NNNNNNNN.hsg` where
`shard` is two lowercase hex digits (`00`…`ff`) from `SegmentPathLayout.GetColdShard(segmentId)`.
Preparation, migration temps, atomic publish, recovery, and cold-tier reads share
`SegmentPathLayout.GetColdSegmentPath` / `EnumerateColdSegmentFiles`.

Hot capacity is **not** included in `cache.broadcast` fields (Reader has no hot-spool fields).

### ROCache volumes and volume identity

`ROCache` is an array of `{ "Path": "...", "VolumeId": "jbod-NNNN" }` entries. There is no eight-disk
maximum. Paths are configuration hints for mount locations; they are **not** permanent disk
identity. Authoritative identity lives in `{StorageServer:DbDir}/StorageMetadataDB.sqlite` (stable
`VolumeId`, not mount path). Historical `volume-inventory` / `volume-index` JSON files are ignored.

Mandatory hot-segment migration additionally resolves each JBOD path to a **physical disk**
identity (Windows `IOCTL_STORAGE_GET_DEVICE_NUMBER` + hardware serial from
`\\.\PhysicalDriveN` / Linux sysfs WWN or serial) at startup and requires a
one-entry-to-one-physical-disk relationship. Drive letters, mount points, partitions, and volume
labels alone are not sufficient. Duplicate physical disks or unresolvable identities fail startup.
Migration health eligibility further requires that the startup-bound disk, the volume registry
`PhysicalDeviceIdentity.DurableKey`, and the SMART observation durable key all refer to the **same**
physical disk (shared durable-key namespace: WWN text or `serial:…`). Enumeration-only keys
(`win-disk:` without serial, `linux-disk:`) cannot associate SMART and keep the worker paused.

Each JBOD destination enforces an independent **80% cold fill ceiling**:
`MaximumColdBytes = floor(FilesystemTotalBytes * 80 / 100)` from `IFileSystemCapacityProbe`
(not a hardcoded 22 TB value). Accounted usage is the sum of published cold `.hsg` lengths
(including pending-delete), observed `.mig.tmp` lengths, and in-flight reservations on that
JBOD only. Before creating a migration temp, the worker reserves capacity (per-volume
serialization) and evicts oldest-first cold segments on that same JBOD until the reservation
fits or fails with `cold-capacity-exhausted` / `filesystem-space-exhausted` (hot source
preserved). Sibling JBODs are not locked.

Each logical volume has:

- `VolumeId` (for example `jbod-0003`) — permanent logical slot  
- `Generation` — increments on explicit replacement provisioning  
- Expected physical identity (WWN/serial when the platform provides them)  
- Expected filesystem UUID  
- Explicit state machine (`Unconfigured` → … → `Healthy`, plus `Missing` / `Failed` /
  `ReplacementPending` / …)

`StorageVolumeHealthMonitorService` discovers and validates volumes. A directory existing under an
unmounted mount point is **not** sufficient for `Healthy`. Linux verifies `mountinfo` mount points
and `/dev/disk/by-id` / `by-uuid` identities. Windows resolves hardware serial via
`PhysicalDriveN` when the driver returns it; otherwise physical identity is reported unavailable
rather than inventing one from the volume serial.

Capacity advertisements include only volumes in `Healthy`. Per-volume I/O gates
(`StorageVolumeIoGate`) provide state-aware, bounded-concurrency admission for callers that
explicitly `TryAdmit` on a volume; the volume monitor keeps gate state synchronized. The current
NNTP `ARTICLE` / `OpenReadAsync` path does **not** use these gates (see **ARTICLE read
volume-health policy** above). Migration destination writes use `IJbodMigrationDestinationHealth`,
not IoGate admission. Replacement requires explicit `StorageVolumeProvisioning` confirmation and
bumps generation. No automatic format, fsck, or adoption of unknown disks.

### Native SMART monitoring (section `StorageServer:MetadataDb`)

`Storage/Smart/` collects ATA SMART and NVMe Health Information through **native** OS interfaces
only (no `smartctl`, PowerShell, or shell). Linux uses SG_IO ATA PASS-THROUGH and NVMe admin
ioctl; Windows uses `DeviceIoControl` (`IOCTL_ATA_PASS_THROUGH` and storage property queries).
Platform collectors are isolated behind `ISmartCommandTransport` / `ISmartDeviceDiscovery`.

SMART health severity (`Healthy` / `Warning` / `Critical` / `Unavailable`) is distinct from the
volume state machine and from **condition category**:

| Category | Examples | Default volume action |
|---|---|---|
| Collection/transport | permission denied, timeout, unsupported pass-through, malformed response | No volume-state change; retain last successful observation |
| Environmental | temperature, NVMe spare/wear thresholds, soft counter growth | `Degraded` (recoverable when SMART returns Healthy and no other failure reason remains) |
| Media/reliability | ATA RETURN STATUS fail, pending/uncorrectable Critical, NVMe reliability/read-only/backup bits, increasing media integrity errors | `Failed` (latched; automatic SMART recovery cannot return to Healthy; cleared only by explicit generation bump / replacement) |

SMART is an independent degradation reason (`SmartEnvironmental` / `SmartMediaFailure`). Clearing a
SMART environmental condition does **not** clear unrelated volume failures. Capacity advertisements
still include only `Healthy` volumes; one failed disk does not remove sibling Healthy JBOD capacity.
Collection failure alone never removes an otherwise Healthy volume from ads.

Temperature warning uses hysteresis so values oscillating around a single threshold do not flap
volume health:

| Condition | Rule (defaults) |
|---|---|
| Warning entry | temperature °C `>= StorageServer:MetadataDb:WarningTemperatureCelsius` (default 50) |
| Warning recovery | temperature °C `<= WarningTemperatureCelsius - TemperatureWarningHysteresisCelsius` (default hysteresis 2 → recover at ≤ 48) |
| Critical entry | temperature °C `>= CriticalTemperatureCelsius` (default 60); **never** delayed by hysteresis |
| Leaving critical | temperature falls below the critical threshold; residual warning still requires the recovery rule |
| Missing temperature | does **not** clear a prior temperature alert (not treated as healthy) |
| Media counters / NVMe critical warning bits | **no** temperature hysteresis |

Hysteresis state is carried by retained observation reasons/history for the physical identity key, not
a separate persistence store.

Per-device transport/collection failures use bounded exponential backoff keyed by the same physical
history key as observation history (`DurableKey` when Strong/Partial; isolated keys otherwise).
Defaults: initial `TransportFailureBackoffInitial` 30s, cap `TransportFailureBackoffMaximum` 15m
(`initial × 2^(n-1)`, capped). Success resets the sequence. One device’s backoff never delays
another. Backoff skips collection only; it does not suppress policy application of already-collected
valid observations or invent healthy readings. Overlapping collection for the same history key remains
forbidden.

History is SQLite under `{StorageServer:DbDir}/StorageMetadataDB.sqlite` on the **system** volume (never on the
monitored JBOD disk). Retention is time-based (default six months) and independent per volume.
Historical `smart-history` JSON files are ignored. Keys use durable WWN/serial when identity
confidence is Strong/Partial; Ambiguous (duplicate serial/WWN) and Unavailable (path-only)
identities use isolated keys so histories cannot merge. Every volume-associated observation
records `VolumeId`+`Generation`. In-flight collections capture an immutable identity/generation
epoch and revalidate before apply; late results after replacement cannot update the successor
disk’s snapshot, health, or history lineage.

Linux ioctl structures are sized for 64-bit (x64 and ARM64); NVMe admin ioctl uses portable
`_IOWR` encoding from the marshaled `nvme_admin_cmd` size. Linux ATA SG_IO allocates a 64-byte
sense buffer and parses only the driver-returned `sb_len_wr` length. Windows ATA uses an explicit x64
`ATA_PASS_THROUGH_EX` layout (48 bytes) and opens physical disks with read+write desired access
because `IOCTL_ATA_PASS_THROUGH` is declared with `FILE_READ_ACCESS | FILE_WRITE_ACCESS`
(read-only `CreateFile` yields Win32 5). Windows ATA responses reject status `ERR`/`DRQ` and
untouched/magic (`0xCF`) data-in buffers rather than treating DeviceIoControl success as valid SMART.
Windows NVMe SMART remains `PassThroughUnsupported`
(honest). Unsupported controllers/bridges report `PassThroughUnsupported` rather than inventing
health. Elevated process rights are typically required to open `\\.\PhysicalDriveN`.
Windows physical SATA ATA pass-through was verified live on a WDC WD60EFRX; SX135/Linux
hardware validation remains outstanding.

Duplicate paths (after normalization) and a hot path that matches a JBOD path are rejected.

### Base DbDir (`VectorNNTPD.StorageService.json`)

```json
{
  "StorageServer": {
    "DbDir": "Db"
  }
}
```

### Development spool example (`VectorNNTPD.StorageService.Development.json`)

`DbDir` / `ArticleDB` / `MetadataDb` are not duplicated here; they come from the base JSON.

```json
{
  "StorageServer": {
    "StorageSpool": {
      "MonitorInterval": "00:00:05",
      "ROCache": [
        { "Path": "E:\\", "VolumeId": "jbod-0000" }
      ],
      "RWCache": {
        "FlushToDiskOnPublish": false,
        "MaxBytes": 1099511627776,
        "Migration": {
          "CopyBufferBytes": 4194304,
          "PollInterval": "00:00:05",
          "RetryBackoff": "00:00:15"
        },
        "Path": "C:\\VectorNNTP\\hot"
      }
    }
  }
}
```

### Linux production-shaped spool example (`VectorNNTPD.StorageService.Production.json`)

Replace every path for the real host; do not treat `/mnt/storageN` as authoritative production mounts.
`DbDir` remains in the base JSON (override with `StorageServer__DbDir` when needed).

```json
{
  "StorageServer": {
    "StorageSpool": {
      "MonitorInterval": "00:00:05",
      "ROCache": [
        { "Path": "/mnt/storage0", "VolumeId": "jbod-0000" },
        { "Path": "/mnt/storage1", "VolumeId": "jbod-0001" }
      ],
      "RWCache": {
        "FlushToDiskOnPublish": false,
        "MaxBytes": 1099511627776,
        "Migration": {
          "CopyBufferBytes": 4194304,
          "PollInterval": "00:00:05",
          "RetryBackoff": "00:00:15"
        },
        "Path": "/var/lib/vectornntp/storage/hot"
      }
    }
  }
}
```

## Capacity measurement and advertisement fields

Probe API: `DriveInfo` via `IFileSystemCapacityProbe` (no recursive directory scans).

Per path when available: filesystem total, available, and used bytes (`used = total - available`),
plus a volume key for double-count detection. Unavailable paths log a transition and are excluded
from aggregation (they are not advertised as zero capacity without the unavailable state).

**Advertised `StorageServerAdvertisement` fields (Reader contract, bytes):**

| Field | Calculation |
|-------|-------------|
| `totalBytes` | Sum of **Healthy** JBOD filesystem totals for distinct volume keys (UUID/WWN/`VolumeId`) |
| `usedBytes` | Sum of used bytes for those same Healthy volumes |
| `availableBytes` | Sum of available bytes for those same Healthy volumes |
| `serverId` / `fqdn` | Storage identity (`cache{id}.{DnsSuffix}`) |
| `ListenerPort` | `BindPortTls` |
| `timestamp` | Strictly increasing UTC publish time from this process |

Hot spool is measured and logged locally only. Aggregation uses checked arithmetic; overflow is
clamped for advertisement publication after logging the failure path in the monitor.

## Messaging

- Shared Common `RabbitMqService` connection; username and password come from `nntpsharedconfig`.
- Storage registers connectivity, one shared cache consumer, capacity monitor, and the
  advertisement publisher.

### Shared per-instance queue

Each StorageService instance declares **one** exclusive auto-delete queue on its shared AMQP
connection:

`cache.{normalized-fqdn}` via `CacheFleetTopology.BuildStorageServerRequestQueueName`
(for example `cache.cache01.usenet.ninja`).

Declare flags: `durable: false`, `exclusive: true`, `autoDelete: true`. The owning connection
defines the queue lifetime. Only one live StorageService can own a given FQDN queue; a duplicate
`ServerId`/FQDN configuration fails at queue declaration and does not start consumers. When the
owning connection disappears, RabbitMQ deletes the queue — cache requests are **not** retained
while StorageService is offline. There is no separate identity-lock queue.

That queue is bound to **both** durable fanout exchanges with empty routing keys:

| Exchange | Purpose | Processor |
|----------|---------|-----------|
| `cache.requests` | Article-presence RPC requests from Reader/Transit | `StorageCacheRequestsProcessor` (RAM lookup + positive reply) |
| `cache.broadcast` | Capacity advertisements / Draining | `StorageCacheBroadcastProcessor` → `IStorageFleetRegistry` |

Workers dispatch by the AMQP delivery `Exchange` property (`StorageCacheDeliveryDispatcher`).
Unexpected exchanges are logged and ACK-dropped (no DLX). There is no separate `cache.fleet.{fqdn}`
queue.

| Element | Contract |
|---------|----------|
| Queue type | Classic only (exclusive queues cannot be quorum), regardless of configured RabbitMQ host count |
| Queue arguments | `x-queue-type=classic`, `x-max-length` (`ArticleWorkQueueMaxLength`, default `10000`), `x-message-ttl` (`ArticleWorkQueueMessageTtlMilliseconds`, default `60000`). No dead-letter exchange or queue |
| Workers | `StorageServer:CacheRequestsWorkerCount` concurrent consumers on the **same** instance queue and **same** owning connection (default `1`, range `1`–`64`). Each worker owns an independent consume channel. Prefetch is `RabbitMQ:ConsumerPrefetchCount` (default `1`) |
| Fairness | Both message types share queue length/TTL and worker capacity; default prefetch `1` keeps per-worker in-flight bounded. Separate queues are not used for fairness |
| Startup readiness | Both exchanges, exclusive queue declare, both bindings, and workers start before this application service reports started. Duplicate FQDN ownership fails closed at declare |
| Recovery | Connection loss deletes the exclusive queue. Connection replacement stops the previous worker generation, redeclares both exchanges/queue/bindings on the new connection, then starts new workers |

### `cache.broadcast` publish / consume semantics

| Element | Contract |
|---------|----------|
| Exchange | Durable fanout `cache.broadcast` |
| Publish interval | `CacheFleetTopology.AdvertisementInterval` (1 s) |
| AMQP expiration | `CacheFleetTopology.AdvertisementExpirationMilliseconds` (`3000`) |
| Wire | `StorageServerAdvertisement` / `StorageServerLifecycleAnnouncement` via Common wire protocols |
| Reader freshness | `CacheFleetTopology.LivenessWindow` (3 s). Stale without Draining → inactive |
| Storage publish | `StorageServerAdvertisementPublisherService` (after listener). Stop publishes transient Draining |
| Storage consume | Same shared `cache.{fqdn}` queue; self FQDN ignored; malformed ACK-dropped |

### `cache.requests` presence RPC

| Element | Contract |
|---------|----------|
| Exchange | Durable fanout `cache.requests` |
| Wire (inbound) | Reader/Transit `StorageArticleLookupRequest` (JSON, `CorrelationId`, `ReplyTo`) |
| Wire (outbound) | Positive `StorageArticleLookupResponse` only (`serverId`, `fqdn`, `articleId`, `ListenerPort` = `BindPortTls`). Miss / not-ready / invalid → silence (no body) |
| Lookup | RAM-only via `IHotArticleStore.ContainsPublished` after store readiness. No SQLite, filesystem, or volume-health probe on this path. Pending-delete segments are already unindexed. A positive hit includes articles still only in live RAM (index installed at TAKETHIS commit, before `.hsg` dump) |
| Endpoint | Advertises runtime FQDN + `BindPortTls` only while the NNTP listener is accepting (`IsAcceptingConnections`) |
| Settlement | Mandatory confirm-publish of the positive reply, then ACK the original request only after broker confirmation (not a basic.return). **Confirmed unroutable** ReplyTo (`RabbitMqPublicationUnroutableException`) → NACK **without** requeue (terminal discard; `cache.{fqdn}` has no DLX). Other publish failures (connection/channel loss, confirm NACK, ambiguous errors) → NACK-requeue (at-least-once). Cancellation while awaiting confirmation leaves the delivery unsettled. Duplicate positive replies remain possible under uncertain outcomes; Reader/Transit first-wins correlation remains the existing mitigation. Not exactly-once |
| Retrieval | RPC does not carry article bytes. Reader/Transit dial the advertised NNTP TLS `listenerPort` and issue `ARTICLE` |

#### Presence vs retrievability (intentional RAM-first contract)

Three distinct states must not be conflated:

| Claim | Meaning |
|-------|---------|
| Indexed / published in RAM | Key is in `CompactArticleIndex` (`ContainsPublished` / positive `cache.requests`) |
| Authoritative durable location | SQLite published hot or cold segment row (startup recovery authority) |
| Currently retrievable | `OpenReadAsync` / ARTICLE can open a usable stream (RAM buffer, hot `.hsg`, or cold `.hsg`) |

A positive presence response **does not guarantee** ARTICLE success. Typical mismatch: the article is still indexed, but its only physical copy is on a missing, inaccessible, or Failed volume path. The first failed disk open classifies the request (`Unavailable` → NNTP `500` for cold; `StorageError` → NNTP `403` for hot), unindexes the segment, marks the SQLite segment `Missing` when the index is open, and increments `MemoryDumpMetrics.SegmentOpenFaultUnindexed` (structured log event 7511). Later `ContainsPublished` / `cache.requests` lookups for those Message-IDs return miss. Volume health returning to Healthy does **not** by itself reinstall Missing rows onto the RAM index.

Registry / `StorageVolumeIoGate` Failed state does **not** preempt presence or ARTICLE for healthy tiers (see [ARTICLE read volume-health policy](#article-read-volume-health-policy)). An unrelated Failed JBOD must not suppress RAM-resident or other healthy-tier presence.

Operators must not treat a positive `ContainsPublished` / `cache.requests` hit, or a successful
ARTICLE response, as evidence of durable disk persistence. RAM-served articles are a normal part of
the hot path; durable dump and optional forced flush are governed separately (see [NVMe hot article
datastore](#nvme-hot-article-datastore-storagespoolhot) and [Hot publication
durability](#hot-publication-durability)).

## Temporary boundaries

| Operation | Current behaviour |
|-----------|-------------------|
| `ARTICLE` | Serves from in-memory published index + segment leases; exact stuffed wire octets; see [storage-nntp-feed.md](storage-nntp-feed.md) |
| `TAKETHIS` | Hot datastore ingest: `239` after atomic publish (background durability default), `439` on reject/failure; see [storage-nntp-feed.md](storage-nntp-feed.md) |
| `QUIT` | Normal close |
| JBOD cold capacity (80% fill) / oldest-first cold eviction | Enforced on the migration write path via `IColdJbodCapacityCoordinator` (per-JBOD; not LFU) |
| Reader/Transit retrieval | RabbitMQ `cache.requests` presence → NNTP TLS `ARTICLE` to advertised `listenerPort` |
| SQLite article/segment index | Durable published index loaded at process startup from SQLite only (not automatic orphan `.hsg` import); not on the RabbitMQ or ARTICLE hot path |

## Prometheus observability

StorageService pushes operational metrics to a Prometheus **Pushgateway**. It never listens for scrapes.

- **Enablement.** The destination is `nntpsharedconfig.prometheusurl`. `StorageServerSharedConfigurationReader` selects the column and `PrometheusPushExporterHostedService` interprets it through `PrometheusUrlInterpreter`. A non-empty absolute `http`/`https` URI enables export. A null, empty, whitespace, or non-absolute value disables export completely: no HTTP client is created and nothing is pushed. There is no appsettings switch and no default endpoint.
- **Live reconfiguration.** The exporter re-reads the published shared configuration on every push interval (default 5 s). Changing the column switches the destination, and clearing it stops export, without restarting the service.
- **Identity.** Pushes go to `<prometheusurl>/job/vectornntpd_storage/instance/<instance>`. `instance` is the Storage FQDN once the runtime options are published; if the exporter is constructed before that, it falls back to `cache{ServerId:00}`. Every series also carries an `instance` label with the same value.
- **HTTPS trust.** HTTPS uses standard .NET TLS validation against the operating system’s trusted CA infrastructure. Publicly trusted Pushgateway certificates work without an application-managed PEM bundle. There is no trust-all bypass and no HTTPS→HTTP downgrade.
- **Application heartbeat.** Each successful push includes `storage_last_push_timestamp_seconds` (Unix seconds) in the payload. That timestamp is the authoritative liveness signal for Grafana/PromQL. `storage_prometheus_exporter_up` reports exporter health (armed / last push outcome) and must not be treated as proof of current liveness on its own. Pushgateway scrape time is not application liveness.
- **Graceful cleanup.** On normal shutdown the exporter DELETEs only its own `vectornntpd_storage` / instance grouping (bounded timeout). Cleanup failure never blocks shutdown. Process crashes cannot DELETE; detect them via a stale `storage_last_push_timestamp_seconds`.
- **Failures never stop Storage.** A refused connection, timeout, or non-2xx response from the gateway increments `storage_prometheus_push_failures_total`, is logged as a rate-limited warning, and is retried on the next interval. Exporter faults are caught on the push loop. Ingest, `ARTICLE` serving, and shutdown do not depend on the exporter. Destinations are redacted (user-info and query removed) before they reach a log.
- **Hot-path cost.** Hot-path hooks write to an ambient no-op until the exporter installs its metrics, and then only update in-memory counters and histograms. Process, backlog, RWCache, migration, volume, capacity, and index-size gauges are sampled from in-process state on the push loop, off the `TAKETHIS` and `ARTICLE` paths. Labels come from closed sets. Message-IDs, segment IDs, paths, IP addresses, and volume IDs are never labels.
- **`239` is not durability.** `storage_articles_ram_accepted_total` counts queue admission. `storage_articles_sqlite_committed_total` counts ArticlesDB commits after hot segment publish (WAL/`synchronous=NORMAL` is not power-loss durability). Sampled gauges `storage_ram_not_sqlite_committed_*`, `storage_active_buffer_*`, and sealed/dump backlog series show the path between RAM acceptance and SQLite commit. See `.artifacts/reports/storage-service-prometheus-observability-phase2.md`.

### PromQL (liveness and session gauges)

Last successful push age:

```promql
time() - storage_last_push_timestamp_seconds{job="vectornntpd_storage"}
```

Stale (no successful push for more than 15 seconds), including absent series:

```promql
(time() - storage_last_push_timestamp_seconds{job="vectornntpd_storage"}) > 15
or
absent(storage_last_push_timestamp_seconds{job="vectornntpd_storage"})
```

Missing expected job/instance grouping:

```promql
absent(storage_last_push_timestamp_seconds{job="vectornntpd_storage", instance="cache01.example.test"})
```

Exporter reporting failure (not a substitute for heartbeat age):

```promql
storage_prometheus_exporter_up{job="vectornntpd_storage"} == 0
```

Session / connection gauges only while the heartbeat is fresh (example pattern; substitute the real session gauge name and labels your scrape exposes):

```promql
storage_connections_active{job="vectornntpd_storage"}
  and on(instance)
  (time() - storage_last_push_timestamp_seconds{job="vectornntpd_storage"}) < 15
```

Grafana alerts: (1) last push age &gt; 15s, (2) absent expected `job`/`instance`, (3) `storage_prometheus_exporter_up == 0` while export is expected, (4) recovery when age returns below 15s after a successful push. Do not invent labels the exporter does not publish; use `job` from Pushgateway grouping and the `instance` label on the series.

The metric catalogue, bucket choices, instrumentation points, and known gaps are in the local evidence report `.artifacts/reports/storage-service-prometheus-observability.md` (gitignored; it is not a committed contract). The authoritative metric list is `IStoragePrometheusMetrics` / `StoragePrometheusMetrics` under `src/VectorNNTPD.StorageService/Diagnostics/Prometheus/`.

## Logging and systemd

See [logging.md](logging.md) and [systemd.md](systemd.md). READY is sent when
`ApplicationLifecycle` reaches `Running`, the host has signaled `ApplicationStarted`, and
`IApplicationHealth.IsHealthyForWatchdog` is true. Watchdog keep-alives require the same health
gate: lifecycle steady-state **and** a served TLS certificate (published for new handshakes) that
is still within its validity window. On-disk PFX presence is not sufficient. ACME must publish a
replacement before the served leaf’s `NotAfter`; renewal-due alone is not expiry. Capacity and fleet
consumer logs are structured and change-oriented (path availability transitions, capacity changes,
material peer updates).
