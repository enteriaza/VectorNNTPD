# OverviewDB D6 Stage 1 — Locator foundation and engineering design

**Date:** 2026-12-24
**Status:** Stage 1 design specification. The project owner authorised D6 Stage 1 only on 2026-12-24. This document selects the locator engineering design. It does not implement locator storage, RPC, schema, rebuild, movement, or publisher changes. Stage 2 and later stages remain unauthorised until a separate explicit instruction.

Authoritative contracts:

- [`OVERVIEWDB-D0-DECISION-REGISTER.md`](OVERVIEWDB-D0-DECISION-REGISTER.md) — D6-1, D6-2, D6-3, R1, R2, R3, R4, R5
- [`OVERVIEWDB-D6-IMPLEMENTATION-PLAN.md`](OVERVIEWDB-D6-IMPLEMENTATION-PLAN.md)
- [`OVERVIEWDB-D6-IMPLEMENTATION-READINESS-REVIEW.md`](OVERVIEWDB-D6-IMPLEMENTATION-READINESS-REVIEW.md)
- [`OVERVIEWDB-DISTRIBUTED-ROADMAP.md`](OVERVIEWDB-DISTRIBUTED-ROADMAP.md)
- [`OVERVIEWDB-D5-PRODUCTION-PUBLICATION.md`](OVERVIEWDB-D5-PRODUCTION-PUBLICATION.md)

Evidence classes used throughout:

- **Verified existing implementation:** observed in current source, tests, operator DDL, or accepted phase documents.
- **Accepted architectural decision:** D0 Decisions 1–7 and accepted D6-1, D6-2, D6-3, R1, R2, R3, R4, R5. These are binding and are not reopened.
- **Stage 1 selected design:** an engineering choice resolved by this document for later implementation.
- **Assumption:** a workload or capacity figure that the repository does not measure. Assumptions are not performance claims.
- **Unresolved:** a question this stage cannot close from repository evidence.

---

## 1. Executive summary

D6 Stage 1 establishes the concrete Message-ID locator design against the current D1–D5 working tree.

The locator is a hash-sharded, derived, rebuildable map from exact Message-ID octets to every durable membership of that Message-ID. Membership identity remains `(canonical newsgroup, exact Message-ID octets)`. Article numbers remain `ulong`. Locator entries store `PartitionId`, not a cached `ServerId`. Membership `Durable` / `AlreadyPresent` waits for durable partition membership, partition-fence confirmation, durable locator presence, and locator-shard fence confirmation.

Stage 1 selected engineering design:

| Choice | Selection |
|---|---|
| Hash | `System.IO.Hashing.XxHash3.HashToUInt64` of the exact Message-ID octets, seed `0` |
| Logical identity | Exact Message-ID octets. The hash and the virtual-bucket identifier are not identity |
| Growth model | Fixed 65,536 virtual buckets mapped by the catalogue to physical shards |
| Initial physical shards | 256, seeded as operator catalogue rows |
| Durable store | Single-copy local append log per shard, with CRC-32C frames and the existing durable-flush primitives |
| Record | One independent membership-reference append: Message-ID octets, canonical newsgroup octets, `PartitionId`, `ulong` article number |
| Fencing | Distinct named lock `overviewdb:l:{shardId}` plus shard-directory `writer.ovlk`, independent of the partition fence |
| Inter-server RPC | Sibling locator listener, protocol magic `OVDL` version 1. Publisher membership RPC `OVDM` remains the partition `QueryEndpoint` contract |
| Trust | Source-IP allowlisting is network admission only. TLS remains out of D6 scope |
| Rebuild | Shard marked unavailable. Lookup and writes fail closed. Inventory is every catalogue partition that can still hold memberships |
| Movement | Source quiesce and drain before final catch-up. Catalogue switch commit is the linearisation point |
| Publisher recovery | Grouped `Present` is not journal `Committed`. Recovery must obtain locator-confirmed membership completion |

This document does not authorise Stage 2. Production ingest remains gated by the unimplemented backup/restore prerequisite.

---

## 2. Accepted architectural constraints

The following accepted contracts remain in force. Stage 1 does not reopen them.

### Locator purpose and identity

- D6 implements a hash-sharded Message-ID locator.
- Group-less resolution must find every durable membership of one Message-ID across newsgroups, partitions, servers, current open partitions, sealed predecessors, draining and drained partitions, and replacement tails.
- Membership identity is `(canonical newsgroup, exact Message-ID octets)`. Message-ID case is not folded.
- A locator result must identify newsgroup, `PartitionId`, `ulong` article number, and the exact Message-ID octets needed to confirm the authoritative partition record.
- Locator entries store `PartitionId`. Lookup resolves current partition owner, generation, and `QueryEndpoint` from the MySQL primary.
- A later D9 move that preserves `PartitionId` does not rewrite locator entries. D9 split updates locator references through the D6 locator API.

### Durability and ACK

Membership `Durable` / `AlreadyPresent` waits for:

1. Durable partition membership and article-number assignment.
2. Existing partition fencing confirmation.
3. Durable locator entry.
4. Locator-shard fencing confirmation.

The partition owner coordinates the locator update. A remote shard is updated through the internal OverviewDB locator RPC. The partition owner does not ACK until the actual shard owner confirms durable completion. Grouped `Present` is not journal `Committed` after D6. NNTP `240` and TAKETHIS `239` remain queue admission.

### Ownership, movement, rebuild, and security

- Partition fencing and locator-shard fencing are independent. The partition named lock does not fence a remote locator shard.
- Each shard has exactly one authoritative writable owner.
- Shard movement quiesces and drains the source before final destination catch-up and the catalogue switch. There are never two concurrently writable authoritative owners.
- A shard being rebuilt is unavailable. Lookup and writes fail closed. Partial reconstruction is never advertised as complete.
- Internal OverviewDB-to-OverviewDB locator RPC is in D6 scope. Source-IP allowlisting is not cryptographic authentication. TLS and mutual TLS are out of D6 scope. The RPC must not be exposed on an untrusted network.

### Other constraints

Full unsigned 64-bit article numbers; single-copy locally durable storage; no replication or replica promotion; no Raft, etcd, or consensus infrastructure; MySQL primary as placement and grant authority; no in-process schema migration; no unnecessary backward-compatibility machinery; no weakening of D1–D5 fencing; unchanged NNTP `240` and TAKETHIS `239`; backup/restore remains a production-ingest prerequisite.

---

## 3. Repository facts and relevant existing implementation

**Verified existing implementation** on branch `overviewdb` at `b953a12b2ead9e4e0dc09b897743cbd0da3a3f2c`, dirty D1–D5 working tree:

| Fact | Evidence |
|---|---|
| Membership identity | `OverviewArticleCanonicaliser` preserves Message-ID case and exact remaining octets. Newsgroup names are ASCII-lowercased. |
| Message-ID length | `NntpMessageIdValidation.MaxMessageIdLength = 250`, including angle brackets. OverviewDB uses the same 250-octet ceiling and a 5-octet minimum after unfolding. |
| Newsgroup limits | Canonical name length 1–256. One article may name at most 256 newsgroups. |
| Grouped lookup | `OverviewPartition.TryGetByMessageId` is local to one partition. |
| Fingerprint | `Fingerprint.Compute` hashes exact Message-ID octets with `XxHash3.HashToUInt64`. Golden tests already pin that output. The fingerprint is a candidate filter, not identity. |
| Membership RPC | `OverviewMembershipRpc` magic `OVDM` version 1 has lookup (`1`) and frozen publish (`2`) only. Unknown operations are rejected. Frames are length-prefixed. `MaxFrameBytes = 1_048_576`. |
| Publisher transport | Each publisher call opens one TCP connection to the catalogue-recorded partition `QueryEndpoint`. OverviewDB servers do not currently call one another. |
| Current ACK | `OverviewMembershipReceiver.PublishAsync` returns `Durable` after local ingest, a visible non-zero article number, matching producer assignment, and drain evaluation. `ExistingPublish` returns `AlreadyPresent` without a locator write. |
| Publisher recovery | `OverviewMembershipPublication` records journal `Committed` from grouped `Present` without a second publish. |
| Partition fence | `GET_LOCK('overviewdb:p:{partitionId}')`, 50-second timeout, `ConfirmHeldAsync` via `CONNECTION_ID()` and `IS_USED_LOCK`. `CommitGroupAsync` acquires the fence, appends, persists sidecars, then confirms the fence. |
| Process exclusivity | `ExclusiveWriterLock` on `writer.ovlk`. Partition open acquires the partition-directory lock before recovery. `DurableAppendLog` also locks the log directory. |
| Durability | `PlatformDurableStorage.FlushFile` calls `FileStream.Flush(flushToDisk: true)`. Directory flush is used for atomic sidecar replacement. `DurableAppendLog` treats a successful append as covering file flush. |
| Recovery | Torn-tail truncation of an incomplete last frame. Complete-frame CRC, sequence, or watermark contradiction fails closed. Derived-index damage does not by itself fail recovery. |
| Catalogue | Schema version 3. No locator tables. `overviewdb_servers` stores one `endpoint`. Partition states include reserved `Copying`, `Switching`, and `Retired`. There is no partition-list API. |
| Server identity | `server_id` is `1`–`255`. |
| Local layout | `{DataDirectory}/partitions/{partitionId:x16}/`. Host recovery opens existing local partition directories only. |
| Membership enumeration | `OverviewPartition` keeps memberships in `_records`. `RecordCount` exists. There is no public membership iterator. |
| Cluster snapshot | Per-partition `LastCommittedLogSeq` is a local watermark. It is not a cluster snapshot. |
| Allowlisting | Loopback sources are accepted. Additional sources require `OverviewDb:MembershipAllowedSources`. The receiver does not authenticate the caller. Default `QueryEndpoint` is `127.0.0.1:11990`. |
| NNTP overview | Reader and Transit `OVER` remain unimplemented placeholders. |
| Hashing package | OverviewDB already references `System.IO.Hashing` 11.0.1. |

No locator type, shard map, group-less lookup API, locator RPC, or locator test exists. D6 remains unimplemented.

**Contradiction with the earlier plan default.** [`OVERVIEWDB-D6-IMPLEMENTATION-PLAN.md`](OVERVIEWDB-D6-IMPLEMENTATION-PLAN.md) previously recommended `hash % shardCount` and reuse of `QueryEndpoint`. Stage 1 rejects both of those defaults. Increasing a modulo shard count remaps almost every Message-ID. Reusing `QueryEndpoint` would place publisher membership operations and inter-server locator operations on one port and one decoder that currently rejects unknown `OVDM` operations. Section 4 and section 10 record the replacements.

---

## 4. Selected hash algorithm and exact key construction

### 4.1 Evaluation

| Candidate | Throughput | Distribution | Stability | Cross-platform | Allocation | Arbitrary octets | Verdict |
|---|---|---|---|---|---|---|---|
| `XxHash3.HashToUInt64` seed `0` | High. Already used on Message-ID octets and article bytes. | 64-bit non-cryptographic mix. Suitable for shard selection of untrusted Message-IDs. | Specified xxHash algorithm; current OverviewDB golden tests pin fingerprint output. | Same package on win-x64 and linux-x64. | Existing tests show one-shot hashing does not allocate after warmup. | Hashes any byte span. Message-IDs are 5–250 octets, so one-shot hashing is sufficient. | Selected |
| `XxHash64` | High | Adequate | Stable | Portable | Low | Yes | No advantage over the already-used XxHash3 path |
| CRC-32C | High | 32-bit checksum, weaker avalanche | Stable | Already used for OverviewDB integrity | Low | Yes | Integrity checksum, not a locator hash |
| SHA-256 truncated to 64 bits | Lower | Cryptographic | Stable | Portable | Higher | Yes | Not warranted by the threat model |
| Runtime `GetHashCode()` | High | Process-dependent | Unstable across restarts and runtimes | No | Low | Strings, not a protocol-byte contract | Forbidden |
| New hash package | Unknown | Unknown | Unknown | Extra dependency | Unknown | Yes | Unnecessary |

### 4.2 Threat model and cryptographic hashing

The locator RPC is intended for a trusted private network with source-IP allowlisting. That allowlisting is not cryptographic authentication. Message-IDs themselves are untrusted article metadata.

A cryptographic hash would make targeted shard concentration harder. It would not prevent a hot shard from legitimate traffic, and it would not authenticate the RPC. Exact Message-ID comparison remains required after every hash hit. The accepted D6 security boundary is network admission plus receiver-side catalogue and fence checks. A cryptographic hash is not warranted as a D6 prerequisite.

A poster or peer who can choose Message-IDs can attempt to concentrate a non-cryptographic hash. That is a capacity and availability concern, not an identity concern. Lookup still verifies exact octets. Operators observe shard load in later measurement. D6 does not add a secret hash seed: a secret seed would make shard selection depend on distributed secret distribution, which the current architecture does not provide.

### 4.3 Exact hashed byte sequence

The hashed input is exactly the Message-ID octets stored as membership identity:

- including the leading `<` and trailing `>`
- after the existing unfolding and HTAB-to-SP canonicalisation
- without case folding
- without hashing the newsgroup, `PartitionId`, or article number

Hashing the newsgroup would split one cross-posted Message-ID across shards and would violate the requirement that one Message-ID maps to every membership.

```text
fingerprint = XxHash3.HashToUInt64(exactMessageIdOctets, seed: 0)
```

`Fingerprint.Compute` already uses this input and the unseeded `HashToUInt64` overload, which is seed `0`. Locator shard selection uses the same function. The stored locator key remains the exact Message-ID octets. A hash collision selects the same virtual bucket and never merges identities.

### 4.4 Seed and version freeze

Seed `0` is frozen for the lifetime of this locator format. Changing the algorithm or the seed would change every Message-ID’s virtual bucket and would require a fenced rebuild of every shard. That change is not a Stage 1 option and is not a silent upgrade.

Stage 2 unit tests must pin:

- the existing XxHash3 known vector `XxHash3.HashToUInt64("123456789") == 0x72DCB18B67A17DFF`
- at least one OverviewDB Message-ID fingerprint already used by current golden tests
- identical bucket selection on repeated hashes of the same octets
- distinct Message-IDs that collide in the fingerprint still remaining distinct identities

---

## 5. Initial shard count and growth model

### 5.1 Why modulo physical shard count is unsafe

If shard selection were `fingerprint % shardCount`, increasing `shardCount` would move most Message-IDs to a different shard. That remapping would require a fenced rewrite of the locator and would change the meaning of every cached bucket observation. Stage 1 does not select that model.

Consistent hashing with a ring of virtual nodes also remaps a subset of keys when membership changes, and it makes the live map harder to record as catalogue rows. The accepted catalogue is MySQL primary placement authority. An explicit bucket-to-shard table matches that authority.

### 5.2 Selected model: fixed virtual buckets

| Parameter | Value | Rationale |
|---|---|---|
| Virtual bucket count | `65536` (`2^16`) | Fixed for the locator format. Fine enough to split a hot shard many times. Small enough to store as catalogue rows. |
| Bucket selection | `bucketId = (ushort)(fingerprint & 0xFFFF)` | Equivalent to `fingerprint % 65536` because the bucket count is a power of two. XxHash3 avalanche makes the low 16 bits suitable. |
| Initial physical shard count | `256` | Catalogue seed, not a hash modulus. Matches the `server_id` range `1`–`255` as a movement granularity: a cluster can place about one initial shard per possible server, or many shards on one server. |
| Initial mapping | Shard `s` owns buckets `[(s-1)*256, s*256)` for `s = 1..256` | Deterministic operator seed. |
| Shard identity | `BIGINT UNSIGNED`, never reused, first identity `1` | Matches partition-identity practice. |
| Hash identity | Exact Message-ID octets | Unchanged by later shard splits or moves. |

The logical Message-ID hash identity is the frozen XxHash3 fingerprint and the derived `bucketId`. Physical shard identity is a catalogue mapping of that bucket. Moving or splitting a shard changes `overviewdb_locator_buckets.shard_id`. It does not recompute the Message-ID hash.

### 5.3 Growth

Later growth, including D10 operational rebalance, uses one of:

1. Move an existing physical shard to another server under the R3 protocol.
2. Split one physical shard by allocating a new never-reused shard identity and reassigning a contiguous or otherwise recorded subset of that shard’s buckets, after the same quiesce, catch-up, and switch rules applied per affected shard.

A split is a locator-shard operation. It is not a D9 partition split. D9 partition split updates `PartitionId` references through the D6 locator API and does not change Message-ID hash identity.

Adding physical shards never changes `bucketId`. A process must read the live bucket map from the MySQL primary. Last-known-good bucket placement is forbidden.

### 5.4 Why 256 initial shards

The repository does not measure production Message-ID cardinality. Decision 2 requires one logical newsgroup to support about 70 billion records. Current partition serving already keeps compact locators for every recovered membership of an open partition in process memory. That is a different ceiling from locator-shard memory.

256 shards are selected because:

- Rebuild of one shard scans authoritative partitions and retains about `1/256` of memberships, which bounds per-shard rebuild working set relative to a single global store.
- Named-lock granularity is per shard, so one hot Message-ID shard does not serialise every locator write in the cluster.
- 256 writer locks and directories are operationally plausible on a single-server deployment and remain movable later.
- 256 is not treated as a measured optimum. Stage 8 measures memory, rebuild duration, and lock contention. D10 may split shards without changing hash identity.

A smaller initial count such as 16 or 64 would also be implementable. It would make each shard larger and would make later splits more urgent. Stage 1 prefers more initial movement units because virtual buckets already make the hash identity independent of the physical count.

---

## 6. Locator record and in-memory representation

### 6.1 Durable record

Each durable locator record is one membership reference.

| Field | Encoding | Purpose |
|---|---|---|
| Record version | `u16` little-endian, version `1` | Distinguishes later D9 replacement records from D6 inserts |
| Record kind | `u8`, `1` = `MembershipReference` | D6 insert or idempotent confirm |
| Message-ID length | `u16` | Exact identity octets |
| Message-ID octets | raw bytes, 5–250 | Locator key |
| Newsgroup length | `u16` | Canonical name |
| Canonical newsgroup octets | raw bytes, 1–256 | Membership identity |
| `PartitionId` | `u64` little-endian | Stable location identity |
| Article number | `u64` little-endian | Full unsigned 64-bit number, including `ulong.MaxValue` |
| Frame CRC | CRC-32C of the payload | Torn-write and corruption detection |

The record does not store overview text, article bodies, `ServerId`, generation, producer sequence, or the fingerprint. Those fields are either partition authority or derived lookup aids.

D6 has no membership deletion and therefore no tombstone. D9 split later needs a replacement record that changes `PartitionId` for an existing membership identity while preserving the article number. That record kind is reserved as `2` (`MembershipReferenceReplaced`) and is not written by D6 publication. Stage 1 names it so the D6 record version can accept a later D9 writer without inventing a second locator identity.

### 6.2 Idempotency and conflict

Idempotency identity is:

```text
(exact Message-ID octets, canonical newsgroup octets, PartitionId, ulong article number)
```

- An identical retry is success and does not require a second durable append if the shard already holds that exact reference.
- The same membership identity with a different `PartitionId` or article number is a conflict and fails closed.
- Two different Message-IDs that hash to the same bucket remain independent records.

### 6.3 Multiple memberships

One Message-ID may have many memberships. Cross-posts arrive as independent partition publications. The durable log stores one reference per membership. Lookup gathers every reference on the shard whose stored Message-ID octets match exactly, then confirms each reference against the named partition.

### 6.4 In-memory representation

On shard open, recovery rebuilds a derived map:

- key: exact Message-ID octets
- value: the list of membership references for that Message-ID

A secondary uniqueness map keyed by `(canonical newsgroup, exact Message-ID octets)` detects conflicts. Both maps are derived. They are rebuilt from the shard log. They are not membership authority. A lookup miss is trusted only when the live shard is `Open`, recovered or rebuilt, and the lookup completed.

The in-memory map may intern Message-ID octets once per unique identifier. Stage 2 chooses the packed representation after measurement. Stage 1 requires only that lookup remain exact and that article numbers remain `ulong`.

---

## 7. Durable storage design

### 7.1 Engine selection

| Candidate | Fit | Durability | Lookup | Rebuild | Verdict |
|---|---|---|---|---|---|
| MySQL rows of locator entries | Catalogue is mandatory for placement | Primary durability exists | Random lookup is straightforward | Rebuild would rewrite MySQL from partition logs | Rejected. Architecture keeps MySQL as placement authority, not a per-article locator store. |
| Local durable append log per shard | Matches `DurableAppendLog` and partition recovery | Existing flush and torn-tail patterns | Needs a derived in-memory index | Replay the shard log, or rebuild from partition logs | Selected |
| Snapshot-only shard files | Matches derived `identity.ovix` snapshots | ACK would have to rewrite and fsync a snapshot | Local | Snapshot rewrite after rebuild | Rejected as the durability authority. Snapshot replacement is weaker unless every ACK fsyncs a full rewrite. |
| SQLite per shard | StorageService uses SQLite; OverviewDB does not | New OverviewDB engine | Good random lookup | Bulk load | Rejected. No demonstrated need for a second OverviewDB storage engine. |

### 7.2 File layout

```text
{DataDirectory}/locator/{shardId:x16}/
  writer.ovlk
  log/{segmentId:x16}.ovll
  state.ovls
  index.ovli          optional derived snapshot
```

- `writer.ovlk` is the existing `ExclusiveWriterLock` file name, reused in the shard directory.
- `*.ovll` segments store locator frames. They are a distinct format family from partition `*.ovlg` overview frames. Locator records must not be written into partition membership logs.
- `state.ovls` is a CRC-protected sidecar recording shard identity, last committed locator log sequence, and rebuild or movement completion metadata.
- `index.ovli` may cache the derived Message-ID map. Snapshot damage does not fail recovery when the shard log is unambiguous.

Reuse of `DurableAppendLog` as a library is allowed only if Stage 2 can do so without writing overview payloads or treating the locator as partition membership authority. If that reuse would mix partition identity into locator segment headers, Stage 2 implements a locator log that still uses `IDurableStorage`, CRC-32C, torn-tail recovery, and exclusive writer ownership.

### 7.3 What constitutes a durable locator update

A locator upsert is durable only when all of the following have completed:

1. The shard owner holds shard-directory `writer.ovlk`.
2. Live shard owner, generation, and writable state were read from the MySQL primary under the shard named lock immediately before the write.
3. The membership-reference frame was appended, or an identical reference was already present in recovered durable state.
4. The covering `FlushFile(flushToDisk: true)` of the locator log completed, or the identical reference was already durable.
5. `state.ovls` was updated if the committed log sequence advanced, using the existing atomic sidecar replacement pattern.
6. The fencing connection still holds `overviewdb:l:{shardId}` after the durable write.
7. Live owner, generation, and writable state still match.

A sent RPC frame, a buffered write, a derived-index update, or partition-log durability is not a durable locator update.

Process crash recovery replays complete CRC-valid frames and truncates only an incomplete last-segment tail, using the same torn-tail rule as partition logs. A complete corrupt frame, a sequence gap, or a sidecar watermark ahead of the recovered log fails closed. A damaged shard is marked unavailable and is not treated as confirmed absence.

### 7.4 Compaction, power loss, and single-copy durability

Retries may append duplicate identical references. Recovery collapses identical references and fails closed on conflicts. Compaction may rewrite a shard log under the shard fence while the shard is not serving writes, dropping superseded identical frames. Compaction is not required for Stage 2 correctness.

Power-loss durability follows the existing OverviewDB `IDurableStorage` contract. Stage 1 does not claim stronger disk guarantees than current partition ingest.

Each shard has one local durable copy. Disk loss of a shard makes Message-ID lookup for that shard fail closed until rebuild from surviving partition logs or restore. There is no replica to promote.

### 7.5 Group commit

Partition ingest uses a 5 ms linger. Locator records are small, and membership ACK waits for locator durability. Stage 2 starts with an immediate covering flush, or a measured small group commit, rather than copying the partition linger without evidence. ACK still waits for the covering flush. No locator latency target is set here.

---

## 8. Catalogue ownership model

Operator-applied DDL is required before a D6-capable OverviewDB process starts. There is no in-process migrator. Stage 2 local-store work can proceed against a local shard directory without applying this DDL. Stage 3 cannot.

Proposed schema version after D6 catalogue work: `4`. Stage 1 does not apply it.

### 8.1 Required tables

```sql
-- Proposed only. Do not apply from this Stage 1 document.
CREATE TABLE overviewdb_locator_shards (
  shard_id BIGINT UNSIGNED NOT NULL,
  server_id INT UNSIGNED NOT NULL,
  generation BIGINT UNSIGNED NOT NULL,
  state VARCHAR(16) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  destination_server_id INT UNSIGNED NULL,
  movement_source_generation BIGINT UNSIGNED NULL,
  updated_utc DATETIME(3) NOT NULL,
  PRIMARY KEY (shard_id),
  KEY ix_overviewdb_locator_shards_server (server_id),
  CONSTRAINT fk_overviewdb_locator_shards_server
    FOREIGN KEY (server_id) REFERENCES overviewdb_servers (server_id),
  CONSTRAINT fk_overviewdb_locator_shards_destination
    FOREIGN KEY (destination_server_id) REFERENCES overviewdb_servers (server_id),
  CONSTRAINT chk_overviewdb_locator_shards_id CHECK (shard_id >= 1),
  CONSTRAINT chk_overviewdb_locator_shards_generation CHECK (generation >= 1),
  CONSTRAINT chk_overviewdb_locator_shards_state CHECK (
    state IN ('Open', 'Copying', 'Quiescing', 'Unavailable', 'Rebuilding')
  )
);

CREATE TABLE overviewdb_locator_buckets (
  bucket_id SMALLINT UNSIGNED NOT NULL,
  shard_id BIGINT UNSIGNED NOT NULL,
  PRIMARY KEY (bucket_id),
  KEY ix_overviewdb_locator_buckets_shard (shard_id),
  CONSTRAINT fk_overviewdb_locator_buckets_shard
    FOREIGN KEY (shard_id) REFERENCES overviewdb_locator_shards (shard_id),
  CONSTRAINT chk_overviewdb_locator_buckets_id CHECK (bucket_id <= 65535)
);

CREATE TABLE overviewdb_locator_shard_allocator (
  allocator_id TINYINT UNSIGNED NOT NULL,
  next_shard_id BIGINT UNSIGNED NOT NULL,
  PRIMARY KEY (allocator_id),
  CONSTRAINT chk_overviewdb_locator_shard_allocator_id CHECK (allocator_id = 1),
  CONSTRAINT chk_overviewdb_locator_shard_allocator_next CHECK (next_shard_id >= 1)
);
```

`overviewdb_servers` also needs a locator endpoint column, for example `locator_endpoint VARCHAR(256)`, recorded at host start from `OverviewDb:LocatorEndpoint`. The existing `endpoint` column remains the publisher membership `QueryEndpoint`.

Operator seed:

- schema version `4`
- 256 shard rows, generation `1`, state `Open`, initial owners assigned by the operator
- 65,536 bucket rows using the mapping in section 5
- allocator `next_shard_id = 257`

### 8.2 Live reads

Every locator write and every group-less lookup reads, from the MySQL primary:

- `bucketId` → `shardId`
- shard owner, generation, and state
- owner `locator_endpoint`
- after a locator hit, each membership’s live partition owner, generation, and `QueryEndpoint`

Catalogue unreadability fails locator writes and Message-ID lookup closed. Last-known-good shard or bucket ownership is forbidden.

### 8.3 Required catalogue APIs for later stages

Stage 3 and later need, and do not have today:

- live shard read, shard list, bucket-map read
- partition list for rebuild inventory
- shard named-fence acquire, confirm, and release
- fenced state transitions for `Copying`, `Quiescing`, `Unavailable`, and `Rebuilding`
- atomic ownership and generation switch
- server locator-endpoint registration

---

## 9. Independent fencing design

Partition fencing stays unchanged:

- named lock `overviewdb:p:{partitionId}`
- partition-directory `writer.ovlk`
- live owner and generation re-read before append
- `ConfirmHeld` after durable append and sidecar persistence

Locator fencing is additional:

| Item | Selection |
|---|---|
| Named lock | `overviewdb:l:{shardId}` with invariant-culture decimal `shardId` |
| Timeout | 50 seconds, matching the current partition fence |
| Confirm | Same `CONNECTION_ID()` / `IS_USED_LOCK` check as `ConfirmHeldAsync` |
| OS lock | `writer.ovlk` in the shard directory |
| Collision | The `overviewdb:l:` prefix cannot collide with `overviewdb:p:` |

MySQL `GET_LOCK` names are limited to 64 characters. `overviewdb:l:` plus a decimal `ulong` fits.

### Write protocol

The live shard owner:

1. Confirms shard `writer.ovlk` is held.
2. Reads live shard owner, generation, and state from the primary.
3. Acquires `overviewdb:l:{shardId}`.
4. Re-reads live owner, generation, and writable state. Writable means `Open`, or `Copying` on the recorded source only.
5. Appends or confirms the locator record and durably flushes.
6. Confirms the fencing connection still holds the named lock.
7. Re-reads live owner, generation, and state.
8. Releases the fence.

Lock loss, generation loss, owner mismatch, or a non-writable state fails closed. Membership ACK is not issued.

### Lock ordering

1. Acquire, confirm, and release the partition fence around membership append.
2. Acquire, confirm, and release the shard fence around the locator write.
3. Never hold a partition fence while waiting for a shard fence.
4. Never hold a shard fence while waiting for a partition fence.
5. Rebuild may read partition memberships without taking partition write fences, using a recovered read-only snapshot on each owner. If a partition write is in flight, enumeration waits for that partition’s durable state or fails closed.

### MySQL unavailability and generation loss

If the primary is unreachable, locator writes and Message-ID lookup fail closed. If the owner loses its generation, subsequent writes fail the live re-read even if the process still holds `writer.ovlk`. A stale process that reacquires a named lock after a crash still fails the live owner and generation check.

### Startup and recovery

On process start, for each shard the catalogue records as locally owned:

1. Read live owner and generation.
2. Acquire shard `writer.ovlk`.
3. Recover the locator log.
4. Rebuild derived indexes.
5. If the log is missing or damaged, mark or keep the shard `Unavailable` and fail lookup closed until rebuild.

A healthy reopen restores durable locator state. It does not invent entries. Destination directories created during movement remain non-authoritative until the catalogue switch and destination activation.

---

## 10. Remote RPC design

### 10.1 Listener selection

| Option | Assessment |
|---|---|
| Reuse `QueryEndpoint` and `OVDM` | Current decoder accepts only operations `1` and `2`. Adding locator operations would mix publisher membership traffic with inter-server locator traffic on one allowlist. An OverviewDB address admitted for locator RPC could also submit frozen memberships unless a second, operation-level ACL were added. Group-less lookup is a shard-owner operation, not a partition-owner operation. |
| Sibling locator listener | Separate port, separate allowlist, separate protocol. Publisher `QueryEndpoint` remains the D5 contract. Rebuild export and movement copy can use locator-protocol limits without changing membership `MaxFrameBytes`. |

**Selected design:** sibling locator listener.

Configuration:

- `OverviewDb:LocatorEndpoint` — unicast `host:port`, same wildcard and local-NIC rules as `QueryEndpoint`
- `OverviewDb:LocatorAllowedSources` — authorised OverviewDB server addresses. Loopback is accepted. A non-loopback locator endpoint requires this list and a matching firewall.

This extends source-IP allowlisting to authorised OverviewDB servers. It is network admission only. It is not cryptographic authentication. TLS and mutual TLS remain out of D6 scope and are not an implementation prerequisite. Operators must not expose the locator port on an untrusted network.

Default production locator port is not selected here. Stage 3 chooses a default that does not collide with `11990` or other VectorNNTP listeners.

### 10.2 Protocol

Magic `OVDL` (`0x4C44564F` little-endian ASCII), version `1`. Length-prefixed frames, little-endian integers, length-prefixed byte fields, matching the existing membership-RPC encoding style. Message-ID and newsgroup octets are copied unchanged.

| Operation | Code | Purpose | Stage |
|---|---|---|---|
| UpsertConfirm | 1 | Durably write or confirm one membership reference | 4 |
| LookupMessageId | 2 | Return every locator reference for one Message-ID on this shard | 5 |
| ExportMemberships | 3 | Stream recovered partition memberships for rebuild | 6 |
| CopyShard | 4 | Stream shard frames to a non-authoritative destination | 7 |

`ExportMemberships` is sent to a partition owner. Stage 1 places it on the locator listener so rebuild traffic uses the OverviewDB allowlist rather than the publisher membership port.

### 10.3 UpsertConfirm request and response

Request fields:

- shard identity
- observed owner and generation, advisory only
- `bucketId`
- exact Message-ID octets
- canonical newsgroup octets
- `PartitionId` as `u64`
- article number as `u64`

The shard owner ignores the caller’s generation as authority. It recomputes `bucketId` from the exact Message-ID octets, confirms that the live bucket map assigns that bucket to the requested shard, validates live owner, generation, writable state, and both shard fences, then writes or confirms.

Success means the locator entry is durably present and the locator-shard fence was confirmed. Response statuses distinguish durable confirm, conflict, shard unavailable, catalogue unavailable, ownership mismatch, generation mismatch, and indeterminate failure. A remote success is never inferred from transport completion.

### 10.4 Sizes, timeout, and connections

| Limit | Value | Reason |
|---|---|---|
| UpsertConfirm request | Bounded by 250 + 256 octets plus headers; well under 1 KiB | One membership reference |
| LookupMessageId request | One Message-ID | Group-less shard lookup |
| LookupMessageId response | At most 256 memberships for current article fan-out; 1 MiB frame ceiling is sufficient | Worst-case 256 groups |
| Export / copy | Streamed 1 MiB frames with continuation | Rebuild and movement must not require one giant frame |
| Maximum frame | 1,048,576 bytes, matching current membership RPC | Reuse a known bound unless Stage 6 measurement requires a different export ceiling |

Timeout: the partition owner uses a bounded connect-and-response timeout analogous to the current membership timeout. A timeout is an ambiguous outcome, not confirmed absence.

Connection management: Stage 4 may open one TCP connection per locator call, matching current D5 publisher behaviour. Persistent connections are a later measurement option, not a correctness requirement.

### 10.5 Ambiguous outcomes and failure classification

If the locator RPC times out, disconnects, or returns indeterminate:

1. The partition owner does not ACK.
2. Retry uses the same membership identity and original `PartitionId` and article number.
3. The shard owner confirms an identical durable reference or repairs a missing one.
4. A conflicting reference fails closed.
5. Locator or catalogue failure is never treated as confirmed absence.

Local shard writes use the same upsert semantics in-process and still take the independent shard fence.

---

## 11. Rebuild and historical partition inventory

### 11.1 Inventory source

The repository has no partition-list API and no cluster snapshot. Rebuild cannot invent either.

Required consistency mechanism:

1. Fence the shard and set state `Unavailable`, then `Rebuilding`. Lookup fails closed. Locator writes fail closed. Membership ACK for Message-IDs that map to the shard fails closed.
2. Read a live primary list of every `overviewdb_partitions` row.
3. Include every listed partition unless the live owner, under a recovered read, confirms that the partition holds no memberships. `Creating` replacements are included and verified. `Open`, `Sealed`, draining, and drained partitions are included. Reserved `Copying` or `Switching` rows, if present, are included. `Retired` rows are included unless the live owner confirms emptiness.
4. For each included partition, contact the live partition owner at contact time. If that owner cannot be reached, opened, or verified, rebuild fails closed.
5. Enumerate recovered memberships from that owner’s durable partition state, bounded by the owner’s recovered log and `LastCommittedLogSeq`.
6. Hash each Message-ID, map the bucket to this shard, and append exact references.
7. Confirm each appended reference against the named partition: exact Message-ID, canonical newsgroup, `PartitionId`, and `ulong` article number.
8. Persist durable rebuild-completion metadata.
9. Set the shard `Open` only after that durable completion and verification.

Scanning only current open tails is insufficient. Sealed predecessors and replacement tails remain authoritative for previously assigned memberships.

### 11.2 Races

| Event | Required behaviour |
|---|---|
| New membership publication | Locator write for this shard is quiesced, so the membership is not ACKed. If the scan misses an unacked append, retry repairs the locator after the shard returns to `Open`. |
| Partition sealing or tail replacement | The predecessor remains in the inventory. Frozen memberships keep predecessor `PartitionId`. |
| Partition ownership movement | D6 does not move partitions. If D9 later moves a partition, rebuild uses the live catalogue owner and fails closed on unavailability. |
| Locator-shard movement | Movement must not start while the shard is `Unavailable` or `Rebuilding`. Rebuild must not run on a non-owner. |
| Process restart | Catalogue state remains `Unavailable` or `Rebuilding`. Restart rebuilds again from partition logs. Partial rebuilt files are not lookup authority. |

### 11.3 Completeness rule

If any relevant authoritative partition cannot be enumerated or verified, rebuild must not declare the shard complete. Partial lookup results must not be presented as complete group-less Message-ID resolution. An empty rebuilt shard is valid only when every inventoried partition was verified and no authoritative membership maps to the shard.

Rebuild reads partition logs, `catalogue.ovct` article-number assignments, and `memberships.ovma` producer assignments as needed to confirm memberships. The locator is never a rebuild source for membership data. Rebuild does not allocate article numbers and does not rewrite frozen assignments.

---

## 12. Shard movement state machine

This protocol moves a locator shard. It does not move partition logs.

### 12.1 States

| State | Authoritative owner | Writable | Lookup |
|---|---|---|---|
| `Open` | Recorded owner | Recorded owner | Recorded owner |
| `Copying` | Source | Source only | Source |
| `Quiescing` | Source | Nobody | Source |
| After switch commit, before destination activation | Destination | Nobody until activation | Fail closed |
| Destination `Open` at the new generation | Destination | Destination | Destination |
| `Unavailable` / `Rebuilding` | Recorded owner | Nobody | Fail closed |

### 12.2 Sequence

1. Verify source ownership and generation. Source holds shard `writer.ovlk`. State is `Open`.
2. Prepare the destination without making it authoritative or writable. Destination may copy or reconstruct. Destination copies are not lookup authority.
3. Under the shard named lock, set `Copying` and record `destination_server_id` and `movement_source_generation`.
4. Under a fenced transition, set `Quiescing`. The source stops admitting new locator writes.
5. Drain outstanding source writes. In-flight writes finish or fail. None ACK after fence loss. Drain completes when the source reports no in-flight locator write and `ConfirmHeld` still succeeds, or when the source process is gone and the named lock is free. Timeout fails the movement closed. The source remains owner.
6. Complete destination catch-up while the source is quiesced.
7. Verify destination completeness and durability against exact Message-ID octets, newsgroup, `PartitionId`, and `ulong` article number. Persist a durable catch-up completion record.
8. Under the shard named lock, in one primary transaction, set `server_id` to the destination, increment generation, set `Open`, and clear movement metadata. The commit is the linearisation point.
9. Activate the destination: re-read live ownership, acquire destination `writer.ovlk`, recover the shard, then serve lookup and writes.
10. Keep the source permanently fenced from further writes. Source `writer.ovlk` on the old directory does not restore authority.
11. Recover interrupted transitions to exactly one authoritative owner.

Catch-up after the switch is forbidden. No membership update is acknowledged against a destination that is not yet authoritative.

### 12.3 Crash recovery

| Crash point | Authoritative owner | Recovery |
|---|---|---|
| Before `Copying` commit | Source | Retry or abort. No destination authority. |
| During `Copying` | Source | Destination copies discarded or recopied. Source remains writable. |
| During `Quiescing` or drain | Source | Writes remain failed closed until movement resumes or is aborted back to `Open`. |
| After catch-up, before switch commit | Source | Destination files remain non-authoritative. Source can return to `Open` or resume the switch. |
| After switch commit, before destination activation | Destination | Lookup fails closed. Destination activates or rebuilds. Source rejects writes. |
| After destination activation | Destination | Normal `Open` recovery. |
| Source crash after switch | Destination | Stale source writes fail live owner and generation checks. |

Recovery never leaves two writable authoritative owners.

---

## 13. Publisher recovery integration

Current D5 recovery treats grouped `Present` as completion. After D6 that path is insufficient.

Required D4/D5 changes, specified here and not implemented in Stage 1:

1. Publisher grouped lookup remains the first recovery observation.
2. Grouped `Present` establishes that the partition holds the membership. It does not record journal `Committed`.
3. After grouped `Present`, the publisher calls frozen publish, or an equivalent confirm-and-repair membership RPC, against the frozen partition owner.
4. The partition owner confirms or repairs the locator entry using the original membership identity, `PartitionId`, and article number.
5. If the locator entry is missing, repair uses that immutable assignment. It does not allocate a new article number, change the frozen target, or advance the producer sequence.
6. The locator update is independently fenced and durably confirmed.
7. The partition owner returns `AlreadyPresent` only after locator confirmation.
8. The publisher records journal `Committed` only after that strengthened ACK.
9. `LogicalCompleted` remains conditional on every frozen membership being complete.

Ambiguous membership or locator RPC outcomes remain reconciled by identity. Only confirmed grouped absence permits a new ingest. Unavailability remains fail-closed.

No new journal state is required if `Committed` remains downstream of the strengthened membership ACK.

NNTP `240` and TAKETHIS `239` remain in-memory queue admission.

---

## 14. Failure matrix and recovery semantics

Unavailability is never confirmed absence.

| Failure | Membership append | Locator update | Membership ACK | Group-less lookup |
|---|---|---|---|---|
| MySQL unavailable | Fails closed | Fails closed | Fails closed | Unavailable |
| Partition owner unavailable | Retry / unavailable | Not attempted for a new append; repair retries if the membership is already durable | Retry | Confirmation of that partition’s hit fails closed |
| Locator owner unavailable | May already have succeeded | Fails closed | Fails closed | Unavailable |
| Partition fence lost | Fails closed | Not reached for that attempt | Fails closed | Grouped lookup may still succeed if the partition is readable |
| Locator fence lost | Membership may already be durable | Fails closed | Fails closed | Unavailable until the live owner recovers |
| Shard log damaged | Membership append may succeed | Fails closed | Fails closed | Unavailable |
| Shard `Unavailable` or `Rebuilding` | Membership append may succeed | Fails closed | Fails closed | Unavailable |
| `Copying` | Membership append may succeed | Retry against the source | Succeeds only after source locator durability | Source |
| `Quiescing` | Membership append may succeed | Fails closed | Fails closed | Source |
| After switch, before activation | Membership append may succeed | Fails closed | Fails closed | Unavailable |
| Stale source after switch | Partition writes still follow partition fencing | Fails closed | Fails closed | Stale source is not lookup authority |
| Conflicting locator reference | Membership remains durable | Fails closed | Fails closed | Fail closed |

Confirmed group-less absence is allowed only when the live authoritative shard is `Open`, recovered or rebuilt, and the exact Message-ID is absent. Confirmed grouped absence remains the current partition lookup contract and still requires a reachable, verified partition.

---

## 15. Capacity and performance assumptions

No locator measurement exists. The figures below are assumptions or existing non-locator evidence. They are not targets.

### 15.1 Repository-backed bounds

| Quantity | Bound or observation |
|---|---|
| Message-ID length | 5–250 octets after OverviewDB canonicalisation. RFC 5536 maximum is 250 including brackets. |
| Newsgroups per article | 1–256 |
| Article number | `ulong`, `1` through `ulong.MaxValue` |
| Server count | `server_id` 1–255 |
| Partition linger evidence | [`OVERVIEWDB-LINGER.md`](OVERVIEWDB-LINGER.md) records local ingest linger on named machines. Those numbers are not locator measurements. |
| Decision 2 scale | About 70 billion records in one logical newsgroup is an accepted product requirement. Measured locator capacity is unknown. |

### 15.2 Explicit planning assumptions

These assumptions are labelled because the repository does not measure them:

| Quantity | Planning assumption | Needs later measurement? |
|---|---|---|
| Average Message-ID length | 40 octets | Yes |
| Worst-case Message-ID length | 250 octets | Bound is verified; frequency is not |
| Memberships per logical article | 1.2 average, 256 worst case | Yes |
| Memberships per Message-ID | Usually 1; worst case 256 | Yes |
| Cross-post distribution | Unknown | Yes |
| Near-term locator entries | `10^8` membership references | Planning envelope only |
| Medium locator entries | `10^9` membership references | Planning envelope only |
| In-memory bytes per membership reference | Unmeasured. A compact representation must store exact Message-ID octets, canonical newsgroup, `PartitionId`, and `ulong` article number, plus map overhead | Yes, Stage 2/8 |
| Lookup rate and update rate | Unknown. Update rate follows membership publication rate. Lookup rate is currently zero because group-less lookup is unimplemented | Yes |
| Remote locator updates | One extra OverviewDB hop when the shard owner is not the partition owner | Yes, Stage 4/8 |
| Durable locator write cost | At least one local durable flush, plus a MySQL named-lock round trip, plus a possible remote RPC | Yes |
| Rebuild scan | Must read every inventoried partition on every shard rebuild. Cost grows with partition count and membership volume | Yes, Stage 6/8 |

### 15.3 What later stages must measure

- locator insert throughput and durable write latency
- locator lookup latency
- membership ACK latency before and after the locator wait
- rebuild throughput and duration per shard
- shard memory consumption
- shard movement duration
- lookup behaviour during movement and rebuild
- named-lock contention on a hot shard

Do not invent throughput or latency targets until those measurements exist.

---

## 16. Stage 2 implementation breakdown

Stage 2 remains unauthorised. If later authorised, Stage 2 implements only the local shard store and recovery. It does not add catalogue DDL, locator RPC, membership ACK integration, group-less cluster lookup, rebuild, or movement.

### Stage 2 scope

- Locator record codec for `MembershipReference` version 1.
- XxHash3 fingerprint, `bucketId` derivation, and exact Message-ID verification helpers.
- Local shard directory layout under `{DataDirectory}/locator/{shardId:x16}/`.
- Exclusive `writer.ovlk` on the shard directory.
- Durable locator append, CRC-32C frames, covering flush, torn-tail recovery, and fail-closed complete-frame corruption.
- Derived in-memory Message-ID map rebuilt on open.
- Healthy reopen versus missing or damaged log fail-closed.
- Idempotent identical re-append and conflict detection.
- `ulong` article numbers including `long.MaxValue + 1` and `ulong.MaxValue`.

### Stage 2 files

New OverviewDB locator storage types. Reuse `ExclusiveWriterLock`, `IDurableStorage`, CRC-32C, and `DurableFileStore` where that reuse does not mix locator records into partition membership logs. No Common membership-RPC change is required for Stage 2. No SQL change is required for Stage 2.

### Stage 2 tests

- deterministic XxHash3 and `bucketId` selection
- hash collision does not merge Message-ID identity
- durable append and reopen
- torn-tail truncation
- damaged complete frame fails closed
- second process cannot open the same shard directory
- identical retry is idempotent
- conflicting `PartitionId` or article number fails closed
- unsigned article-number boundaries

### Stage 2 exit

A local shard survives process restart, rejects a second writer, and fails closed when the log is damaged. Stage 2 does not ACK memberships and does not serve cluster lookup.

### Later stages that consume this design

- **Stage 3:** operator DDL, schema version 4, bucket map, shard fencing, partition list, locator endpoint and allowlist.
- **Stage 4:** `OVDL` upsert, membership ACK integration, publisher `Committed` rule.
- **Stage 5:** group-less lookup and partition confirmation.
- **Stage 6:** rebuild inventory, membership enumeration, remote export.
- **Stage 7:** quiesced movement.
- **Stage 8:** measurement.

---

## 17. Risks and unresolved questions

### Risks

- Unauthenticated locator RPC on a trusted network remains a recorded limitation. Allowlisting is not authentication.
- Rebuild of one shard must contact every relevant partition owner. A single unavailable historical partition keeps the shard unavailable.
- Immediate durable flush of every locator write may dominate membership ACK latency. That cost is unmeasured.
- In-memory locator maps can become large. 256 initial shards reduce per-shard working set; they do not prove Decision 2 scale.
- Current `OverviewPartition` has no public membership iterator. Stage 6 must add enumeration without weakening partition fencing.
- `DurableAppendLog` is partition-oriented. Stage 2 must not write locator records into membership logs.

### Unresolved questions

These do not block the Stage 1 design. They remain open:

- Default locator listen port.
- Measured average Message-ID length, fan-out, and locator memory.
- Whether Stage 2 reuses `DurableAppendLog` or implements a sibling locator log that shares only durability primitives.
- Rebuild and movement parallelism after measurement.
- Whether later D8 Reader serving calls `LookupMessageId` on the shard owner or a future Reader aggregation endpoint. D6 implements the OverviewDB API. D8 owns NNTP commands.

No remaining owner architecture blocker was found for Stage 1. Stage 2 is not authorised by this document.

---

## 18. Acceptance criteria

Stage 1 is complete when all of the following are true:

1. This specification records the selected hash, key construction, virtual-bucket map, initial shard count, record model, storage layout, catalogue model, independent fencing, sibling locator RPC, rebuild inventory, movement state machine, and publisher-recovery rule.
2. Every selected design is consistent with D6-1, D6-2, D6-3, and R1–R5.
3. Partition and locator fencing are specified as independent domains.
4. Membership ACK durability includes remote locator confirmation.
5. Rebuild cannot return partial results as complete and cannot omit sealed predecessors or replacement tails.
6. Shard movement cannot create two authoritative writers and defines the catalogue switch commit as the linearisation point.
7. Retries never change frozen assignment, article number, or producer sequence.
8. Article-number paths use `ulong`.
9. Stage 2 is specified as local store and recovery only.
10. No locator implementation, SQL, source, test, or configuration change is made by Stage 1.
11. D6 remains unimplemented. Stage 2 remains unauthorised.

Required review against D1–D5 implementation:

- Current receiver ACK and publisher `Present` completion remain D5 behaviour until a later authorised stage changes them.
- Current grouped lookup remains partition-local.
- Current schema version 3 remains in force until operators apply a later authorised DDL.
- Current `OVER` placeholders remain unchanged.

Stage 1 does not implement D6. Stage 1 does not start Stage 2.
