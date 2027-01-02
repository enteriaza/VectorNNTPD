# OverviewDB ingestion contract

**Date:** 2026-12-24
**Status:** Phase E1 implemented the publisher-side durable journal, producer identity, schema version 2, canonicalisation, and expiration removal. D3 implemented OverviewDB-side membership fan-out. D4 redesigned the publisher journal for frozen multi-membership recovery. D5 implemented production membership publication over the catalogue-recorded membership RPC. RabbitMQ confirmation is not OverviewDB membership durability.

This document is the current publisher-to-storage contract. Phase D findings that E1 implemented are recorded as completed decisions. Consumer behaviour stays future work for Phase E2.

Labels:

- **Implemented:** present in current source.
- **Future:** required before production ingest; not implemented in E1.

The delivery model is at-least-once publication with durable producer identity and idempotent OverviewDB ingestion. It is not exactly-once delivery.

## A. Implemented publisher contract

### Wire message

`src/VectorNNTPD.Common/Articles/OverviewDb/OverviewArticleV1.proto` defines proto3 `OverviewArticleV1` schema version 2:

| Field | Number | Type |
|---|---|---|
| `schema_version` | 1 | `uint32` (`2`) |
| `article_id` | 2 | `bytes` |
| `message_id` | 3 | `bytes` |
| `newsgroups` | 4 | repeated `bytes` |
| `subject` | 5 | `bytes` |
| `from` | 6 | `bytes` |
| `date` | 7 | `bytes` |
| `references` | 8 | `bytes` |
| `bytes` | 9 | `uint32` |
| `lines` | 10 | `uint32` |
| `producer_id` | 11 | `uint64` |
| `producer_seq` | 12 | `uint64` |

The article body is never included. Field numbers 1–12 stay stable.

`OverviewArticleV1Codec.Encode` canonicalises CanonicalV1 metadata, writes schema version 2, and requires a non-zero producer identity and sequence. `Decode` rejects unsupported schema versions, zero producer fields, and an article identity that is not 32 bytes. Truncation and unknown wire types throw `InvalidOperationException`.

Retries publish the journal's stored protobuf bytes. They do not re-encode.

### Canonicalisation

Canonicalisation happens once, before serialization. Invalid metadata is rejected with `OverviewCanonicalisationException`. Permanent canonicalisation failures are not requeued onto the article ingestion queue.

| Field | Rule |
|---|---|
| Message-ID | Unfold only. Case is preserved. The value is not rewritten. Unfolding a fold inserts SP, which is then rejected. After unfolding it must pass Common RFC 5536 validation and OverviewDB length/octet rules. |
| Article identity | BLAKE3 of the canonical Message-ID octets. |
| Newsgroups | Unfold, trim SP/HTAB, ASCII-lowercase, reject empty tokens, empty dotted components, duplicates, more than 256 names, names longer than 256 octets, and names outside `[a-z0-9+_-]`. |
| Subject / From / References | Unfold folded lines to one SP. Remaining HTAB becomes SP. Reject CR, LF, NUL, and octets above `0x7E`. |
| Date | Must already be the canonical 31-byte UTC form. Non-canonical Date is rejected. |

One logical article, including a multi-newsgroup article, is one producer sequence and one payload. OverviewDB expands that article into newsgroup overviews inside partition `1`.

### Producer identity and partition

Each ReaderService or TransitService installation has its own journal directory and therefore its own stable non-zero `ProducerId`. The two hosts do not share a sequence stream.

- Identity is persisted in `producer.id` (8-byte little-endian id plus IEEE CRC-32).
- Sequences start at `1` and are contiguous per producer and partition.
- Sequences are assigned at the publisher, never on OverviewDB receipt.
- Partition identity is explicit and currently `1` for every newsgroup. There is no hash-based or date-based routing.

`Nntpd:OverviewDbJournalDirectory` defaults to `overviewdb-journal`. Relative values resolve against `AppContext.BaseDirectory`.

### Durable journal

Common owns the journal format because Reader and Transit must persist the same crash-consistent records. Common still does not publish to RabbitMQ or declare OverviewDB topology.

Directory contents:

- `producer.id`
- append-only `journal.ovdj`

The current journal format is version 2. Version-1 journals are upgraded under the crash-safe protocol in [`OVERVIEWDB-D4-PUBLISHER-JOURNAL.md`](OVERVIEWDB-D4-PUBLISHER-JOURNAL.md). Each record keeps the E1 44-byte header and IEEE CRC-32 trailer. Version-2 types are logical submit (`10`), membership state (`11`), and logical completed (`12`).

A logical submit freezes the canonical target newsgroup set and stores the exact protobuf payload. Membership records freeze partition, generation, article number when known, and producer sequence. Sequence assignment and payload persistence remain one append followed by `Flush(flushToDisk: true)`.

Recovery:

- a torn trailing record is truncated
- a complete record with a bad header, checksum, identity, non-contiguous sequence, or payload mismatch fails closed
- unfinished memberships are recovered from the frozen journal state

Until a D5 membership sink is registered, RabbitMQ confirmation still marks the logical article published. That confirmation is not OverviewDB ingestion.

### Publication path

`IncomingSpoolWriterService` journals the article, then schedules publication. Article workers do not wait for RabbitMQ confirmation. News log and Path survey still run after journal acceptance, in that order. The body is discarded afterwards.

The in-memory OverviewDB work queue is a scheduling and backpressure notification. The journal is authoritative.

`OverviewDbPublisherPool` uses one ordered publication stream. Sequence `N+1` cannot overtake sequence `N`. Configured publisher-worker min/max values cannot create a second stream.

Publication:

- default exchange, routing key `overviewdb.queue`
- persistent delivery, mandatory publish, publisher confirms
- AMQP `AppId` is the publisher FQDN
- AMQP `MessageId` remains a per-attempt Guid and is not OverviewDB identity
- AMQP expiration is omitted

Nack, return, channel loss, connection replacement, or an unobserved confirm retries the same journal entry: same producer id, partition, sequence, and payload bytes. A new sequence is not allocated on retry.

Shutdown cancels publication after a bounded drain. Unconfirmed journal entries remain pending and are recovered on the next start.

Crash after broker acceptance but before the published record is written causes a safe republish of the same bytes. OverviewDB storage already treats a last-range retry as idempotent once a consumer exists.

### RabbitMQ topology

Reader, Transit, and OverviewDB still declare the same queue. E1 did not add exchanges, bindings, TTL, delivery limits, or dead-letter arguments.

| Property | Value |
|---|---|
| Exchange | default (`""`) |
| Queue / routing key | `overviewdb.queue` |
| Type | quorum (`x-queue-type`) |
| Durable / exclusive / auto-delete | `true` / `false` / `false` |
| Other arguments | none |
| `x-message-ttl` | absent |
| Publisher expiration | omitted |

## B. Storage contract still required of a future consumer

A producer batch remains `IngestionBatch`:

- `ProducerId` (`ulong`)
- `FirstProducerSeq` (`ulong`)
- one or more `IngestionRecord` values with contiguous `ProducerSeq`

`OverviewPartition.IngestAsync` returns `IngestReceipt` only after durable log append, durable producer-sequence state, and duplicate recognition.

Producer-sequence rules are unchanged:

- a new producer must start at sequence 1
- the next batch must start at `last_seq + 1`
- a gap is rejected
- a regression after a later sequence is rejected
- retry of the last accepted range is idempotent when the encoded batch CRC matches

Identity remains exact `(group_id, Message-ID octets)` inside one partition.

A future consumer must map one schema-v2 message to one `IngestionBatch` with `FirstProducerSeq` equal to the message sequence, live canonical Date converted to `CanonicalUtc`, and partition `1`.

## C. Completed E1 decisions

| Decision | E1 result |
|---|---|
| Producer identity | Persisted non-zero `ProducerId` per publisher installation |
| Sequence assignment | Assigned and journalled at the publisher; starts at 1 |
| Retry identity | Same producer id, sequence, and payload bytes |
| Partition mapping | Partition `1` for every newsgroup |
| Multi-newsgroup | One submission, one sequence |
| Canonicalisation | Explicit publisher-side policy; invalid metadata rejected |
| Expiration | Per-message expiration removed |
| Contract version | Schema version 2 with fields 11 and 12 |
| Durability boundary | Durable journal append is publisher acceptance; RabbitMQ confirm is not OverviewDB ingestion |

## D. Future work (Phase E2 and later)

These items are not implemented:

- OverviewDB RabbitMQ consumer
- ACK only after successful `IngestAsync`
- prefetch and consumer concurrency
- consumer-side poison handling and quarantine/dead-letter topology
- mapping live Date octets to `CanonicalUtc` at ingest
- numbered serving / `FinaliseAsync`

Permanent consumer failures must not be retried indefinitely and must not be silently discarded. E1 did not add dead-letter topology in preparation for that work.

Publisher-side permanent local failures already stop: invalid metadata is not requeued as article work, and journal corruption fails closed at startup.

## E. Known limitations

- Publication is at-least-once. A crash after broker accept and before the published journal record republishes the same message.
- AMQP `MessageId` still changes on every publish attempt.
- Journal checksums are IEEE CRC-32, not OverviewDB CRC-32C.
- Common journal writes flush the file. They do not currently flush the directory entry after creating `producer.id`.
- Journal compaction is not implemented. Published records remain in the append-only file.
- The OverviewDB host still does not consume `overviewdb.queue`.
- D4 freezes per-membership publication state in the journal. Production Reader/Transit still acknowledge logical articles on RabbitMQ confirm until a D5 membership sink is registered.
- Until a consumer exists, queued messages remain on the broker. They are no longer discarded by a 2-second publisher expiration.
