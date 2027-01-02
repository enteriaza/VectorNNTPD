# OverviewDB storage format

**Date:** 2026-12-24
**Status:** Production formats used by `VectorNNTPD.OverviewDbService`. D1 updated identity encoding and added a derived article-number index.

All multi-byte integers are little-endian. CRC fields use CRC-32C (Castagnoli). Golden vectors for the Phase 1 formats remain in `tests/VectorNNTPD.OverviewDbService.Tests/Fixtures/vectors.json`. D1 changed the identity-page layout so article numbers are unsigned 64-bit.

## Identity

The definitive identity of a catalogue record is `(newsgroup, Message-ID)` using the exact Message-ID octets. A 64-bit XxHash3 fingerprint is a candidate filter only. Every candidate is verified against the full Message-ID octets.

Live records store a signed UTC Unix timestamp and regenerate the 31-byte canonical Date. Historical records may preserve original Date octets.

## Ingestion batch (`OVB1`)

Version 1 remains readable. Version 2 is the current write format. Version 2 adds a header CRC covering magic, version, record count, producer identity, first sequence, and the payload CRC.

Empty batches are rejected. Record producer sequences must be contiguous from `first_producer_seq`.

## Log segment (`OVLG`)

Each partition log directory contains `*.ovlg` segments named from a 16-digit hexadecimal segment identity.

The 64-byte header stores partition identity, segment identity, first log sequence, creation time, and a header CRC.

Each frame is:

- `u32` payload length
- `u32` CRC-32C of the payload
- payload bytes

The payload stores source kind, Date mode, locally assigned `log_seq`, `group_id`, overview fields, exact Message-ID octets, and optional historical Date octets.

The writer assigns `log_seq`. Callers do not supply it on the production commit path.

The open log retains frame locators. Overview payloads are read from disk by log sequence when a serving query returns a hit.

## Identity page (`IDX1`)

Identity pages use format version 2. An identity entry is 20 bytes: fingerprint, `group_id`, and unsigned 64-bit article number. Pages are 4096 bytes and hold 204 entries. Article numbers `1` through `ulong.MaxValue` are valid. Zero is rejected.

After publication the partition writes `identity.ovix` as:

- `OVIX` magic
- `u16` identity format version 2
- `u32` entry count
- `u32` page count
- concatenated 4096-byte pages

The snapshot is derived state. Recovery rebuilds identity entries from the durable log and `catalogue.ovct` assignments, then rewrites the snapshot. Lookup after publication uses the rebuilt identity index and exact Message-ID verification.

## Article-number index (`OVAN`)

`articles.ovan` is derived serving state written after publication. It stores group identity, unsigned 64-bit article number, and log sequence, sorted by `(group_id, article_number)`, and ends with CRC-32C. Lookup and range queries use the rebuilt ordered index. A missing, truncated, or CRC-invalid file is replaced after rebuild from the log and catalogue.

## Serving records

`ServingCodec.TryBuildOverview` builds tab-separated overview octets: Subject, From, Date, Message-ID, References, `:bytes`, `:lines`. Compressed `OVBL` serving blocks remain defined by the codec and are not published by this establishment.

## Local sidecars

These files are local durability metadata. They are not Phase 1 golden formats. Each sidecar ends with a CRC-32C of the preceding bytes. Complete checksum or length failure fails closed.

| File | Magic | Contents |
|---|---|---|
| `groups.ovgd` | `OVGD` | Stable `group_id` to canonical newsgroup name mapping |
| `producers.ovps` | `OVPS` | Producer identity, last accepted sequence, last batch CRC |
| `catalogue.ovct` | `OVCT` | Publication flag, last committed log sequence, next article numbers, assignments |
| `prepare.ovpr` | `OVPR` | In-flight ingest that recovery must complete or discard |
| `identity.ovix` | `OVIX` | Published identity snapshot |
| `articles.ovan` | `OVAN` | Published article-number index |
| `memberships.ovma` | `OVMA` | Original producer identity and sequence for each `(group_id, Message-ID)` membership |

Sidecar replacement writes a temporary file, flushes it, replaces the destination, and flushes the directory.

`catalogue.ovct` assignments remain the durable source of article numbers. Next-article values are unsigned 64-bit. After `ulong.MaxValue` is assigned, the stored next value is `0` and further allocation fails closed.

## Partition layout

```text
{DataDirectory}/partitions/{partitionId:x16}/
  writer.ovlk
  log/writer.ovlk
  log/*.ovlg
  groups.ovgd
  producers.ovps
  catalogue.ovct
  prepare.ovpr
  identity.ovix
  articles.ovan
  memberships.ovma
```

`writer.ovlk` is a stable exclusive-writer lock file. It is not a record format. The process creates it if absent, holds an exclusive operating-system lock on it for the writer lifetime, and does not delete it on shutdown.
