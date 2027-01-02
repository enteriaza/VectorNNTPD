# OverviewDB D6 Stage 4 — OVDL locator RPC and durable membership integration design

**Date:** 2026-12-24
**Status:** Stage 4 design recorded against the accepted Stage 1 and Stage 3 decisions. The project owner authorised Stage 4 implementation on 2026-12-24. Stage 5 and later stages remain unauthorised. D6 remains incomplete.

Authoritative contracts:

- [`OVERVIEWDB-D6-STAGE-1-DESIGN.md`](OVERVIEWDB-D6-STAGE-1-DESIGN.md)
- [`OVERVIEWDB-D6-STAGE-3-DESIGN.md`](OVERVIEWDB-D6-STAGE-3-DESIGN.md)
- [`OVERVIEWDB-D6-IMPLEMENTATION-PLAN.md`](OVERVIEWDB-D6-IMPLEMENTATION-PLAN.md)
- [`OVERVIEWDB-D5-PRODUCTION-PUBLICATION.md`](OVERVIEWDB-D5-PRODUCTION-PUBLICATION.md)
- [`OVERVIEWDB-D0-DECISION-REGISTER.md`](OVERVIEWDB-D0-DECISION-REGISTER.md)

This document records the Stage 4 contract that the implementation must satisfy. Historical Stage 1–3 audit reports are unchanged.

## Objective

A partition owner may acknowledge a membership only after both of the following are durable and correctly fenced:

1. The membership exists on the authoritative partition with the frozen article number and producer assignment.
2. The corresponding locator reference exists on the locator shard selected from the exact Message-ID octets.

A partition append alone is not membership ACK. A locator update alone is not proof that the partition membership exists.

## Durability sequence

1. The partition owner accepts the frozen membership RPC and durably appends the membership under the partition fence.
2. The partition fence is released. The partition fence is never held while waiting for a locator shard.
3. The partition owner hashes the exact Message-ID octets with the existing `Fingerprint.Compute` / `LocatorHash.BucketId` path and maps the bucket through the live MySQL catalogue.
4. The partition owner writes or confirms the locator reference through the local Stage 3 fenced facade when the shard is local, or through `OVDL` UpsertConfirm when the shard is remote.
5. The locator owner returns success only after the locator record is durable and the locator fence has been confirmed.
6. The partition owner reconfirms live partition ownership and the partition fence, then returns `Durable` or `AlreadyPresent`.
7. The publisher journal records membership `Committed` only after that ACK.
8. The logical submission becomes `LogicalCompleted` only after every frozen membership has reached that durable state.

NNTP POST `240` and TAKETHIS `239` remain queue admission. They are not OverviewDB durable acceptance.

## OVDL protocol

- Magic: `OVDL` (`0x4C44564F` little-endian).
- Version: `1`.
- Stage 4 operation: `UpsertConfirm` (`1`). `LookupMessageId` (`2`), `ExportMemberships` (`3`), and `CopyShard` (`4`) remain later-stage operations and are rejected.
- Transport: sibling locator listener. Publisher membership traffic stays on `OVDM` / `QueryEndpoint`.
- Framing: 4-byte little-endian length prefix, maximum frame 1,048,576 bytes, length-prefixed byte fields, matching membership RPC style.
- One TCP connection per call is sufficient.

UpsertConfirm request fields:

- shard identity
- advisory owner and generation
- `bucketId`
- exact Message-ID octets
- canonical newsgroup octets
- `PartitionId` as `u64`
- article number as `u64`

The protocol does not transmit overview text, article bodies, or a cached locator `ServerId`. Message-ID and newsgroup lengths follow the existing OverviewDB bounds: Message-ID 5–250 octets, newsgroup at most 256 octets.

Malformed, truncated, oversized, unsupported, or trailing data is rejected. Remote length fields never drive unbounded allocation. A malformed request must not crash the listener.

Response statuses distinguish durable insert, identical already-present, catalogue unavailable, shard unavailable, ownership mismatch, generation mismatch, invalid request, conflict, indeterminate failure, bucket mismatch, and non-writable shard. Transport completion is never durable success. Unavailability is never `ConfirmedAbsent`.

## Endpoint resolution

Before a remote write the sender:

- reads the live bucket map, shard row, and advertised locator endpoint from the MySQL primary
- confirms the Message-ID bucket maps to the selected shard
- fails closed if the catalogue cannot be read
- never reuses a previously known endpoint after catalogue failure

The receiver independently:

- recomputes the bucket from the exact Message-ID octets
- confirms the target shard is locally owned
- confirms the shard is writable
- confirms the live bucket map
- ignores the sender's ServerId and generation as authority
- writes only through the Stage 3 fenced facade

## Idempotency

Identity is `(canonical newsgroup octets, exact Message-ID octets)`.
Stored reference is `(PartitionId, ulong article number)`.

- Identical existing reference returns `AlreadyPresent`.
- A conflicting PartitionId or article number fails closed and never overwrites.
- A lost response after a durable locator write is retried with the same frozen assignment.
- A locator record that has become durable is never rolled back.
- An ambiguous locator response never allocates a new article number.

## Publisher journal

Grouped `Present` establishes partition membership. After Stage 4 it is not journal `Committed`. Recovery freezes the original assignment if needed, then calls frozen publish so the partition owner can confirm or repair the locator reference. `Committed` follows that locator-confirmed ACK. `LogicalCompleted` waits for every frozen membership.

The existing journal format already represents membership completion. Stage 4 does not add a second journal format.

## Failure handling

All listed failure paths fail closed and preserve durable records:

- locator server unavailable, accept-then-close, connection loss before or during the request, and lost response after commit
- MySQL catalogue unavailable at sender or receiver
- locator ownership or generation change
- locator fence loss during durable append
- partition fence loss after locator success
- bucket mapping mismatch and non-writable shard
- identical retry after ambiguous success
- conflicting assignment
- partial fan-out
- publisher restart with incomplete membership publication

## Security

Source-IP allowlisting remains network admission only. It is not cryptographic authentication. Stage 4 does not add TLS or mTLS. The locator port remains restricted to trusted internal networks. There is one authoritative owner per shard and no last-known-good ownership fallback.

## Out of scope

Stage 4 does not implement group-less Message-ID lookup, `OVER <message-id>`, locator rebuild, shard movement, partition movement, rebalancing, replication, TLS/mTLS, or D8 Reader aggregation.
