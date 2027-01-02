# OverviewDB D6 Stage 5 — Group-less Message-ID resolution design

**Date:** 2026-12-24
**Status:** Stage 5 design recorded against the accepted Stage 1–4 contracts. The project owner authorised Stage 5 implementation on 2026-12-24. Stage 6 and later stages remain unauthorised. D6 remains incomplete.

Authoritative contracts:

- [`OVERVIEWDB-D6-STAGE-1-DESIGN.md`](OVERVIEWDB-D6-STAGE-1-DESIGN.md)
- [`OVERVIEWDB-D6-STAGE-3-DESIGN.md`](OVERVIEWDB-D6-STAGE-3-DESIGN.md)
- [`OVERVIEWDB-D6-STAGE-4-DESIGN.md`](OVERVIEWDB-D6-STAGE-4-DESIGN.md)
- [`OVERVIEWDB-D6-IMPLEMENTATION-PLAN.md`](OVERVIEWDB-D6-IMPLEMENTATION-PLAN.md)
- [`OVERVIEWDB-D5-PRODUCTION-PUBLICATION.md`](OVERVIEWDB-D5-PRODUCTION-PUBLICATION.md)

This document records the Stage 5 contract. Historical Stage 1–4 audit reports are unchanged.

## Objective

Given exact Message-ID octets, return every known durable newsgroup membership for that Message-ID. The locator is an index of membership references. The partition store remains membership authority. A locator hit is not treated as verified membership until the live partition owner confirms the original article number.

The result distinguishes:

- locator discovery
- successful partition verification
- confirmed absence
- unavailable or indeterminate lookup

Unavailable and indeterminate outcomes are never `NotFound`. A partial membership list is never a complete `Found` result.

## Identity and hashing

- Exact Message-ID octets are identity. Octets are not rewritten.
- Membership identity is `(canonical newsgroup octets, exact Message-ID octets)`.
- Hashing uses the existing `Fingerprint.Compute` implementation.
- The established 65,536 virtual-bucket map selects the current physical shard from the live MySQL primary.
- A fingerprint is not proof of Message-ID equality.
- Invalid Message-IDs fail with `InvalidMessageId` using `ContractRules.IsAcceptableMessageId`.

One Message-ID hashes to one virtual bucket. Under the current catalogue map that bucket names one physical shard. Every membership of that Message-ID therefore lives on that one shard. The live bucket map remains authority. Stage 5 does not assume a future remapping cannot change the selected shard, and it does not invent extra shards.

## Lookup API

`IOverviewMessageIdLookup.LookupAsync` accepts exact Message-ID octets and returns:

- zero or more verified memberships
- each membership’s canonical newsgroup, `PartitionId`, unsigned 64-bit article number, and live partition-location observations
- the exact Message-ID octets used for verification

Outcomes:

| Status | Meaning |
|---|---|
| `Found` | Every locator reference was verified against the live partition owner |
| `NotFound` | The live Open authoritative shard was queried successfully and the exact Message-ID is absent |
| `LocatorUnavailable` | The locator shard or advertised endpoint could not be queried |
| `CatalogueUnavailable` | The MySQL primary could not be read |
| `OwnershipMismatch` | The live locator or partition owner changed or does not match |
| `GenerationMismatch` | The live locator or partition generation changed |
| `Indeterminate` | The outcome is unknown. Absence is not confirmed |
| `InvalidMessageId` | The Message-ID octets fail the established identity rules |
| `PartitionUnavailable` | A locator reference named a partition that is not currently readable |
| `Conflict` | Membership references or partition records disagree |
| `BucketMismatch` | The live bucket map does not match the queried shard |

`NotFound` is valid only when every required locator shard was queried successfully and no matching reference exists. Confirmed group-less absence also requires the live authoritative shard to be `Open`.

## Catalogue and locator resolution

Every lookup reads, from the MySQL primary:

- `bucketId` → `shardId`
- shard owner, generation, and state
- owner `locator_endpoint`
- after a locator hit, each membership’s live partition owner, generation, and `QueryEndpoint`

Catalogue unreadability fails closed. Last-known endpoints are never reused.

Readable locator states are `Open`, `Copying`, and `Quiescing`. `Unavailable` and `Rebuilding` fail closed. Lookup is read-only. It does not take a write fence, mutate the locator log, repair data, or mark a shard healthy.

## OVDL LookupMessageId

Stage 5 extends `OVDL` version 1. Framing, magic, length prefix, and the 1,048,576-byte frame ceiling remain unchanged. A version change is unnecessary because operation `2` was reserved for this stage.

Lookup request fields:

- shard identity
- advisory owner and generation
- `bucketId`
- exact Message-ID octets

Lookup response fields:

- classified status
- shard identity and live generation
- exact Message-ID octets
- zero to 256 memberships, each with canonical newsgroup, `PartitionId`, and article number
- diagnostic reason

The receiver recomputes the bucket, reads live catalogue state, verifies local ownership and lookup-serving state, and returns only exact Message-ID matches from the local store.

## Partition verification

For every locator reference the resolver:

1. Reads the live partition and newsgroup rows.
2. Confirms the partition remains in the authoritative inventory.
3. Accepts `Open`, `Sealed`, and `Copying` partitions, including draining and drained sealed predecessors that remain authoritative.
4. Resolves the live owner `QueryEndpoint`.
5. Looks up the grouped membership locally or through `OVDM`.
6. Requires the partition article number to match the locator reference.
7. Re-reads owner and generation and fails closed if either changed.

A failed membership verification is not omitted. Cross-post fan-out is not atomic.

## Cross-post semantics

A Message-ID may appear in multiple newsgroups, partitions, and owners. The API returns every membership independently. Deduplication applies only to identical references. Conflicting references for the same `(newsgroup, Message-ID)` identity fail explicitly. Article numbers are not globally unique.

## Out of scope

Stage 5 does not implement locator rebuild or repair, shard movement, partition movement or split, rebalancing, replication, TLS/mTLS, NNTP `OVER <message-id>`, `XOVER`, Reader distributed query integration, `CAPABILITIES` advertisement, or D8.
