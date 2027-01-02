# OverviewDB D4 — Durable multi-membership publisher journal

**Date:** 2026-12-24
**Status:** Implemented under the 2026-12-24 D4 authorisation. D5 production membership publication is recorded in [`OVERVIEWDB-D5-PRODUCTION-PUBLICATION.md`](OVERVIEWDB-D5-PRODUCTION-PUBLICATION.md).

This document records the publisher-journal redesign that makes multi-group publication recoverable across Reader and Transit restarts. It does not change accepted D0 decisions.

## Version-1 journal

The E1 journal is format version 1. Each record has a 44-byte header and an IEEE CRC-32 trailer:

| Offset | Field |
|---|---|
| 0 | magic `OVDJ` |
| 4 | format version `1` |
| 6 | type: `1` submit, `2` published |
| 7 | reserved `0` |
| 8 | producer id |
| 16 | partition id, always `1` |
| 24 | producer sequence |
| 32 | UTC creation Unix milliseconds |
| 40 | payload length |
| 44 | payload bytes (submit only) |
| end | IEEE CRC-32 of the preceding bytes |

A version-1 submit stores one logical article, one producer sequence, and every newsgroup in the protobuf payload. Recovery republishes pending submits. RabbitMQ confirmation writes a published record. That confirmation is not OverviewDB ingestion. A torn trailing record is truncated. A complete corrupt record fails closed.

Version 1 cannot freeze a per-membership partition, generation, article number, or producer sequence.

## Version-2 format

New journals are format version 2. The header layout is unchanged. Record types are:

| Type | Meaning |
|---|---|
| 10 | Logical submit. Payload holds the frozen ordinal newsgroup set and the protobuf bytes. |
| 11 | Membership state. Payload holds one frozen membership snapshot. |
| 12 | Logical completed. Empty payload. |

A logical submit is the durable acceptance boundary. The frozen target set is stored before any membership can be acknowledged. Recovery never derives a different target set from mutable input.

A membership snapshot stores logical sequence, canonical newsgroup, newsgroup identity, partition, server, generation, article number, partition producer sequence, state, retry count, and last failure reason. Article bodies are not stored.

Logical sequence remains the journal identity of the article. Membership sequences are independent per partition and start at 1. A replacement tail is a new partition identity, so its first frozen sequence is 1. Sequences already frozen to the sealed predecessor stay on that predecessor and are never rewritten to the replacement.

## Membership states

| State | Meaning |
|---|---|
| Unresolved | Target frozen; writable tail not yet resolved. |
| Resolved | Partition, server, newsgroup identity, and generation are frozen. |
| Assigned | Partition producer sequence is frozen. Article number may still be unknown. |
| Attempted | Publication was attempted. The remote outcome may be ambiguous. |
| Committed | OverviewDB confirmed the membership durable or already present. D6 Stage 4 requires that confirmation to include the durable locator entry. Grouped `Present` alone is not sufficient. D4 did not implement a locator. |
| FailedRetryable | The last attempt failed. Retry uses the frozen assignment. |
| Rejected | The membership cannot be published under the current contract. |

Allowed transitions append a new membership snapshot. A frozen partition, generation, article number, or producer sequence is never rewritten to a different value.

## Assignment and reconciliation

Article numbers are assigned by the tail at durable ingest. The publisher does not pre-allocate numbers. After a durable commit or identity lookup, the journal records the observed article number.

The critical ambiguity is a remote commit whose response is lost. Recovery looks up `(newsgroup, Message-ID)` on the frozen partition before any retry publish. If the membership is present, the original number is recorded. If it is absent, retry uses the frozen partition, generation, and producer sequence. A new sequence or article number is never used to resolve an ambiguous prior result.

If the frozen generation no longer matches the live owner, the original assignment is preserved and publication fails closed. D4 does not reassign the membership. Sequence freeze is preceded by a durable catalogue assignment so a later seal can distinguish pre-seal work from a post-seal publisher defect.

## Version-1 upgrade

Version-1 records are never reinterpreted as version 2.

Upgrade protocol:

1. Recover the version-1 journal under the version-1 rules.
2. Write a complete version-2 file to `journal.ovdj.upgrade` and flush it.
3. Rename `journal.ovdj` to `journal.v1.ovdj`.
4. Rename `journal.ovdj.upgrade` to `journal.ovdj`.

If the process stops after the backup rename and before the version-2 rename, the next open installs the upgrade file. If the backup exists and neither the live journal nor the upgrade file exists, open fails closed. Unpublished version-1 articles become pending logical submits with a frozen target set taken from the stored payload. Published version-1 articles remain complete under the E1 broker-confirm rule.

Old journal data is not compacted.

## Reader and Transit

Both hosts journal through Common `OverviewPublisherJournal`. `Append` freezes the canonical target set.

D5 requires a membership sink. `OverviewMembershipPublication` resolves, freezes, publishes, and reconciles each membership. The logical article is acknowledged only after every frozen membership is durable or already present. Publication across partitions is not atomic. RabbitMQ confirmation is not OverviewDB membership durability.

## Observability

Reader and Transit emit event 2115 with producer identity, logical sequence, Message-ID, newsgroup, partition, server, generation, article number, producer sequence, membership state, retry count, last failure, and completion. Article bodies are not logged.

## Out of scope

D6 locator, D9 partition movement, D8 Reader aggregation, and later phases are not implemented. Earlier D4 text named partition movement as D7. The current roadmap assigns that work to D9.
