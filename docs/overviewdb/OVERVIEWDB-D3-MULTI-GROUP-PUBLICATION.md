# OverviewDB D3 — Multi-group publication and fan-out

**Date:** 2026-12-24
**Status:** Implemented under the 2026-12-24 D3 authorisation. D4 publisher-journal redesign is recorded separately.

This document records the D3 membership model and fan-out contract implemented in `VectorNNTPD.OverviewDbService`. It does not change accepted D0 decisions.

This implementation follows the explicit product authorisation for **D3 — Multi-group publication and fan-out**. Range-partition movement remains later work. Publisher-journal redesign is D4. The production consumer remains D5.

## Logical article and membership

A **logical article** has one Message-ID, one canonical overview representation, and one stored body in the existing Storage fleet. OverviewDB never stores the body.

A **newsgroup membership** is one catalogue record for one `(newsgroup, Message-ID)` pair. Each membership has its own:

- logical newsgroup identity
- writable-tail partition identity
- article number
- producer sequence
- overview fields copied from the canonical article, with the membership article number
- publication state

A cross-post is not stored as one record with one article number shared by every group. Bodies are not duplicated per newsgroup.

Membership identity remains exact `(newsgroup, Message-ID octets)`. Message-ID case is preserved. A duplicate Message-ID in the same group is treated as the existing membership even when other overview fields differ.

## Fan-out flow

`OverviewMembershipFanOut` publishes one `OverviewLogicalArticle`:

1. Canonicalise target newsgroup names with the existing ASCII-lowercase rules.
2. Collapse duplicate names. The retained order is ordinal canonical-name order so retry walks groups in a stable sequence.
3. Resolve each name through the live placement catalogue. A missing group or missing writable tail fails that membership.
4. Route the membership to the local store registered for the tail `ServerId`. A missing store is reported as an unreachable target server.
5. Open the tail through `OverviewStore` / `OverviewPartition`, so the exclusive `writer.ovlk` lock and D2 generation fence still apply.
6. Finalise an unpublished tail so the membership can receive a grant-backed article number.
7. If `(group, Message-ID)` is already present, keep the original article number.
8. Otherwise assign the next producer sequence from that partition’s durable producer state and ingest a single-group membership batch.
9. Observe the numbered membership after the existing durable ingest acknowledgement.

Unplaced D1 partitions still expand one ingest record into many local newsgroups. A hosted partition accepts memberships only for its catalogue newsgroup.

D4 freezes publisher-side membership assignments. The OverviewDB RabbitMQ consumer remains D5.

## Acknowledgement and partial publication

Publication across partitions is not atomic.

| Boundary | Meaning |
|---|---|
| Article accepted | The caller submitted a logical article to fan-out. |
| Membership assigned | The tail allocated a grant-backed article number for that membership. |
| Membership durable | That membership’s ingest completed through the partition writer. Accepted D6-2 later strengthens this boundary: after D6 implementation, membership ACK also waits for the durable locator entry. Accepted R1 later requires remote shard-owner confirmation when the locator shard is not local. D3 did not implement a locator. |
| Logical publication acknowledged | `AllMembershipsDurable` is true: every requested membership is durable or already present. |

A successful membership commit stays committed if a later membership fails. Failed memberships remain retryable. Retry looks up the durable identity and does not allocate a second article number for an already committed membership.

Gaps remain permitted. Hosted article numbers are never allocated locally. Fan-out fails closed on catalogue unavailability, exhausted grants, stale generation, sealed tails, and unreachable servers. After a replacement Open tail is published, new fan-out resolves the current Open `tail_partition_id`. Memberships already durable on a sealed predecessor remain lookupable on that partition.

When only some target memberships already exist, those memberships keep their numbers and the missing memberships are published.

## Retry without a D4 journal change

OverviewDB-side retry does not require the E1 journal to store per-membership sequences. The partition log is the durable membership record. After restart, the caller resubmits the logical article. Committed memberships are found by `(group, Message-ID)`. An uncommitted membership receives the next durable producer sequence on that partition.

That retry path is sufficient for D3 OverviewDB fan-out. It does not freeze publisher-side per-partition sequences across Reader/Transit restart. That freeze remains a D4 journal dependency.

## Observability

Fan-out emits source-generated events 1700–1702 with Message-ID identity, newsgroup, partition, server, article number, producer sequence, membership state, and failure reason. Article bodies are not logged.

## Out of scope

D5 consumer implementation, D6 locator, D9 partition movement, D8 Reader aggregation, and later phases are not implemented. Earlier D3 text named partition movement as D7. The current roadmap assigns that work to D9.
