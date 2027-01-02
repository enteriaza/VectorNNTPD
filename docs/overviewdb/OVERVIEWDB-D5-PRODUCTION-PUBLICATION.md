# OverviewDB D5 — Production membership publication

**Date:** 2026-12-24
**Status:** Implemented under the 2026-12-24 D5 authorisation. D6 decisions D6-1, D6-2, D6-3, R1, R2, R3, R4, and R5 were accepted on 2026-12-24. D5 itself did not implement locator functionality. D6 Stage 4 later implemented the locator wait described below. See [`OVERVIEWDB-D6-STAGE-4-IMPLEMENTATION.md`](OVERVIEWDB-D6-STAGE-4-IMPLEMENTATION.md).

This document records the production path that connects Reader and Transit to OverviewDB membership publication. It does not change accepted D0 decisions. Backward compatibility with the E1 RabbitMQ confirm completion path is not retained.

## D4 contract used by D5

The D4 journal already freezes:

- the canonical target membership set
- logical article identity (`ProducerId` + logical sequence)
- per-membership identity `(newsgroup, Message-ID octets)`
- partition, server, and generation
- per-partition producer sequence
- retry and completion state

D5 does not weaken those guarantees. A frozen assignment is never rewritten. Article numbers come from NumberingService and are recorded only after a durable catalogue commit or identity lookup. OverviewDB does not allocate article numbers on the production ingest path.

`IOverviewDbMembershipSink` now distinguishes lookup outcomes. Only confirmed absence permits a new ingest. Catalogue unavailability, partition unavailability, ownership mismatch, generation mismatch, and indeterminate results fail closed.

## Production transport

Production catalogue ingest is NumberingService NMOB. Catalogue lookup and numbered test ingest remain membership RPC to the catalogue-recorded OverviewDB `QueryEndpoint`.

Earlier architecture drafts described durable per-partition RabbitMQ queues and treated broker acceptance as logical completion. That completion rule is not used. RabbitMQ confirmation is not OverviewDB membership durability. Production catalogue ingest consumes NumberingService NMOB from `overviewdb.numbering.input`. RabbitMQ is therefore required for numbered ingest. Optional RabbitMQ logging remains gated by `OverviewDb:Logging:RabbitMQ:Enabled`. Reader and Transit still declare `overviewdb.queue`; OverviewDB does not consume that queue. Catalogue lookup remains the membership RPC.

Transport:

- Frame magic `OVDM`, version 1
- Operations: lookup (`1`) and frozen publish (`2`)
- Length-prefixed frames
- Message-ID and newsgroup octets copied unchanged
- Article bodies are never sent
- Each publisher call opens one TCP connection to the live owner endpoint
- A response is success only when the receiver reports durable commit or already-present membership

`OverviewDb:QueryEndpoint` is required and recorded in `overviewdb_servers.endpoint` at host start. The value must be a unicast `host:port`. Wildcard binds (`0.0.0.0`, `::`, `*`) are rejected. The default production value is `127.0.0.1:11990`. Reader and Transit resolve that endpoint from the MySQL primary on every membership call. An in-process registry keyed by `ServerId` is not production routing. The recorded endpoint must be reachable by Reader and Transit; a hostname must resolve to the address the process binds.

The membership listener accepts plain TCP. TLS and mutual authentication are not implemented. Existing NNTP listener TLS is a different surface and is not reused here.

Security boundary:

- Loopback `QueryEndpoint` accepts loopback sources only, unless `OverviewDb:MembershipAllowedSources` lists additional addresses.
- A non-loopback `QueryEndpoint` requires `MembershipAllowedSources` and a firewall that admits only those Reader and Transit addresses.
- The receiver does not authenticate the caller. A remote process that can reach the port can submit partition, generation, producer sequence, and membership fields. The receiver independently validates local `ServerId`, live MySQL owner and generation, writer fence, producer-stream continuity, and the original producer assignment stored with the membership.
- Do not publish this port on an untrusted network.

TLS for membership RPC would require a dedicated internal certificate design. That change is not part of this D5 audit.

## Publication pipeline

1. Reader or Transit accepts a logical article and durably journals the frozen target set.
2. The publisher looks up each membership by `(newsgroup, Message-ID)`.
3. Confirmed absence allows target resolution from the live catalogue and assignment freeze.
4. Each frozen membership is routed to the catalogue owner of the recorded partition.
5. The receiver validates identity, live owner, generation, and writer fence, then ingests or returns the original assignment.
6. The journal records each confirmed membership.
7. The logical article is marked complete only when every frozen membership is durable or already present.

NNTP POST `240` remains in-memory queue admission. Journal logical-submit durability is publisher recovery durability. Neither boundary is OverviewDB membership durability. Upstream logical completion is the journal `LogicalCompleted` record after every frozen membership is confirmed.

D5 membership ACK (`Durable` / `AlreadyPresent`) confirms durable partition membership, article-number assignment, original producer assignment, and fencing confirmation. Accepted decision D6-2 strengthens that ACK: the same ACK also waits for the durable locator entry of that membership. Accepted R1 requires the partition owner to obtain durable locator confirmation, including from a remote shard owner, before returning that ACK. Accepted R5 requires publisher recovery to obtain locator-confirmed completion before journal `Committed`; grouped `Present` alone is not sufficient. D5 itself did not write or require a locator. D6 Stage 4 implemented that locator wait and the R5 recovery rule.

Partial fan-out is independently durable. There is no distributed atomic commit.

## Receiver idempotency and fencing

The receiver identity is `(newsgroup, Message-ID octets)`.

For each request the receiver:

1. Reads live partition ownership from the MySQL primary.
2. Rejects ownership or generation mismatch for a new ingest.
3. Opens the local partition as the recorded owner, including a sealed partition for lookup, which holds the process writer lock.
4. Returns the original assignment when the membership is already present, including after a later generation change. Lookup returns the original producer sequence. A retry whose producer identity or sequence conflicts with that stored assignment is `AssignmentConflict` and is not treated as success.
5. On a sealed partition, accepts only the next already assigned producer sequence for drain. Publishers still refuse to freeze a new membership onto a sealed tail.
6. Requires the frozen producer sequence to match the partition stream unless the membership is already present.
7. Calls `IngestAsync`, which acquires the MySQL named generation fence, appends, and confirms the fence is still held.
8. Returns success only after a durable article number is visible.

That D5 success rule was the membership ACK at D5 completion. D6 Stage 4 now requires the same ACK to wait for the durable locator entry and a final partition-fence confirmation.

A retry never allocates a different article number or producer sequence for an already assigned membership. An ambiguous remote outcome is reconciled by identity before another ingest.

Lookup outcomes:

| Outcome | Meaning |
|---|---|
| Present | Original durable assignment is returned. |
| ConfirmedAbsent | The owner confirmed the identity is absent. |
| CatalogueUnavailable | The MySQL primary could not be read. |
| PartitionUnavailable | The owner or local partition could not be reached. |
| OwnershipMismatch | The live owner is not the frozen server. |
| GenerationMismatch | The live generation is not the frozen generation. |
| Indeterminate | The outcome is unknown. Ingest must not proceed. |
| AssignmentConflict | Identity is present, but the original producer assignment does not match the request. |

If a frozen assignment becomes stale, the journal keeps that assignment and records the failure. Reassignment requires separate architectural authorisation.

A sealed partition still returns an already-present membership. Seal increments the catalogue generation, records `drain_state = Draining`, and freezes producer-stream assignment high-waters. The publisher keeps the frozen generation and sequence. The sealed owner fences the live generation, consumes only its remaining article-number grant, and drains only sequences whose catalogue assignment was recorded before seal.

The durable seal boundary is the catalogue commit that increments generation, sets `state = Sealed` and `drain_state = Draining`, and freezes `overviewdb_producer_streams.last_assigned_seq`. Seal is one named-fence transaction. There is no durable `Sealing` row: a crash during seal leaves either the previous Open row or the committed sealed row.

A sequence is eligible for drain only when that high-water already includes it. Arrival time and a publisher-claimed sequence are not eligibility evidence. Drain accepts the next assigned sequence in order. A gap is rejected and drain stays incomplete. Duplicate eligible identities remain idempotent.

Drain is complete when every assigned stream has committed through its last assigned sequence, no ambiguous prepare or membership assignment remains, remaining grant still covers any outstanding eligible number, and `drain_state = Complete` is persisted. Lookup, ingest, and partition open evaluate that condition. Completion is not inferred from idle RPC, an empty process, a timeout, a missing next sequence, or unused grant.

After completion the receiver rejects further ingest with `DrainComplete`. Lookup and already-present reconciliation continue. A drain that needs a number beyond the remaining grant fails closed, keeps the frozen sequence and partition, issues no new grant, and does not mark drain complete. A sequence that was not assigned before seal is a publisher defect and is rejected. New publisher fan-out still targets only an Open tail.

After drain completion the catalogue can publish exactly one replacement Open tail. Reader and Transit discover that tail through `OverviewDbPlacementReader` on the MySQL primary. New memberships freeze the replacement partition, owner, and generation. Frozen memberships assigned to the sealed predecessor keep that assignment. A sealed predecessor still accepts already-present retries of the original frozen generation. Receiver validation continues to require the recorded owner and a live or sealed-drain generation.

On restart the replacement process reopens the sealed partition under the existing writer lock, reconstructs local durable state, and re-evaluates drain. It does not reassign a sequence, reallocate an article number, issue a new grant, or reopen the partition for new ingest.

## Publisher recovery

On restart the publisher resumes pending journal memberships. Committed memberships stay committed. Ambiguous attempts are looked up before retry. Existing partition, generation, sequence, and article number stay unchanged.

The publisher does not acknowledge a logical article because a request was sent or a transport accepted bytes.

## Operator start and rebuild

D5 writes a new membership endpoint into the placement catalogue. Existing OverviewDB data directories remain usable.

1. Apply [`docs/schema/overviewdb-placement-catalogue.sql`](../schema/overviewdb-placement-catalogue.sql) if the catalogue is not already present. Schema version 3 is required.
2. Set `OverviewDb:ServerId` and unicast `OverviewDb:QueryEndpoint` (`host:port`) on every OverviewDB server. Set `OverviewDb:MembershipAllowedSources` when the endpoint is not loopback.
3. Restrict the membership port with a host or network firewall to the configured sources. Keep MySQL primary reachable. RabbitMQ is required only when OverviewDB RabbitMQ logging is enabled.
4. Start each OverviewDB host. Startup records the live membership endpoint and binds the listener after store recovery. Lifecycle `Running` means the listener has started. systemd notify and health checks are not registered.
5. Set `Nntpd:OverviewDbJournalDirectory` and `Nntpd:OverviewDbMembershipTimeoutSeconds` on Reader and Transit.
6. Start Reader and Transit. They read placement from `ConnectionStrings__NntpDB` and publish memberships to the recorded endpoints.

If a publisher journal cannot be recovered, stop that Reader or Transit instance, move the unreadable journal directory aside, and start with an empty journal directory. Articles already durable in OverviewDB remain durable. Unpublished logical articles that existed only in the discarded journal must be resubmitted by the original NNTP peers. Do not copy a version-1 or damaged journal into a version-2 directory.

If a catalogue server row still holds a non-endpoint value from an earlier phase, restart that OverviewDB host so startup replaces `endpoint` with the configured `QueryEndpoint`.

To publish a replacement tail after drain completion, keep the owner membership endpoint listening and run `VectorNNTPD.OverviewDbService --publish-replacement-tail <manifestPath>`. The manifest names `ServerId`, `DataDirectory`, `NewsgroupId`, `PreviousPartitionId`, and `ResultPath`. The helper fails closed if the predecessor is not sealed and drain-complete, the owner endpoint is unreachable, or the Creating partition cannot be opened. A retry after a lost response returns the same replacement identity. Diagnose an indeterminate result from `overviewdb_tail_successors` and the replacement partition state; do not reopen the sealed predecessor.

## Observability

Reader and Transit emit event 2115 for each frozen membership, including identity, group, partition, server, generation, article number, producer sequence, state, retry count, and failure reason. Membership attempt, incomplete publication, logical completion, and cumulative remote wait milliseconds are recorded in ingestion metrics. OverviewDB events 1807 and 1808 record sealed-drain evaluation and post-drain ingest rejection, including partition, server, generation, seal boundary, last assigned sequence, last committed sequence, remaining grant, drain status, and failure reason. Placement event 1602 records replacement Open tail publication.

OverviewDB emits events 1800–1806 for listener start/stop, classified request completion, request failure, connection failure, bind failure, and source rejection. Request completion includes operation, identity, partition, generation, article number, producer sequence, and status so operators can distinguish existing membership, durable commit, validation rejection, catalogue unavailability, ownership mismatch, generation mismatch, assignment conflict, and indeterminate failure. Article bodies are not logged.

Reader and Transit treat transport success as non-durable. Logical completion is journal `LogicalCompleted` after every frozen membership is durable or already present with a matching original producer sequence.

## Out of scope

D6 Message-ID locator, D9 partition movement or splitting, D8 Reader aggregation, replication, and membership-RPC TLS are not implemented. Earlier D5 text named partition movement as D7. The current roadmap assigns that work to D9.
