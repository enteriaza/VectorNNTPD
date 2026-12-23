# VectorNNTPD.StorageService — NNTP feed wire behaviour

Wire contract for the TLS NNTP feed listener in StorageService.
Where this document and RFCs diverge, **the code wins**.

Related: [storage.md](storage.md), [standards/rfcs/](standards/rfcs/).

## Session

- TLS 1.2/1.3 before the session. No STARTTLS, AUTHINFO, or cleartext listener.
- Greeting: `200 VectorNNTP StorageServer ready`.
- Commands: `ARTICLE`, `TAKETHIS`, `QUIT`. Everything else: `500 Unknown command`.
- Command lines are capped at 512 octets including CRLF.
- There is no authentication at this layer; TLS is the only access control.

## Commands (current shell)

| Command | Behaviour |
|---------|-----------|
| `QUIT` | `205 Connection closing`, session ends |
| `ARTICLE <message-id>` | Syntax-checked Message-ID. Resolves BLAKE3 identity via the in-memory published index (`ContainsPublished` / `OpenReadAsync` over live RAM, published hot, or published cold), acquires a segment lease / RAM reader-ref, **materialises** exact stored wire-stuffed octets into memory, **releases the lease**, then emits `220` + body + `.\r\n` under the shared response-writer gate (so a slow client does not hold storage leases during network transfer). Commands are sequential per connection (no ARTICLE pipelining; TAKETHIS pipelining unchanged). **`220 0 <message-id> article follows`** on hit; **`430`** on miss; **`500 Storage unavailable`** when temporarily unavailable (store not ready, or cold-tier filesystem fault for that article's path); **`403`** on storage I/O / open faults (for example indexed hot path faults). Does **not** consult `StorageVolumeIoGate`; availability is path-specific so an unrelated Failed JBOD does not fail healthy tiers (see `docs/storage.md` ARTICLE read volume-health policy). |
| `TAKETHIS <message-id>` | Syntax-checked Message-ID (including `<…>`) is the trusted identity (no article header Message-ID compare). Body framed from the connection `PipeReader` as NNTP **wire-stuffed** payload (terminator omitted; no destuff/restuff/header parse) via shared Common `NntpDelimiterSearch` / `NntpStuffedArticleOwnedPipeReader`, then published into `MemoryDumpSegmentStore` (BLAKE3-256 key). **Pipelined** (RFC 4644 §2.1 / §2.5; RFC 3977 §3.5): one connection may have multiple outstanding transfers (depth 16; aggregate in-flight stuffed payload bounded to one default segment). RX continues framing while prior articles publish. Success: **`239 <message-id>`** after the record is appended and indexed; responses are command-ordered and carry the command Message-ID. Sealed segments dump later to `*.hsg` with atomic rename. Reject / not-ready / write failure: **`439 <message-id>`**. |

Hot datastore keys are permanent BLAKE3-256 digests of the exact Message-ID value octets (angle brackets included; no trim/case-fold). On-disk form is append-only segment files directly under `StorageSpool:Hot:Directory` (`seg-*.hsg`), not per-article files. JBOD cold storage uses a separate `{Jbod:Path}/{00…ff}/seg-*.hsg` layout via migration. The old SQLite/segment-pool spool and file-per-article hot store are not resurrected.

## Limits still enforced

- `StorageServer:Listener:ArticleReceiveTimeoutSeconds` bounds TAKETHIS body receive.
- `ParserAccumulationMaxBytes`, TLS handshake and I/O progress timeouts still apply.
- Per-connection TAKETHIS window depth is 16 (architectural; not configurable). Aggregate in-flight
  stuffed payload across occupied slots is bounded to one default segment capacity; exhaustion
  applies receive-side backpressure (RX does not read while waiting for capacity).
- Storage enforces `nntpsharedconfig.maxartsize` as the destuffed TAKETHIS article ceiling.
  The accepted range is 1 byte through 10 MiB. A value above 10 MiB is rejected at configuration
  load, and the TAKETHIS pipeline also clamps to the 10 MiB absolute ceiling. The default when no
  shared snapshot has been published is 5 MiB. An article whose destuffed length exceeds that
  ceiling is rejected with `439`. Storage records remain length-driven. Reusable segment buffer
  capacity is a storage layout parameter, not an NNTP limit (oversized records use a temporary
  solo segment dump).

## TAKETHIS receive-buffer budget

Each TAKETHIS receive reserves one owned stuffed-article buffer before it reads the article body.
The owned buffer is allocated at 16 MiB. That capacity holds a 10 MiB destuffed article after
worst-case dot stuffing (about 13.33 MiB) and leaves 2 KiB of headroom for a Storage Path hop.

The process-wide budget is 16 of those buffers:

`16 × 16 MiB = 256 MiB`

Sixteen matches the per-connection TAKETHIS pipeline depth, so one feed connection can keep its
full window of maximum-size articles admitted. Additional connections stay accepted. When all
16 buffers are reserved, a later TAKETHIS waits in FIFO order and does not read its article body
until a reservation is released. The budget has no overcommit path.

The reservation is released when the TAKETHIS slot is settled, and when framing fails, is
cancelled, or the connection is disposed.

Worst-case memory for incomplete TAKETHIS receives:

- Owned TAKETHIS buffers: 256 MiB.
- Connection input pipes: `MaxActiveConnections` × 64 KiB. At the default 1024 connections this is 64 MiB.
- Total incomplete-receive memory: 320 MiB at the default connection limit.

After framing, a Path rewrite can allocate a second copy of the stuffed article. That copy is
outside the receive-buffer reservation and is bounded by the same 16 admitted buffers. The
transient extra is at most about 16 × 13.34 MiB, about 214 MiB, while those rewrites are in progress.
