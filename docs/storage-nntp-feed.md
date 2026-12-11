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
| `ARTICLE <message-id>` | Syntax-checked; then **`500 Storage unavailable`** until the feed read path is wired. Does not mean “no such article”. |
| `TAKETHIS <message-id>` | Syntax-checked Message-ID (including `<…>`) is the trusted identity (no article header Message-ID compare). Body streamed as NNTP **wire-stuffed** payload (terminator omitted; no destuff/restuff/header parse) via shared Common `NntpDelimiterSearch` into `MemoryDumpSegmentStore` (BLAKE3-256 key). Success: **`239 <message-id>`** after the record is appended and indexed in the active in-memory segment. Sealed segments dump later to `*.hsg` with atomic rename. Reject / not-ready / write failure: **`439 <message-id>`**. |

Hot datastore keys are permanent BLAKE3-256 digests of the exact Message-ID value octets (angle brackets included; no trim/case-fold). On-disk form is append-only segment files (`segments/part00/seg-*.hsg`), not per-article files. JBOD is not used for TAKETHIS in this revision. The old SQLite/segment-pool spool and file-per-article hot store are not resurrected.

## Limits still enforced

- `StorageServer:Listener:ArticleReceiveTimeoutSeconds` bounds TAKETHIS body receive.
- `ParserAccumulationMaxBytes`, TLS handshake and I/O progress timeouts still apply.
- Storage does not enforce an article-size policy; Transit owns article validity and size limits.
  Storage records are length-driven. Reusable segment buffer capacity is a storage layout
  parameter, not an NNTP limit (oversized records use a temporary solo segment dump).
