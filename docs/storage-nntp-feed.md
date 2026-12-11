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
| `ARTICLE <message-id>` | Syntax-checked; then **`500 Storage unavailable`**. Does not search a spool or index. Does not mean “no such article”. |
| `TAKETHIS <message-id>` | Syntax-checked; multiline body is **drained** through `.\r\n`; then **`500 Storage unavailable`**. Never writes `239`. |

Article storage (spool, SQLite index, admit queue, segment pools) has been **removed** pending a rewrite.
Clients must not treat `500 Storage unavailable` as a successful store or a cache miss.

## Limits still enforced

- `StorageServer:Listener:ArticleReceiveTimeoutSeconds` bounds TAKETHIS body receive.
- `ParserAccumulationMaxBytes`, TLS handshake and I/O progress timeouts still apply.
- Maximum article size for a future store path remains Common `ArticleResourceLimits.MaxArticleBytes`; the current shell does not assemble or parse article bodies for persistence.
