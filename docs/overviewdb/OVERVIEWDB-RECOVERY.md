# OverviewDB recovery

**Date:** 2026-12-24
**Status:** Single-copy local recovery.

## Open sequence

1. Acquire the exclusive process writer lock on `writer.ovlk` in the partition directory, then on `log/writer.ovlk`. Failure fails closed and does not recover the log.
2. Recover every `*.ovlg` segment in identity order.
3. Load group, producer, and catalogue sidecars.
4. Rebuild compact locators and the identity table from the log. Overview fields stay on disk.
5. Complete or discard an in-flight prepare sidecar.
6. If the catalogue is published, assign any missing post-launch article numbers in log order.
7. Rebuild derived serving indexes from the log and catalogue, then rewrite `identity.ovix` and `articles.ovan`.

## Torn tail

Only the last segment may end with an incomplete frame. Recovery truncates that incomplete tail and flushes the truncated file. Earlier complete frames replay.

An incomplete extra suffix after acknowledged records is a torn tail. Recovery keeps the acknowledged prefix.

## Fail closed

Recovery fails closed, and does not skip or repair, when it finds:

- a complete frame with a bad CRC or malformed payload
- a sequence gap
- a segment identity gap
- an unsupported version
- a sidecar checksum or length failure
- a catalogue commit watermark ahead of the recovered log
- a prepare sidecar whose intended range is only partly present in the recovered log
- a duplicate article-number assignment in `catalogue.ovct`

A missing, truncated, or CRC-invalid derived index is replaced after the authoritative rebuild. Derived-index damage does not by itself fail recovery when the log and catalogue remain unambiguous.

Truncation of an acknowledged complete tail is not treated as a torn tail. The catalogue watermark detects that the recovered log is shorter than the last acknowledged commit, and open fails closed.

## Prepare sidecar

The prepare sidecar is written before append and deleted after producer and catalogue state are durable. A grouped commit writes one prepare whose log range covers every expansion in that unacknowledged group.

- If the recovered log never reached the prepared range, the prepare is discarded. Those records were not acknowledged.
- If the recovered log contains the complete prepared range, recovery persists the prepare producer, the catalogue watermark, then deletes prepare. Other producers in that unacknowledged group retry; exact Message-ID recognition prevents a second append.
- Any partial range fails closed.
- Recovery does not move a producer backwards if durable producer state already records a later sequence.

## Durability boundary

Durability is whatever the operating system and storage APIs establish for:

- `FileStream.Flush(flushToDisk: true)` on the segment or sidecar file
- directory flush after creating a segment or replacing a sidecar name

Process termination tests show that a prefix reported durable by the writer can be recovered. They do not prove survival of power loss, controller cache loss, or storage firmware failure.

## Restart

Restart recovery rebuilds from the local log and sidecars. Acknowledged records remain available. An idempotent retry of the last producer range remains idempotent after restart.
