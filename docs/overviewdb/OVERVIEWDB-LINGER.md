# OverviewDB linger and platform timing

**Date:** 2026-12-24
**Status:** Measured local evidence. Not a production guarantee.

This document records commit-linger measurements and the operational recommendation. Writer behaviour is specified in [`OVERVIEWDB-INGESTION.md`](OVERVIEWDB-INGESTION.md). Architecture stays in [`OVERVIEWDB-ARCHITECTURE.md`](OVERVIEWDB-ARCHITECTURE.md).

These numbers are observations from one machine. They are not service-level objectives.

## Production defaults

The implementation defaults are:

- `OverviewDb:CommitIntervalMs` = 5
- `OverviewDb:MaxPendingRecords` = 20000

The linger measurements below used `CommitInterval = 5 ms` and `MaxPendingRecords = 32` so linger-bound groups and full 32-record groups could be distinguished. `MaxPendingRecords = 32` is the measurement close threshold, not the production default.

## What was measured

The writer requests the configured 5 ms `CommitInterval` through `SystemCommitClock.DelayAsync`, which calls `Task.Delay`.

On the measured linger-bound workloads, group-fill duration was dominated by that timer wait. Non-timer fill was about 0.003 ms. Durable commit duration remained a separate later cost.

| Term | Meaning in these measurements |
|---|---|
| Group-fill duration | First accept until the writer closed the group |
| Timer wait duration | The linger `Task.Delay` wait inside that fill |
| Durable commit duration | Prepare, append, flush, and sidecar persistence after fill |
| End-to-end ingestion latency | Producer `IngestAsync` elapsed time |

## Environments

### Windows default and Windows 1 ms request

- Machine: CHRIS-PC
- OS: Windows 10.0.26200
- Runtime: .NET 10.0.16
- Storage: NTFS on NVMe
- Configuration: Release x64

The 1 ms request was performed only in an isolated harness. That harness called `timeBeginPeriod(1)`, ran the OverviewDB linger benchmark in the same process, and called `timeEndPeriod(1)` afterwards. It is not a production configuration.

A sibling process `Task.Delay(5)` measurement during that request had p50 15.441 ms. The request did not improve another process's `Task.Delay(5)` measurement on this host.

### Linux WSL2

- Ubuntu 26.04.1 under WSL2
- Kernel: `6.18.58.1-microsoft-standard-WSL2`
- Runtime: .NET 10.0.15
- Durable path: ext4 on `/dev/sdd`
- Clocksource: `tsc`
- `CONFIG_HZ=250`

Linux binaries were published from Windows and executed with the WSL runtime because the SDK required by `global.json` was not available inside WSL.

These WSL2 results do not establish native Linux behaviour.

## Comparison

Measurement configuration: `CommitInterval = 5 ms`, `MaxPendingRecords = 32`, 100 batches per producer, Release x64.

| Metric | Windows default | Windows 1 ms request | Linux WSL2 ext4 |
|---|---:|---:|---:|
| 1×1 linger p50 | 11.492 ms | 4.940 ms | 6.242 ms |
| 1×1 ingest p50 | 15.460 ms | 8.981 ms | 12.439 ms |
| 1×1 throughput | 63.1 rec/s | 107.1 rec/s | 75.6 rec/s |
| 4×1 throughput | 255.6 rec/s | 447.0 rec/s | 322.5 rec/s |
| 16×1 throughput | 1,035.7 rec/s | 1,782.4 rec/s | 1,279.4 rec/s |
| 32×1 throughput | 8,158.0 rec/s | 8,464.4 rec/s | 5,106.3 rec/s |
| 1×32 throughput | 8,317.7 rec/s | 8,380.9 rec/s | 5,180.7 rec/s |

1×1 durable commit p50 was 3.968 ms on Windows default, 3.874 ms on the Windows 1 ms request, and 6.373 ms on WSL2 ext4. The lower WSL2 32-record throughput is associated with that measured durable commit cost. Those 32-record groups closed on the record threshold and did not wait for linger.

1×1 ingest p95 / p99:

- Windows default: 16.462 / 20.763 ms
- Windows 1 ms request: 9.838 / 10.588 ms
- Linux WSL2 ext4: 16.238 / 17.053 ms

## Timer findings

- Production uses `Task.Delay` through `SystemCommitClock`.
- The 5 ms interval starts after the first accepted batch is queued and already-queued work is drained.
- The wait is not restarted for subsequent arrivals.
- On CHRIS-PC, the Windows default OverviewDB linger wait p50 was 11.482 ms for 1×1. That observed wait is consistent with the host's timer-period behaviour. Isolated sequential Windows `Task.Delay(5)` measurements were about 15.4 ms.
- The isolated Windows 1 ms request reduced the measured OverviewDB linger p50 to 4.940 ms. That experiment was not tested as a production configuration.
- Isolated WSL2 `Task.Delay(5)` p50 was 8.358 ms. Linux `Task.Delay(5)` is not documented here as completing in 5 ms.
- Microsoft documents that a higher Windows timer resolution can improve wait accuracy, and can also increase scheduler switching and prevent CPU power-saving modes. See [`timeBeginPeriod`](https://learn.microsoft.com/en-us/windows/win32/api/timeapi/nf-timeapi-timebeginperiod).

## Unresolved

The Linux deadline-loop probe returned at approximately 5.001 ms, while sequential `Task.Delay(5)` measured approximately 8.36 ms. That discrepancy is unresolved. This document does not explain it.

Native non-WSL Linux linger was not measured. Windows power consumption under a 1 ms timer-resolution request was not measured.

## Operational recommendation

1. Keep `CommitInterval = 5 ms`.
2. Keep the production `MaxPendingRecords` default of 20000. The linger measurements used 32 as a close threshold so full groups and linger-bound groups could be compared. That measurement setting is not a production-default change.
3. Do not add timer-resolution manipulation to OverviewDB production code.
4. Do not infer native Linux timing from the WSL2 measurements.
5. If tighter Windows timer waits are desired operationally, evaluate host-level policy separately.
6. Any timer-resolution request must be paired with cleanup and assessed for its scheduler and power implications.

Timer-resolution control is not a supported OverviewDB configuration option.

## Evidence

Raw machine-readable results remain under `.artifacts/overviewdb-linger-xplat-20261224/`:

- `windows-normal/overviewdb-linger.csv`
- `windows-1ms/overviewdb-linger.csv`
- `linux-ext4/overviewdb-linger.csv`
- `linux-tmpfs/overviewdb-linger.csv`
- `comparison.csv`

Reproduction:

```text
dotnet src/VectorNNTPD.OverviewDbService/bin/x64/Release/net10.0/VectorNNTPD.OverviewDbService.dll --bench-linger <output-directory>
```

`--bench-linger` is a local measurement command. It is not part of normal host execution.
