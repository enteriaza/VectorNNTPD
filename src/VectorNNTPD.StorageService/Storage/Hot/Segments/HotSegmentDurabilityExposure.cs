namespace VectorNNTPD.StorageService.Storage.Hot.Segments
{
    /// <summary>
    /// Point-in-time view of RAM-first durability exposure for the hot dump subsystem.
    /// </summary>
    /// <remarks>
    /// Distinguishes sealed-but-undumped backlog from dump-in-progress work and from an active
    /// dump-fault latch. Does <strong>not</strong> claim OS page-cache writeback or device
    /// power-loss survival. Final <c>.hsg</c> rename / SQLite publication are observed via dump
    /// success counters and samples, not as hardware durability.
    /// </remarks>
    /// <param name="PersistenceMode">Configured dump persistence mode.</param>
    /// <param name="ForceFlushConfigured">
    /// <see langword="true"/> when <see cref="MemoryDumpPersistenceMode.FlushBeforePublish"/> is active.
    /// </param>
    /// <param name="DumpFaultActive">Whether a dump fault is currently latched (process-local).</param>
    /// <param name="DumpFaultUtc">UTC time the latch was set; null when not faulted.</param>
    /// <param name="DumpFaultSegmentId">Segment id of the failed dump when known.</param>
    /// <param name="DumpFaultErrorType">Exception type name of the latched fault when known.</param>
    /// <param name="SealedAwaitingDumpCount">
    /// Sealed segments handed to dump coordination but not yet claimed by the dump worker.
    /// </param>
    /// <param name="SealedAwaitingDumpBytes">Aggregate sealed buffer octets in the awaiting set.</param>
    /// <param name="DumpInProgressCount">Segments currently being written/renamed by the dump worker (0 or 1).</param>
    /// <param name="DumpInProgressBytes">Octets of the in-progress dump buffer.</param>
    /// <param name="SealedUndumpedCount">
    /// Total sealed segments not yet successfully published (<c>awaiting + in-progress</c>, including
    /// a fault-retained sealed buffer).
    /// </param>
    /// <param name="SealedUndumpedBytes">Aggregate octets for <paramref name="SealedUndumpedCount"/>.</param>
    /// <param name="OldestSealedUndumpedUtc">
    /// Seal time of the oldest undumped sealed segment; null when the backlog is empty.
    /// </param>
    /// <param name="OsForceFlushCompletions">
    /// Successful <c>Flush(true)</c> completions on the opt-in force-flush path (not hardware proof).
    /// </param>
    /// <param name="DumpFailures">Cumulative dump failure count (includes the latched fault).</param>
    /// <param name="SegmentsDumped">Cumulative successful dump publications (rename + bookkeeping).</param>
    public readonly record struct HotSegmentDurabilityExposure(
        MemoryDumpPersistenceMode PersistenceMode,
        bool ForceFlushConfigured,
        bool DumpFaultActive,
        DateTimeOffset? DumpFaultUtc,
        uint? DumpFaultSegmentId,
        string? DumpFaultErrorType,
        int SealedAwaitingDumpCount,
        long SealedAwaitingDumpBytes,
        int DumpInProgressCount,
        long DumpInProgressBytes,
        int SealedUndumpedCount,
        long SealedUndumpedBytes,
        DateTimeOffset? OldestSealedUndumpedUtc,
        long OsForceFlushCompletions,
        long DumpFailures,
        long SegmentsDumped);
}
