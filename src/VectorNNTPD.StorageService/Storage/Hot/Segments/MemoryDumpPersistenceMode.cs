namespace VectorNNTPD.StorageService.Storage.Hot.Segments
{
    /// <summary>Sealed-segment disk persistence policy for the memory-dump store.</summary>
    public enum MemoryDumpPersistenceMode
    {
        /// <summary>
        /// Write → managed <c>FlushAsync</c> → <c>Flush(true)</c> → close → atomic rename → SQLite
        /// commit → release buffer. Strongest of the three modes for the sealed segment at publish
        /// time. Selected when <c>StorageServer:StorageSpool:RWCache:FlushToDiskOnPublish=true</c>.
        /// </summary>
        /// <remarks>
        /// Requests durable writeback through the OS before the segment is considered published to
        /// SQLite. Does not fsync directory metadata after rename, and does not guarantee power-loss
        /// survival if the storage device incorrectly acknowledges the flush.
        /// </remarks>
        FlushBeforePublish = 0,

        /// <summary>
        /// Write → close → rename → SQLite commit → release buffer. No <c>Flush(true)</c>.
        /// Published files may remain only in the OS page cache after rename (default production
        /// mapping when <c>StorageServer:StorageSpool:RWCache:FlushToDiskOnPublish=false</c>).
        /// </summary>
        NoForcedFlush = 1,

        /// <summary>
        /// Write → close → rename → release buffer, then a single background worker may
        /// <c>Flush(true)</c> published paths without holding a segment buffer or the dump slot.
        /// Bounded (capacity 2); excess flushes are coalesced/skipped rather than queued unboundedly.
        /// </summary>
        DeferredFlush = 2,
    }
}
