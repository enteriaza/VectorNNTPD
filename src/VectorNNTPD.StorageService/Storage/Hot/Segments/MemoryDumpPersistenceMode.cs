namespace VectorNNTPD.StorageService.Storage.Hot.Segments
{
    /// <summary>Sealed-segment disk persistence policy for the memory-dump store.</summary>
    public enum MemoryDumpPersistenceMode
    {
        /// <summary>
        /// Write → managed flush → <c>Flush(true)</c> → close → rename → release buffer.
        /// Strongest of the three modes for the sealed segment at publish time.
        /// </summary>
        FlushBeforePublish = 0,

        /// <summary>
        /// Write → close → rename → release buffer. No <c>Flush(true)</c>.
        /// Published files may remain dirty in the OS cache after rename.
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
