namespace VectorNNTPD.StorageService.Configuration
{
    /// <summary>
    /// Hot segment durability options nested under <see cref="StorageHotSpoolOptions"/>.
    /// </summary>
    /// <remarks>
    /// Maps to <see cref="Storage.Hot.Segments.MemoryDumpPersistenceMode"/> when the host builds
    /// <see cref="Storage.Hot.Segments.MemoryDumpSegmentStore"/>:
    /// <see langword="true"/> → <see cref="Storage.Hot.Segments.MemoryDumpPersistenceMode.FlushBeforePublish"/>;
    /// <see langword="false"/> (default) → <see cref="Storage.Hot.Segments.MemoryDumpPersistenceMode.NoForcedFlush"/>.
    /// This boolean is the operator opt-in for stronger publication durability; no additional
    /// durability-profile enum is required. Default page-cache behaviour matches production
    /// expectations: rename and SQLite commit proceed without a forced disk flush unless opted in.
    /// </remarks>
    public sealed class HotArticleStoreOptions
    {
        /// <summary>
        /// When <see langword="true"/>, the dump worker writes the sealed segment to
        /// <c>.hsg.tmp</c>, flushes managed buffers (<c>FlushAsync</c>), force-flushes through the
        /// OS (<c>Flush(flushToDisk: true)</c>), closes the temp file, atomically renames to
        /// <c>.hsg</c>, then commits SQLite. A flush failure fails the dump closed (no rename, no
        /// SQLite commit, dump fault latched).
        /// </summary>
        /// <value>
        /// Default <see langword="false"/>: page-cache durability (no forced flush before rename).
        /// Set <see langword="true"/> only when stronger opt-in durability is required.
        /// </value>
        /// <remarks>
        /// Forced flush is an OS durable-writeback request; it does not prove power-loss survival
        /// against hardware that incorrectly acknowledges flushes, and the host does not fsync the
        /// parent directory after rename on all platforms. Does not replace backups or filesystem
        /// integrity checks. See <c>docs/storage.md</c> (hot publication durability).
        /// </remarks>
        public bool FlushToDiskOnPublish { get; set; }
    }
}
