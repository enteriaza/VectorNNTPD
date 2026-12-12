namespace VectorNNTPD.StorageService.Storage.Hot.Segments
{
    /// <summary>Authoritative location tier for a published segment under migration.</summary>
    public enum HotSegmentTier : byte
    {
        /// <summary>Published on NVMe hot storage.</summary>
        Hot = 0,

        /// <summary>Claimed for copy; hot source retained until cold publish succeeds.</summary>
        Migrating = 1,

        /// <summary>
        /// Authoritative copy is on cold JBOD. When <see cref="HotSegmentMigrationRecord.HotPath"/>
        /// is still set, hot-source deletion remains pending and must not be treated as ordinary
        /// hot retention inventory.
        /// </summary>
        Cold = 2,
    }
}
