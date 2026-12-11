namespace VectorNNTPD.StorageService.Storage.Hot.Segments
{
    /// <summary>Authoritative location tier for a published segment under migration.</summary>
    public enum HotSegmentTier : byte
    {
        /// <summary>Published on NVMe hot storage.</summary>
        Hot = 0,

        /// <summary>Claimed for copy; hot source retained until cold publish succeeds.</summary>
        Migrating = 1,

        /// <summary>Authoritative copy is on SATA cold storage.</summary>
        Cold = 2,
    }
}
