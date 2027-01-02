namespace VectorNNTPD.OverviewDbService.Placement
{
    /// <summary>Accepted D2 catalogue constants.</summary>
    public static class OverviewDbPlacementLimits
    {
        /// <summary>Required <c>overviewdb_schema.schema_version</c> for this implementation.</summary>
        public const int SchemaVersion = 5;

        /// <summary>Initial physical locator shard count seeded by operator DDL.</summary>
        public const int InitialLocatorShardCount = 256;

        /// <summary>Virtual locator bucket count. Equal to 2^16.</summary>
        public const int LocatorBucketCount = 65_536;

        /// <summary>First unused locator shard identity after the initial seed.</summary>
        public const ulong NextLocatorShardIdAfterSeed = 257;

        /// <summary>Schema row name for the placement catalogue.</summary>
        public const string SchemaName = "placement";

        /// <summary>Default grant size. Operational, not a measured optimum.</summary>
        public const ulong DefaultGrantSize = 100_000_000UL;

        /// <summary>First valid article number.</summary>
        public const ulong FirstArticleNumber = 1UL;
    }
}
